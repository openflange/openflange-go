// SPDX-License-Identifier: Apache-2.0

// Package examples_test validates and tests every example with the real
// openflange binary, exactly as scripts/run-examples.sh does:
//
//	go test ./examples/...
//
// An example whose runtime is missing is skipped with the reason (t.Skip) —
// a skip is not a pass. A portable test file states what it needs on its
// first line:
//
//	# requires: Rscript, python3
//
// Known requirements: Rscript, duckdb, node, node_modules, python3, go,
// multi-port, http-client, server. Nothing here uses the network:
// examples/npm-wrapper is skipped unless its dependency is already installed
// (cd examples/npm-wrapper && npm ci --ignore-scripts).
//
// With OPENFLANGE_EXAMPLES_REQUIRE_ALL=1 (as in CI) a missing requirement
// fails the test instead of skipping it, so every example must really run.
package examples_test

import (
	"bufio"
	"encoding/json"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

const serverAddr = "127.0.0.1:8765"

// env is what this machine and this runner can do. missing maps a
// requirement to the reason it is not available.
type env struct {
	openflange string
	missing    map[string]string
}

// requireAll reports whether a missing requirement must fail instead of skip.
func requireAll() bool { return os.Getenv("OPENFLANGE_EXAMPLES_REQUIRE_ALL") == "1" }

func TestExamples(t *testing.T) {
	if testing.Short() && !requireAll() {
		t.Skip("examples start real interpreters (R, Node.js, Python, DuckDB); skipped with -short")
	}
	e := prepare(t)

	t.Run("curl/python-http-enrich", func(t *testing.T) {
		e.require(t, "server")
		for _, tool := range []string{"curl", "jq"} {
			if _, err := exec.LookPath(tool); err != nil {
				if requireAll() {
					t.Fatalf("needs %s — %s is not on PATH (OPENFLANGE_EXAMPLES_REQUIRE_ALL is set)", tool, tool)
				}
				t.Skipf("needs %s — %s is not on PATH", tool, tool)
			}
		}
		out, err := exec.Command("sh", "python-http-enrich/curl-demo.sh").CombinedOutput()
		want := "input:  HTTP 204\nstatus: completed\n" +
			`{"id":1,"email":"Alice@Example.COM","domain":"example.com"}` + "\n" +
			`{"id":2,"email":"not-an-address","domain":null}` + "\n"
		if err != nil || string(out) != want {
			t.Fatalf("curl-demo.sh: %v\ngot:\n%s\nwant:\n%s", err, out, want)
		}
	})

	// The mock LLM pipes report usage through the usage endpoint of the CLI
	// protocol: the counters are in the run report, not on stderr.
	t.Run("usage/llm", func(t *testing.T) {
		e.require(t, "python3")
		for pipe, want := range map[string]map[string]any{
			"llm/llm-summarise":               {"provider": "mock", "model": "mock-summary-1", "requests": 1.0, "inputTokens": 43.0, "outputTokens": 22.0},
			"llm/classify-feedback-llm/label": {"provider": "mock", "model": "mock-sentiment-1", "requests": 6.0},
			"llm/llm-extract/model":           {"provider": "mock", "model": "mock-extract-1", "requests": 6.0, "inputTokens": 43.0},
			"llm/embeddings":                  {"provider": "mock", "model": "mock-hash-embedding-1", "requests": 6.0},
		} {
			report := filepath.Join(t.TempDir(), "report.json")
			cmd := exec.Command(e.openflange, "run", filepath.FromSlash(pipe), "--grant", "subprocess", "--report", report)
			cmd.Env = append(os.Environ(), "NO_COLOR=1")
			in, err := os.Open(filepath.Join("llm", "feedback.ndjson"))
			if err != nil {
				t.Fatal(err)
			}
			cmd.Stdin = in
			var stderr strings.Builder
			cmd.Stderr = &stderr
			err = cmd.Run()
			in.Close()
			if err != nil {
				t.Fatalf("%s: %v\n%s", pipe, err, stderr.String())
			}
			var rep struct {
				Nodes map[string]struct {
					Usage map[string]any `json:"usage"`
				} `json:"nodes"`
			}
			data, _ := os.ReadFile(report)
			if err := json.Unmarshal(data, &rep); err != nil || len(rep.Nodes) != 1 {
				t.Fatalf("%s: report: %v\n%s", pipe, err, data)
			}
			for _, n := range rep.Nodes {
				for k, v := range want {
					if n.Usage[k] != v {
						t.Errorf("%s: usage.%s = %v, want %v (usage: %v)", pipe, k, n.Usage[k], v, n.Usage)
					}
				}
			}
			if strings.Contains(stderr.String(), "usage {") {
				t.Errorf("%s: the stderr fallback was used although the endpoint is offered:\n%s", pipe, stderr.String())
			}
		}
		// run by hand (no configuration document): the stderr line is the fallback
		cmd := exec.Command("python3", filepath.Join("llm", "llm-summarise", "summarise.py"))
		cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
		cmd.Stdin = strings.NewReader(`{"id":1,"text":"late delivery"}` + "\n")
		var stderr strings.Builder
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil || !strings.Contains(stderr.String(), `usage {"provider":"mock","model":"mock-summary-1","requests":1,"inputTokens":2`) {
			t.Errorf("fallback: %v, stderr %q", err, stderr.String())
		}
	})

	manifests, tests := discover(t)

	for _, manifest := range manifests {
		dir := filepath.Dir(manifest)
		t.Run("validate/"+filepath.ToSlash(dir), func(t *testing.T) {
			beside, _ := filepath.Glob(filepath.Join(dir, "tests", "*.test.yaml"))
			if len(beside) == 0 {
				t.Fatalf("%s has no tests/*.test.yaml beside its manifest", dir)
			}
			for _, test := range beside { // a manifest needs what its tests need
				e.require(t, requiresOf(t, test)...)
			}
			e.run(t, "validate", dir)
		})
	}

	// Pipeline files that are not a manifest's implementation.
	for file, needs := range map[string][]string{
		"llm/feedback-routing/pipeline.rules.yaml": {"python3"},
		"python-http-enrich/pipeline.yaml":         {"python3", "http-client"},
	} {
		t.Run("validate/"+file, func(t *testing.T) {
			e.require(t, needs...)
			e.run(t, "validate", filepath.FromSlash(file))
		})
	}

	for _, test := range tests {
		t.Run("test/"+filepath.ToSlash(test), func(t *testing.T) {
			e.require(t, requiresOf(t, test)...)
			e.run(t, "test", test, "--offline")
		})
	}
}

// require skips the test, with the reason, when a requirement is missing.
func (e *env) require(t *testing.T, needs ...string) {
	t.Helper()
	for _, need := range needs {
		if reason, ok := e.missing[need]; ok {
			if requireAll() {
				t.Fatalf("needs %s — %s (OPENFLANGE_EXAMPLES_REQUIRE_ALL is set, so this is a failure, not a skip)", need, reason)
			}
			t.Skipf("needs %s — %s", need, reason)
		}
	}
}

func (e *env) run(t *testing.T, args ...string) {
	t.Helper()
	cmd := exec.Command(e.openflange, args...)
	cmd.Env = append(os.Environ(), "NO_COLOR=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("openflange %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

// prepare builds the runner and the Go example, starts the HTTP example's
// server when it can be used, and records everything that is missing.
func prepare(t *testing.T) *env {
	t.Helper()
	e := &env{missing: map[string]string{}}
	tmp := t.TempDir()

	e.openflange = os.Getenv("OPENFLANGE")
	if e.openflange == "" {
		e.openflange = filepath.Join(tmp, "openflange")
		build := exec.Command("go", "build", "-o", e.openflange, "../cmd/openflange")
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("building openflange: %v\n%s", err, out)
		}
	}

	if _, err := exec.LookPath("Rscript"); err != nil {
		e.missing["Rscript"] = "Rscript is not on PATH"
	} else if exec.Command("Rscript", "--vanilla", "-e", "library(jsonlite)").Run() != nil {
		e.missing["Rscript"] = "the R package jsonlite is not installed"
	}
	for tool, reason := range map[string]string{
		"duckdb":  "the duckdb CLI is not on PATH",
		"node":    "node is not on PATH",
		"python3": "python3 is not on PATH",
	} {
		if _, err := exec.LookPath(tool); err != nil {
			e.missing[tool] = reason
		}
	}

	build := exec.Command("go", "build", "-o", filepath.Join("go-multiport-validate", "bin", "validate-email"), "./go-multiport-validate")
	if out, err := build.CombinedOutput(); err != nil {
		e.missing["go"] = "go build of examples/go-multiport-validate failed: " + strings.TrimSpace(string(out))
	}

	if _, err := os.Stat(filepath.Join("npm-wrapper", "node_modules", "ms")); err != nil {
		e.missing["node_modules"] = "examples/npm-wrapper is not installed (run: cd examples/npm-wrapper && npm ci --ignore-scripts)"
	}

	// Runner capabilities, from the feature flags of `openflange version --capabilities --json`.
	var caps struct {
		Capabilities struct {
			Features map[string]bool `json:"features"`
		} `json:"capabilities"`
	}
	if out, err := exec.Command(e.openflange, "version", "--capabilities", "--json").Output(); err == nil {
		_ = json.Unmarshal(out, &caps)
	}
	if !caps.Capabilities.Features["multi-port"] {
		e.missing["multi-port"] = "this openflange has no multi-port executable support (see: openflange version --capabilities)"
	}
	if !caps.Capabilities.Features["http-client"] {
		e.missing["http-client"] = "this openflange has no HTTP client adapter (see: openflange version --capabilities)"
	}

	e.startServer(t)
	return e
}

// startServer runs examples/python-http-enrich/server.py for the duration of
// the test, unless something already listens on its port.
func (e *env) startServer(t *testing.T) {
	t.Helper()
	if _, ok := e.missing["python3"]; ok {
		e.missing["server"] = "python3 is needed to start examples/python-http-enrich/server.py"
		return
	}
	if conn, err := net.DialTimeout("tcp", serverAddr, 200*time.Millisecond); err == nil {
		conn.Close()
		e.missing["server"] = "port 8765 is already in use; not starting a second server"
		return
	}
	// The server stops when its stdin closes, so it cannot outlive this
	// process even if the test binary is killed.
	server := exec.Command("python3", filepath.Join("python-http-enrich", "server.py"), "--exit-on-stdin-eof")
	stdin, err := server.StdinPipe()
	if err == nil {
		err = server.Start()
	}
	if err != nil {
		e.missing["server"] = "examples/python-http-enrich/server.py did not start: " + err.Error()
		return
	}
	t.Cleanup(func() {
		stdin.Close()
		server.Process.Kill()
		server.Wait()
	})
	for range 50 {
		if resp, err := http.Get("http://" + serverAddr + "/pipes"); err == nil {
			resp.Body.Close()
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	e.missing["server"] = "examples/python-http-enrich/server.py did not answer on " + serverAddr
}

// discover returns every OPENFLANGE.md and every *.test.yaml under examples/,
// skipping node_modules and dot-directories as the specification does.
func discover(t *testing.T) (manifests, tests []string) {
	t.Helper()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if name == "node_modules" || (strings.HasPrefix(name, ".") && path != ".") {
				return filepath.SkipDir
			}
			return nil
		}
		switch {
		case name == "OPENFLANGE.md":
			manifests = append(manifests, path)
		case strings.HasSuffix(name, ".test.yaml"):
			tests = append(tests, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(manifests)
	sort.Strings(tests)
	if len(manifests) == 0 || len(tests) == 0 {
		t.Fatal("no examples found: run from the examples directory (go test ./examples/...)")
	}
	return manifests, tests
}

// requiresOf reads the "# requires: a, b" marker on the first line of a test file.
func requiresOf(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	if !scanner.Scan() {
		return nil
	}
	list, ok := strings.CutPrefix(scanner.Text(), "# requires:")
	if !ok {
		return nil
	}
	var needs []string
	for _, need := range strings.Split(list, ",") {
		if need = strings.TrimSpace(need); need != "" {
			needs = append(needs, need)
		}
	}
	return needs
}
