package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

type served struct {
	URL   string `json:"url"`
	Auth  string `json:"auth"`
	Pipes []struct {
		ID, Version string
	} `json:"pipes"`
	cmd    *exec.Cmd
	stderr *bytes.Buffer
	// stop sends SIGTERM (once) and returns the final process state.
	stop func() *os.ProcessState
}

func (s *served) host() string { return strings.TrimPrefix(s.URL, "http://") }

// startServe runs `openflange serve --json` as a separate process and waits
// for its startup document. The process is stopped with SIGTERM at cleanup
// and must exit 0.
func startServe(t testing.TB, env []string, args ...string) *served {
	t.Helper()
	cmd := exec.Command(bin, append([]string{"serve", "--json", "--addr", "127.0.0.1:0"}, args...)...)
	cmd.Dir = repoRoot(t)
	cmd.Env = append(os.Environ(), env...)
	s := &served{cmd: cmd, stderr: &bytes.Buffer{}}
	cmd.Stderr = s.stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stopped := false
	stop := func() *os.ProcessState {
		if !stopped {
			stopped = true
			_ = cmd.Process.Signal(syscall.SIGTERM)
			_ = cmd.Wait()
		}
		return cmd.ProcessState
	}
	s.stop = stop
	t.Cleanup(func() {
		if st := stop(); st.ExitCode() != 0 {
			t.Errorf("serve exited with %d after SIGTERM\n%s", st.ExitCode(), s.stderr)
		}
	})
	got := make(chan error, 1)
	go func() { got <- json.NewDecoder(bufio.NewReader(out)).Decode(s) }()
	select {
	case err := <-got:
		if err != nil {
			stop()
			t.Fatalf("serve did not start: %v\n%s", err, s.stderr)
		}
	case <-time.After(30 * time.Second):
		stop()
		t.Fatalf("serve did not start in time\n%s", s.stderr)
	}
	return s
}

func TestServeStartupAndRefusals(t *testing.T) {
	// refuses a non-loopback address without a token, before binding
	r := cli(t, "", "serve", "./examples/email", "--addr", "0.0.0.0:0")
	if r.code != 2 || r.stdout != "" {
		t.Errorf("non-loopback without token: %+v", r)
	}
	mustContain(t, "stderr", r.stderr, "E_PERMISSION", "without authentication", "OPENFLANGE_SERVE_TOKEN", "--insecure-no-auth")
	for _, bad := range [][]string{
		{"serve"}, {"serve", "./examples/email", "--addr", "nonsense"}, {"serve", "./examples/email", "--max-sessions", "0"},
		{"serve", "./examples/email", "--session-ttl", "soon"}, {"serve", "./does/not/exist"}, {"serve", "./docs"},
	} {
		if r := cli(t, "", bad...); r.code != 2 {
			t.Errorf("%v: code %d\n%s", bad, r.code, r.stderr)
		}
	}
	// a pipe that needs a grant is refused at startup, with the flag in the hint
	// (a script pipe: everything it needs is in the repository, nothing is built)
	if r := cli(t, "", "serve", "./examples/batch-python", "--addr", "127.0.0.1:0"); r.code != 2 || !strings.Contains(r.stderr, "--grant subprocess") {
		t.Errorf("ungranted pipe: %+v", r)
	}

	// the human startup card, with the token from the environment
	const token = "test-serve-token-0123456789"
	cmd := exec.Command(bin, "serve", "./examples/email", "--addr", "127.0.0.1:0", "--no-color", "--verbose")
	cmd.Dir = repoRoot(t)
	cmd.Env = append(os.Environ(), ServeTokenEnv+"="+token)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(stderr)
	var card []string
	base := ""
	for sc.Scan() {
		line := sc.Text()
		card = append(card, line)
		if f := strings.Fields(line); len(f) == 2 && f[0] == "listening" {
			base = f[1]
		}
		if strings.Contains(line, "Ctrl-C") {
			break
		}
	}
	text := strings.Join(card, "\n")
	mustContain(t, "startup card", text, "OpenFlange HTTP Pipe Protocol server", "listening  http://127.0.0.1:", "bearer token from "+ServeTokenEnv,
		"lowercase", "0.1.0", "normalize-and-mask-email-branching", "out: masked, normalized, rejected",
		`curl -s -H "Authorization: Bearer $`+ServeTokenEnv+`" `+base+"/pipes", "/pipes/lowercase/sessions")
	// one request without and one with the token; --verbose logs both
	for _, tok := range []string{"", token} {
		req, _ := http.NewRequest("GET", base+"/pipes", nil)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if want := map[string]int{"": 401, token: 200}[tok]; resp.StatusCode != want {
			t.Errorf("token %t: HTTP %d, want %d", tok != "", resp.StatusCode, want)
		}
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	var rest []string
	for sc.Scan() {
		rest = append(rest, sc.Text())
	}
	if err := cmd.Wait(); err != nil {
		t.Errorf("graceful shutdown: %v", err)
	}
	log := strings.Join(rest, "\n")
	mustContain(t, "access log", log, "GET /pipes 401", "GET /pipes 200", "stopped")
	if strings.Contains(text+log+stdout.String(), token) {
		t.Error("the token was printed")
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout is for data only: %q", stdout.String())
	}
}

func TestServeJSONAndTokenFlag(t *testing.T) {
	s := startServe(t, nil, "./examples/email/pipes/lowercase", "--token", "flag-token-abcdef", "--base-path", "/v1")
	if !strings.HasSuffix(s.URL, "/v1") || len(s.Pipes) != 1 || s.Pipes[0].ID != "lowercase" || s.Auth != "bearer token from --token" {
		t.Errorf("startup document: %+v", s)
	}
	resp, err := http.Get(s.URL + "/pipes")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Errorf("without token: %d", resp.StatusCode)
	}
	// the client side: the token comes from an environment variable named by --credential
	r := runIn(t, repoRoot(t), "\"HeLLo\"\n", []string{"LOWER_TOKEN=flag-token-abcdef"}, "run", s.URL+"/pipes/lowercase",
		"--credential", s.host()[:strings.Index(s.host(), "/")]+"=LOWER_TOKEN", "--grant", "network="+s.host()[:strings.Index(s.host(), "/")], "--grant", "remoteData=127.0.0.1")
	if r.code != 0 || r.stdout != "\"hello\"\n" {
		t.Errorf("run by URL with credential: %+v", r)
	}
	// without it: E_PERMISSION and the exact flag
	r = cli(t, "\"x\"\n", "run", s.URL+"/pipes/lowercase", "--trusted")
	if r.code != 2 || !strings.Contains(r.stderr, "E_PERMISSION") || !strings.Contains(r.stderr, "--credential ") {
		t.Errorf("run without credential: %+v", r)
	}
	// a pasted token is refused without being echoed; an unset variable is named
	r = cli(t, "", "run", s.URL+"/pipes/lowercase", "--credential", "127.0.0.1=flag-token-abcdef!")
	if r.code != 2 || strings.Contains(r.stderr, "flag-token-abcdef") || !strings.Contains(r.stderr, "NAME of an environment variable") {
		t.Errorf("pasted token: %+v", r)
	}
	r = cli(t, "", "run", s.URL+"/pipes/lowercase", "--credential", "127.0.0.1=SURELY_UNSET_VARIABLE_42")
	if r.code != 2 || !strings.Contains(r.stderr, "SURELY_UNSET_VARIABLE_42 is not set") {
		t.Errorf("unset variable: %+v", r)
	}
}

// A pipeline node that references a pipe served by a second `openflange
// serve` process produces the same output as the all-local pipeline.
func TestServeInteropWithLocalRun(t *testing.T) {
	s := startServe(t, nil, "./examples/email")
	dir := emailCopy(t)
	pipeline := func(maskRef, grants string) string {
		return "spec: openflange.org/pipeline/v0.1\nnodes:\n  lowercase:\n    pipe: ../pipes/lowercase" +
			"\n    inputs: {text: {from: inputs.email}}\n  mask:\n    pipe: " + maskRef + "\n    inputs: {email: {from: lowercase.outputs.text}}\n" +
			"    parameters: {character: \"#\", preserveFirst: 2}\n" + grants +
			"outputs:\n  masked: {from: mask.outputs.email}\n  rejected: {from: mask.outputs.rejected}\n"
	}
	writeFiles(t, dir, map[string]string{
		"local/pipeline.yaml":     pipeline("../pipes/mask-email", ""),
		"remote/pipeline.yaml":    pipeline(s.URL+"/pipes/mask-email", fmt.Sprintf("    grants: {network: [%q], remoteData: [\"127.0.0.1\"]}\n", s.host())),
		"ungranted/pipeline.yaml": pipeline(s.URL+"/pipes/mask-email", ""),
	})
	var in strings.Builder
	for i := 0; i < 2000; i++ {
		fmt.Fprintf(&in, "\"User%d@Example.COM\"\n", i)
		if i%7 == 0 {
			in.WriteString("\"not an address\"\n")
		}
	}
	outputs := func(name string) (string, string) {
		masked, rejected := filepath.Join(dir, name+"-masked.ndjson"), filepath.Join(dir, name+"-rejected.ndjson")
		r := runIn(t, dir, in.String(), nil, "run", filepath.Join(dir, name, "pipeline.yaml"), "--output", "masked="+masked, "--output", "rejected="+rejected,
			"--report", filepath.Join(dir, name+"-report.json"))
		if r.code != 0 {
			t.Fatalf("%s run: %+v", name, r)
		}
		m, _ := os.ReadFile(masked)
		rj, _ := os.ReadFile(rejected)
		return string(m), string(rj)
	}
	lm, lr := outputs("local")
	rm, rr := outputs("remote")
	if lm != rm || lr != rr {
		t.Errorf("remote and local runs differ: masked %d vs %d bytes, rejected %d vs %d bytes", len(rm), len(lm), len(rr), len(lr))
	}
	if strings.Count(lm, "\n") != 2000 || strings.Count(lr, "\n") != 286 || !strings.HasPrefix(lm, "\"us##0@example.com\"\n") {
		t.Errorf("unexpected local result: %d masked, %d rejected, first %q", strings.Count(lm, "\n"), strings.Count(lr, "\n"), strings.SplitN(lm, "\n", 2)[0])
	}
	// the plan shows where the node runs, the report what the server said
	v := runIn(t, dir, "", nil, "validate", filepath.Join(dir, "remote", "pipeline.yaml"), "--plan", "--json")
	mustContain(t, "plan", v.stdout, `"location": "remote-http"`, s.URL+"/pipes/mask-email")
	rep, _ := os.ReadFile(filepath.Join(dir, "remote-report.json"))
	mustContain(t, "report", string(rep), `"state": "completed"`, `"server": "`+s.host()+`"`, `"revision"`)
	// without the grants: refused before anything is sent, with the exact flags
	r := runIn(t, dir, in.String(), nil, "run", filepath.Join(dir, "ungranted", "pipeline.yaml"), "--output", "masked=-", "--output", "rejected=/dev/null")
	if r.code != 2 || r.stdout != "" {
		t.Errorf("ungranted: %+v", r)
	}
	mustContain(t, "stderr", r.stderr, "E_PERMISSION", "--grant network="+s.host(), "--grant remoteData=127.0.0.1")
	// a remote failure is the node's structured error
	r = runIn(t, dir, "\"a@b.c\"\n\"broken\"\n", nil, "run", s.URL+"/pipes/normalize-and-mask-email", "--trusted", "--json")
	if r.code != 1 || !strings.Contains(r.stderr, "E_RUNTIME") || !strings.Contains(r.stderr, "normalize-and-mask-email on "+s.host()) {
		t.Errorf("remote failure: %+v", r)
	}
}

type recordGen struct {
	n, total int
	buf      []byte
}

func (g *recordGen) Read(p []byte) (int, error) {
	for len(g.buf) < len(p) && g.n < g.total {
		g.buf = append(g.buf, fmt.Sprintf("\"RECORD-%08d-%s\"\n", g.n, strings.Repeat("X", 60))...)
		g.n++
	}
	if len(g.buf) == 0 {
		return 0, io.EOF
	}
	n := copy(p, g.buf)
	g.buf = g.buf[n:]
	return n, nil
}

type lineCounter struct {
	lines, bytes int64
	last         []byte
}

func (c *lineCounter) Write(p []byte) (int, error) {
	c.lines += int64(bytes.Count(p, []byte("\n")))
	c.bytes += int64(len(p))
	if i := bytes.LastIndexByte(p[:len(p)-1], '\n'); i >= 0 && p[len(p)-1] == '\n' {
		c.last = append(c.last[:0], p[i+1:]...)
	}
	return len(p), nil
}

// 1.2 million records (≈ 95 MB) travel stdin → client → HTTP → serve → HTTP
// → client → stdout; neither process may hold the stream in memory.
func TestServeLargeStreamBoundedMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("large stream")
	}
	const total = 1_200_000
	s := startServe(t, nil, "./examples/email/pipes/lowercase")
	cmd := exec.Command(bin, "run", s.URL+"/pipes/lowercase", "--trusted", "--quiet")
	cmd.Dir = repoRoot(t)
	cmd.Stdin = &recordGen{total: total}
	out := &lineCounter{}
	var stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = out, &stderr
	start := time.Now()
	if err := cmd.Run(); err != nil {
		t.Fatalf("client: %v\n%s", err, stderr.String())
	}
	elapsed := time.Since(start)
	if out.lines != total || !strings.HasPrefix(string(out.last), fmt.Sprintf("\"record-%08d-xxx", total-1)) {
		t.Fatalf("got %d records, last %q", out.lines, out.last)
	}
	clientRSS := cmd.ProcessState.SysUsage().(*syscall.Rusage).Maxrss / 1024
	// stop the server to read its peak memory
	st := s.stop()
	serverRSS := st.SysUsage().(*syscall.Rusage).Maxrss / 1024
	mb := float64(out.bytes) / (1 << 20)
	t.Logf("%d records, %.0f MiB in %s (%.0f records/s, %.1f MiB/s); peak RSS: client %d MiB, server %d MiB",
		total, mb, elapsed.Round(time.Millisecond), float64(total)/elapsed.Seconds(), mb/elapsed.Seconds(), clientRSS, serverRSS)
	if st.ExitCode() != 0 {
		t.Errorf("server exit code %d\n%s", st.ExitCode(), s.stderr)
	}
	const limit = 64 // MiB; the stream is ~95 MiB
	if clientRSS > limit || serverRSS > limit {
		t.Errorf("memory is not bounded: client %d MiB, server %d MiB (limit %d MiB for a %.0f MiB stream)", clientRSS, serverRSS, limit, mb)
	}
}
