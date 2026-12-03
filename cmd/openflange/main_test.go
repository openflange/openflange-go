package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/openflange/openflange-go"
)

// The CLI is tested as a real process: exit codes, stdout/stderr separation
// and signal handling are part of its contract.

var bin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "openflange-cli-test")
	if err != nil {
		panic(err)
	}
	bin = filepath.Join(dir, "openflange")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "cannot build the CLI: %v\n%s", err, out)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

type result struct {
	stdout, stderr string
	code           int
}

func repoRoot(t testing.TB) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func runIn(t testing.TB, dir, stdin string, env []string, args ...string) result {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader(stdin)
	cmd.Env = append(os.Environ(), env...)
	var so, se bytes.Buffer
	cmd.Stdout, cmd.Stderr = &so, &se
	err := cmd.Run()
	code := 0
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		code = ee.ExitCode()
	} else if err != nil {
		t.Fatalf("%v: %v", args, err)
	}
	return result{so.String(), se.String(), code}
}

func cli(t testing.TB, stdin string, args ...string) result {
	return runIn(t, repoRoot(t), stdin, nil, args...)
}

func mustContain(t testing.TB, label, s string, subs ...string) {
	t.Helper()
	for _, sub := range subs {
		if !strings.Contains(s, sub) {
			t.Errorf("%s does not contain %q:\n%s", label, sub, s)
		}
	}
}

func writeFiles(t testing.TB, dir string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRunEmailFixture(t *testing.T) {
	r := cli(t, "\"Alice@Example.COM\"\n", "run", "./examples/email/normalize-and-mask-email")
	if r.code != 0 || r.stdout != "\"a***e@example.com\"\n" {
		t.Fatalf("code=%d stdout=%q stderr=%q", r.code, r.stdout, r.stderr)
	}
	mustContain(t, "stderr", r.stderr, "completed in", "email: 1 record")
	if strings.Contains(r.stderr, "\x1b[") {
		t.Errorf("colour codes on a non-terminal: %q", r.stderr)
	}
	q := cli(t, "\"Alice@Example.COM\"\n", "run", "./examples/email/normalize-and-mask-email", "--quiet")
	if q.code != 0 || q.stderr != "" || q.stdout != r.stdout {
		t.Errorf("--quiet: code=%d stderr=%q", q.code, q.stderr)
	}
}

func TestRunBranchingOutputs(t *testing.T) {
	norm := filepath.Join(t.TempDir(), "normalized.ndjson")
	r := cli(t, "\"Alice@Example.COM\"\n\"Bob@Example.org\"\n", "run", "./examples/email/normalize-and-mask-email-branching",
		"--output", "masked=-", "--output", "normalized="+norm)
	if r.code != 0 || r.stdout != "\"a***e@example.com\"\n\"b*b@example.org\"\n" {
		t.Fatalf("code=%d stdout=%q stderr=%q", r.code, r.stdout, r.stderr)
	}
	got, _ := os.ReadFile(norm)
	if string(got) != "\"alice@example.com\"\n\"bob@example.org\"\n" {
		t.Errorf("normalized file: %q", got)
	}
	mustContain(t, "summary", r.stderr, "masked: 2 records", "normalized: 2 records")
	// several required outputs and no binding: a usage error naming the flags
	u := cli(t, "", "run", "./examples/email/normalize-and-mask-email-branching")
	if u.code != 2 {
		t.Errorf("want usage error, got code %d", u.code)
	}
	mustContain(t, "usage error", u.stderr, "--output masked=", "--output normalized=")
}

func TestRunFailureAndReport(t *testing.T) {
	rep := filepath.Join(t.TempDir(), "report.json")
	r := cli(t, "\"not-an-address\"\n", "run", "./examples/email/normalize-and-mask-email", "--report", rep)
	if r.code != 1 {
		t.Fatalf("a failed run exits 1, got %d: %s", r.code, r.stderr)
	}
	mustContain(t, "stderr", r.stderr, "E_RUNTIME", "rejected", "hint:", "failed in")
	if strings.Contains(r.stderr, "goroutine ") || strings.Contains(r.stderr, ".go:") {
		t.Errorf("stack trace or Go source position leaked: %s", r.stderr)
	}
	var report struct {
		State string
		Error struct{ Code, Node string }
		Nodes map[string]struct{ State string }
	}
	raw, _ := os.ReadFile(rep)
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatalf("report is not JSON: %v\n%s", err, raw)
	}
	if report.State != "failed" || report.Error.Code != "E_RUNTIME" || len(report.Nodes) == 0 {
		t.Errorf("report: %s", raw)
	}
	// --report - goes to stderr, never to stdout
	r2 := cli(t, "\"A@b.c\"\n", "run", "./examples/email/normalize-and-mask-email", "--report", "-")
	if r2.stdout != "\"*@b.c\"\n" || !strings.Contains(r2.stderr, `"runId"`) {
		t.Errorf("stdout=%q stderr=%q", r2.stdout, r2.stderr)
	}
}

func TestRunParamsAndSuggestions(t *testing.T) {
	r := cli(t, "\"alice@example.com\"\n", "run", "./examples/email/pipes/mask-email", "--param", "character=#", "--param", "preserveFirst=2")
	if r.code != 0 || r.stdout != "\"al##e@example.com\"\n" {
		t.Fatalf("code=%d stdout=%q stderr=%q", r.code, r.stdout, r.stderr)
	}
	bad := cli(t, "", "run", "./examples/email/pipes/mask-email", "--param", "charcter=#")
	if bad.code != 2 {
		t.Errorf("validation errors exit 2, got %d", bad.code)
	}
	mustContain(t, "stderr", bad.stderr, "E_PARAM", "did you mean `character`?")
	oob := cli(t, "", "run", "./examples/email/pipes/mask-email", "--param", "preserveFirst=99")
	mustContain(t, "stderr", oob.stderr, "E_PARAM", "preserveFirst")
	if oob.code != 2 {
		t.Errorf("code %d", oob.code)
	}
	std := cli(t, "{\"age\":30}\n{\"age\":3}\n", "run", "std:filter", "--param", `expr=item["age"] >= 18`, "-q")
	if std.code != 0 || std.stdout != "{\"age\":30}\n" {
		t.Errorf("std:filter: %+v", std)
	}
}

func TestUsageErrors(t *testing.T) {
	r := cli(t, "", "runn")
	if r.code != 2 || !strings.Contains(r.stderr, "did you mean `openflange run`?") {
		t.Errorf("unknown command: %+v", r)
	}
	r = cli(t, "", "run", "./examples/email/pipes/lowercase", "--parm", "x=1")
	if r.code != 2 || !strings.Contains(r.stderr, "did you mean --param?") {
		t.Errorf("unknown flag: %+v", r)
	}
	r = cli(t, "", "run", "./does/not/exist")
	if r.code != 2 || r.stdout != "" {
		t.Errorf("missing target: %+v", r)
	}
	r = cli(t, "")
	if r.code != 2 || !strings.Contains(r.stderr, "USAGE") {
		t.Errorf("no arguments: %+v", r)
	}
}

func TestHelp(t *testing.T) {
	r := cli(t, "", "help")
	if r.code != 0 {
		t.Fatalf("help: %+v", r)
	}
	mustContain(t, "overview", r.stdout, "COMMANDS", "EXAMPLES", "openflange run ./examples/email/normalize-and-mask-email", "openflange init")
	for _, c := range commands {
		h := cli(t, "", "help", c.name)
		if h.code != 0 || !strings.Contains(h.stdout, "USAGE") || !strings.Contains(h.stdout, "--json") {
			t.Errorf("help %s: %+v", c.name, h)
		}
		if h2 := cli(t, "", c.name, "--help"); h2.stdout != h.stdout {
			t.Errorf("`%s --help` differs from `help %s`", c.name, c.name)
		}
	}
	r = cli(t, "", "help", "validat")
	if r.code != 2 || !strings.Contains(r.stderr, "did you mean `openflange help validate`?") {
		t.Errorf("help typo: %+v", r)
	}
}

func TestVersionAndStartup(t *testing.T) {
	r := cli(t, "", "version")
	if r.code != 0 || !strings.HasPrefix(r.stdout, "openflange "+openflange.Version+" ") {
		t.Fatalf("%+v", r)
	}
	var times []time.Duration
	for i := 0; i < 7; i++ {
		start := time.Now()
		cli(t, "", "version")
		times = append(times, time.Since(start))
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	t.Logf("`openflange version` wall time: min %s, median %s", times[0], times[len(times)/2])
	if times[0] > 250*time.Millisecond {
		t.Errorf("start-up is too slow: %s", times[0])
	}
	c := cli(t, "", "version", "--capabilities", "--json")
	var v struct {
		Version      string
		Capabilities struct {
			Specs    []string
			Std      []string
			Features map[string]bool
			Adapters []struct{ Adapter, Type string }
		}
	}
	if err := json.Unmarshal([]byte(c.stdout), &v); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, c.stdout)
	}
	if len(v.Capabilities.Std) != 28 || !v.Capabilities.Features["windows"] || len(v.Capabilities.Adapters) == 0 {
		t.Errorf("capabilities: %s", c.stdout)
	}
	txt := cli(t, "", "version", "--capabilities")
	mustContain(t, "capabilities", txt.stdout, "ADAPTERS", "FEATURES", "STANDARD PIPES (28)")
}

const brokenPipeline = `spec: openflange.org/pipeline/v0.1
nodes:
  lowercase:
    pipe: ./pipes/lowercase
    inputs:
      text: {from: inputs.email}
  mask:
    pipe: ./pipes/mask-email
    inputs:
      emial: {from: lowercase.outputs.txt}
    parameters:
      preserveFirst: 12
      charcter: "#"
  shout:
    pipe: std:mapp
    inputs:
      in: {from: mask.inputs.email}
outputs:
  masked: {from: mask.outputs.email}
  loud: {from: shoutt.outputs.out}
`

func emailCopy(t testing.TB) string {
	t.Helper()
	dir := t.TempDir()
	src := filepath.Join(repoRoot(t), "examples", "email")
	err := filepath.Walk(src, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		if info.IsDir() {
			return os.MkdirAll(filepath.Join(dir, rel), 0o755)
		}
		if info.Name() == "openflange.lock.yaml" {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dir, rel), b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestValidateReportsEverythingWithSuggestions(t *testing.T) {
	dir := emailCopy(t)
	writeFiles(t, dir, map[string]string{"broken.yaml": brokenPipeline})
	r := runIn(t, dir, "", nil, "validate", "broken.yaml")
	if r.code != 2 || r.stdout != "" {
		t.Fatalf("code=%d stdout=%q", r.code, r.stdout)
	}
	mustContain(t, "stderr", r.stderr,
		"E_REF", "did you mean `std:map`?", "did you mean `shout.outputs.out`?",
		"E_DIRECTION", "E_PARAM", "did you mean `character`?", "preserveFirst",
		"broken.yaml:10", "emial: {from: lowercase.outputs.txt}", "^", "invalid:")
	if n := strings.Count(r.stderr, "\nE_") + 1; n < 6 {
		t.Errorf("expected all problems in one pass, got %d:\n%s", n, r.stderr)
	}
	j := runIn(t, dir, "", nil, "validate", "broken.yaml", "--json")
	var v struct {
		Valid  bool
		Errors []struct {
			Code, Message, File, Hint string
			Line                      int
		}
	}
	if err := json.Unmarshal([]byte(j.stdout), &v); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, j.stdout)
	}
	if v.Valid || len(v.Errors) < 6 || j.code != 2 || j.stderr != "" {
		t.Errorf("json: code=%d stderr=%q %s", j.code, j.stderr, j.stdout)
	}
	for _, e := range v.Errors {
		if e.Code == "" || e.Message == "" || e.File == "" || e.Line == 0 {
			t.Errorf("error without code or location: %+v", e)
		}
	}
}

func TestValidatePlan(t *testing.T) {
	r := cli(t, "", "validate", "./examples/email/normalize-and-mask-email-branching", "--plan")
	if r.code != 0 {
		t.Fatalf("%+v", r)
	}
	mustContain(t, "plan", r.stdout, "NODES (execution order)", "1. lowercase", "2. mask", "text -> mask.inputs.email, outputs.normalized",
		"EDGES", "inputs.email -> lowercase.inputs.text  application/x-ndjson", "OUTPUTS")
	mustContain(t, "stderr", r.stderr, "valid:")
	// as `run` would compile it: the optional output `rejected` is bound, so
	// its edge is in the plan (without the binding it is disconnected)
	j := cli(t, "", "validate", "./examples/email/normalize-and-mask-email-branching", "--plan", "--json", "--output", "rejected=-")
	var v struct {
		Valid bool
		Plan  struct {
			Nodes map[string]struct {
				Adapter, Location string
				EnabledOutputs    []string
			}
			Edges []struct{ From, To, MediaType string }
		}
	}
	if err := json.Unmarshal([]byte(j.stdout), &v); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, j.stdout)
	}
	if !v.Valid || len(v.Plan.Nodes) != 2 || len(v.Plan.Edges) != 5 || v.Plan.Nodes["mask"].Location != "local-go" {
		t.Errorf("plan json: %s", j.stdout)
	}
	if u := cli(t, "", "validate", "./examples/email/normalize-and-mask-email-branching", "--plan", "--json"); !strings.Contains(u.stdout, `"valid": true`) ||
		strings.Contains(u.stdout, `"outputs.rejected"`) {
		t.Errorf("unbound optional output still in the plan: %s", u.stdout)
	}
	// a pipe on its own, and a std pipe whose required parameter is unset
	if p := cli(t, "", "validate", "./examples/email/pipes/mask-email"); p.code != 0 {
		t.Errorf("pipe: %+v", p)
	}
	if p := cli(t, "", "validate", "std:filter"); p.code != 0 || !strings.Contains(p.stderr, "expr") {
		t.Errorf("std:filter: %+v", p)
	}
}

func TestInspect(t *testing.T) {
	r := cli(t, "", "inspect", "./examples/email/pipes/mask-email")
	if r.code != 0 {
		t.Fatalf("%+v", r)
	}
	mustContain(t, "card", r.stdout, "Mask email  mask-email@0.1.0", "INPUTS", "OUTPUTS", "rejected  records  optional",
		"PARAMETERS", "preserveFirst  integer  default 1, 0..8", "IMPLEMENTATION", "starlark script mask.star",
		"PERMISSIONS NEEDED", "none", "RUN IT", "openflange run ./examples/email/pipes/mask-email")
	l := cli(t, "", "inspect", "./examples/email/pipes/lowercase")
	mustContain(t, "card", l.stdout, "cardinality one-to-one, deterministic", "function-like")
	j := cli(t, "", "inspect", "std:window", "--json")
	var v struct {
		ID           string
		PipeKind     string
		FunctionLike bool
		Parameters   map[string]struct{ Type string }
		Requires     []string
	}
	if err := json.Unmarshal([]byte(j.stdout), &v); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, j.stdout)
	}
	if v.ID != "window" || v.Parameters["size"].Type != "integer" || len(v.Requires) != 1 {
		t.Errorf("inspect json: %s", j.stdout)
	}
	if e := cli(t, "", "inspect", "std:windw"); e.code != 2 || !strings.Contains(e.stderr, "std:window") {
		t.Errorf("typo: %+v", e)
	}
}

func TestTestCommand(t *testing.T) {
	r := cli(t, "", "test", "./examples/email/pipes/mask-email")
	if r.code != 0 || !strings.Contains(r.stdout, "ok 14 tests passed in 1 file") {
		t.Fatalf("%+v", r)
	}
	// the email example needs nothing but this binary; examples that need
	// other tools or a running server are covered by examples/examples_test.go
	all := cli(t, "", "test", "./examples/email", "--json")
	var sum struct {
		Passed, Failed, Files int
		Results               []struct {
			Name   string
			Passed bool
		}
	}
	if err := json.Unmarshal([]byte(all.stdout), &sum); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, all.stdout)
	}
	if all.code != 0 || sum.Failed != 0 || sum.Passed < 20 || sum.Passed != len(sum.Results) {
		t.Errorf("code=%d %+v", all.code, sum)
	}
	// a failing test shows a readable diff and exits 1
	dir := emailCopy(t)
	writeFiles(t, dir, map[string]string{"pipes/lowercase/tests/wrong.test.yaml": `spec: openflange.org/test/v0.1
tests:
  - name: expects the wrong thing
    inputs:
      text: {values: ["Alice", "BOB"]}
    expect:
      outputs:
        text: {values: ["alice", "Bob"]}
`})
	f := runIn(t, dir, "", nil, "test", "pipes/lowercase")
	if f.code != 1 {
		t.Fatalf("failing tests exit 1, got %d\n%s%s", f.code, f.stdout, f.stderr)
	}
	mustContain(t, "failure", f.stdout, "FAIL  expects the wrong thing", "wrong.test.yaml:3", "output text", `expected: "Bob"`, `actual:   "bob"`, "FAILED 1 of")
	// an invalid test file is a usage-level error
	writeFiles(t, dir, map[string]string{"pipes/lowercase/tests/wrong.test.yaml": "spec: openflange.org/test/v0.1\ntests:\n  - nam: x\n"})
	if b := runIn(t, dir, "", nil, "test", "pipes/lowercase"); b.code != 2 || !strings.Contains(b.stderr, "E_MANIFEST") {
		t.Errorf("invalid test file: %+v", b)
	}
}

func TestInitScaffoldWorks(t *testing.T) {
	dir := t.TempDir()
	r := runIn(t, dir, "", nil, "init", "shout")
	if r.code != 0 {
		t.Fatalf("%+v", r)
	}
	mustContain(t, "next steps", r.stderr, "openflange test shout", "openflange run shout")
	if v := runIn(t, dir, "", nil, "validate", "shout"); v.code != 0 {
		t.Errorf("scaffold does not validate: %+v", v)
	}
	if tr := runIn(t, dir, "", nil, "test", "shout"); tr.code != 0 {
		t.Errorf("scaffold tests fail: %+v", tr)
	}
	if rr := runIn(t, dir, "\"hello\"\n", nil, "run", "shout", "-q"); rr.stdout != "\"HELLO\"\n" {
		t.Errorf("scaffold run: %+v", rr)
	}
	before, _ := os.ReadFile(filepath.Join(dir, "shout", "OPENFLANGE.md"))
	again := runIn(t, dir, "", nil, "init", "shout")
	after, _ := os.ReadFile(filepath.Join(dir, "shout", "OPENFLANGE.md"))
	if again.code != 2 || !strings.Contains(again.stderr, "already exists") || !bytes.Equal(before, after) {
		t.Errorf("init must refuse to overwrite: %+v", again)
	}
}

func TestResolveLockedAndTamper(t *testing.T) {
	dir := emailCopy(t)
	nolock := runIn(t, dir, "\"A@b.c\"\n", nil, "run", "./normalize-and-mask-email", "--locked")
	if nolock.code != 2 || !strings.Contains(nolock.stderr, "E_LOCK") || !strings.Contains(nolock.stderr, "openflange resolve") {
		t.Errorf("--locked without a lockfile: %+v", nolock)
	}
	r := runIn(t, dir, "", nil, "resolve")
	if r.code != 0 || !strings.Contains(r.stderr, "4 references locked") {
		t.Fatalf("resolve: %+v", r)
	}
	lock, err := os.ReadFile(filepath.Join(dir, "openflange.lock.yaml"))
	if err != nil || !strings.Contains(string(lock), `"./pipes/mask-email"`) || !strings.Contains(string(lock), "sha256-") {
		t.Fatalf("lockfile: %v\n%s", err, lock)
	}
	ok := runIn(t, dir, "\"Alice@Example.COM\"\n", nil, "run", "./normalize-and-mask-email", "--locked")
	if ok.code != 0 || ok.stdout != "\"a***e@example.com\"\n" {
		t.Fatalf("locked run: %+v", ok)
	}
	star := filepath.Join(dir, "pipes", "mask-email", "mask.star")
	f, _ := os.OpenFile(star, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString("\n# tampered\n")
	f.Close()
	bad := runIn(t, dir, "\"Alice@Example.COM\"\n", nil, "run", "./normalize-and-mask-email", "--locked")
	if bad.code != 2 || bad.stdout != "" || !strings.Contains(bad.stderr, "E_LOCK") || !strings.Contains(bad.stderr, "./pipes/mask-email") {
		t.Fatalf("tampered file must fail with E_LOCK before anything runs: %+v", bad)
	}
	// without --locked the changed pipe still runs
	if free := runIn(t, dir, "\"Alice@Example.COM\"\n", nil, "run", "./normalize-and-mask-email", "-q"); free.code != 0 {
		t.Errorf("unlocked run: %+v", free)
	}
	// update accepts the change
	if u := runIn(t, dir, "", nil, "update"); u.code != 0 || !strings.Contains(u.stderr, "changed") {
		t.Errorf("update: %+v", u)
	}
	if again := runIn(t, dir, "\"Alice@Example.COM\"\n", nil, "run", "./normalize-and-mask-email", "--locked", "-q"); again.code != 0 {
		t.Errorf("locked run after update: %+v", again)
	}
}

func TestSearchOffline(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"index.json": `{"spec":"openflange.org/registry/v0.1","pipes":[
 {"id":"acme/mask-email","spec":"openflange.org/pipe/v0.1","publisher":"acme","name":"mask-email","title":"Mask email","description":"Masks e-mail addresses.","license":"Apache-2.0","keywords":["email","privacy"],"languages":["starlark"],"runtimes":["openflange-go"],"mediaTypes":["application/x-ndjson"],"distribution":{"type":"git","url":"https://example.com/acme/pipes.git","path":"mask-email"},"latest":"0.1.0","versions":[{"version":"0.1.0"}]},
 {"id":"acme/upper","spec":"openflange.org/pipe/v0.1","publisher":"acme","name":"upper","description":"Upper-cases text.","license":"MIT","keywords":["text"],"languages":["starlark"],"runtimes":[],"mediaTypes":[],"distribution":{"type":"npm","package":"@acme/upper"},"latest":"1.2.0","versions":[{"version":"1.2.0"}]}]}`})
	r := runIn(t, dir, "", nil, "search", "email", "--registry", "index.json")
	if r.code != 0 || !strings.Contains(r.stdout, "acme/mask-email") || strings.Contains(r.stdout, "acme/upper") {
		t.Errorf("search: %+v", r)
	}
	j := runIn(t, dir, "", []string{"OPENFLANGE_REGISTRY=" + filepath.Join(dir, "index.json")}, "search", "upper", "--json")
	var v struct{ Results []struct{ Name string } }
	if err := json.Unmarshal([]byte(j.stdout), &v); err != nil || len(v.Results) != 1 || v.Results[0].Name != "upper" {
		t.Errorf("search --json: %v %s", err, j.stdout)
	}
	miss := runIn(t, dir, "", nil, "search", "x", "--registry", "missing.json")
	if miss.code != 2 || !strings.Contains(miss.stderr, "hint:") {
		t.Errorf("missing registry: %+v", miss)
	}
}

func TestCompletion(t *testing.T) {
	for _, sh := range []string{"bash", "zsh", "fish"} {
		r := cli(t, "", "completion", sh)
		if r.code != 0 || !strings.Contains(r.stdout, "validate") || !strings.Contains(r.stdout, "openflange") {
			t.Errorf("%s: %+v", sh, r)
		}
	}
	if _, err := exec.LookPath("bash"); err == nil {
		script := cli(t, "", "completion", "bash").stdout
		cmd := exec.Command("bash", "-n")
		cmd.Stdin = strings.NewReader(script)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("bash completion has syntax errors: %v\n%s", err, out)
		}
	}
	if r := cli(t, "", "completion", "bsh"); r.code != 2 || !strings.Contains(r.stderr, "did you mean bash?") {
		t.Errorf("typo: %+v", r)
	}
}

const sleeper = `---
spec: openflange.org/pipe/v0.1
id: sleeper
version: 0.1.0
inputs:
  in: {kind: records}
outputs:
  out: {kind: records}
implementation:
  type: executable
  command: [sleep, "%s"]
permissions:
  subprocess: true
  environment: [OPENFLANGE_TEST_VISIBLE]
  secrets: [API_TOKEN]
---
# Sleeper

Implements the [OpenFlange](https://openflange.org/) specification.
`

func TestPermissionRefusalAndTrustedNotice(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"OPENFLANGE.md": fmt.Sprintf(sleeper, "0")})
	r := runIn(t, dir, "", nil, "run", ".")
	if r.code != 2 || !strings.Contains(r.stderr, "E_PERMISSION") || !strings.Contains(r.stderr, "--grant subprocess") || !strings.Contains(r.stderr, "--trusted") {
		t.Errorf("ungranted: %+v", r)
	}
	tr := runIn(t, dir, "", []string{"API_TOKEN=s3cr3t-value-7781", "OPENFLANGE_TEST_VISIBLE=1"}, "run", ".", "--trusted", "--verbose", "--report", "-")
	if tr.code != 0 {
		t.Fatalf("trusted run: %+v", tr)
	}
	mustContain(t, "notice", tr.stderr, "trusted mode", "NOT sandbox-enforced")
	if strings.Contains(tr.stderr+tr.stdout, "s3cr3t-value-7781") {
		t.Errorf("a secret value was printed:\n%s", tr.stderr)
	}
	p := runIn(t, dir, "", []string{"API_TOKEN=s3cr3t-value-7781"}, "validate", ".", "--plan", "--json", "--trusted")
	if strings.Contains(p.stdout, "s3cr3t-value-7781") {
		t.Errorf("a secret value is in the plan:\n%s", p.stdout)
	}
}

func TestInterruptCancelsCleanly(t *testing.T) {
	if _, err := exec.LookPath("sleep"); err != nil {
		t.Skip("no sleep binary")
	}
	dir := t.TempDir()
	tmp := filepath.Join(dir, "tmp")
	os.Mkdir(tmp, 0o755)
	const marker = "97.531"
	writeFiles(t, dir, map[string]string{"OPENFLANGE.md": fmt.Sprintf(sleeper, marker)})
	cmd := exec.Command(bin, "run", ".", "--grant", "subprocess", "--grant", "environment=OPENFLANGE_TEST_VISIBLE", "--grant", "secrets=API_TOKEN")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "TMPDIR="+tmp, "API_TOKEN=x", "OPENFLANGE_TEST_VISIBLE=1")
	stdin, _ := cmd.StdinPipe()
	defer stdin.Close()
	var se bytes.Buffer
	cmd.Stderr = &se
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	childRunning := func() bool {
		out, _ := exec.Command("pgrep", "-f", "sleep "+marker).Output()
		return len(bytes.TrimSpace(out)) > 0
	}
	deadline := time.Now().Add(10 * time.Second)
	for !childRunning() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !childRunning() {
		cmd.Process.Kill()
		t.Fatalf("the child process never started: %s", se.String())
	}
	cmd.Process.Signal(syscall.SIGINT)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 1 {
			t.Errorf("want exit status 1 after Ctrl-C, got %v", err)
		}
	case <-time.After(15 * time.Second):
		cmd.Process.Kill()
		t.Fatal("the runner did not exit after SIGINT")
	}
	if !strings.Contains(se.String(), "cancelled") {
		t.Errorf("stderr should say cancelled: %q", se.String())
	}
	time.Sleep(100 * time.Millisecond)
	if childRunning() {
		exec.Command("pkill", "-f", "sleep "+marker).Run()
		t.Error("the child process survived the cancellation")
	}
	if left, _ := os.ReadDir(tmp); len(left) != 0 {
		t.Errorf("temporary files were left behind: %v", left)
	}
}

// `openflange run … | head -1`: a consumer that goes away ends the run
// quietly instead of hanging or printing an error.
func TestClosedStdoutEndsRun(t *testing.T) {
	cmd := exec.Command(bin, "run", "std:map", "--param", "expr=item")
	cmd.Dir = repoRoot(t)
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	var se bytes.Buffer
	cmd.Stderr = &se
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		w := bufio.NewWriter(stdin)
		for i := 0; i < 2_000_000; i++ {
			if _, err := fmt.Fprintf(w, "{\"n\":%d}\n", i); err != nil {
				return
			}
		}
		w.Flush()
		stdin.Close()
	}()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "{\"n\":0}\n" {
		t.Fatalf("first line %q: %v", line, err)
	}
	stdout.Close()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("want a clean exit, got %v: %s", err, se.String())
		}
	case <-time.After(20 * time.Second):
		cmd.Process.Kill()
		t.Fatal("the runner kept running after its output was closed")
	}
	if strings.Contains(se.String(), "E_") {
		t.Errorf("no error expected: %s", se.String())
	}
}

// --batch tightens batch settings from the command line: for the target pipe
// (`N`, `.=N`), for a node of a pipeline (`node=N`); it shows in the plan and
// in the run report's batch statistics; loosening is E_PARAM (exit 2).
func TestBatchFlag(t *testing.T) {
	const pipe = "./examples/batch-starlark"
	in := strings.Repeat("\"alice@example.com\"\n", 10)
	rep := filepath.Join(t.TempDir(), "report.json")
	r := cli(t, in, "run", pipe, "--batch", "3", "--report", rep, "--verbose")
	if r.code != 0 || strings.Count(r.stdout, "\n") != 10 {
		t.Fatalf("code=%d stdout=%q stderr=%q", r.code, r.stdout, r.stderr)
	}
	// with maxWaitMs 0 the last item goes as soon as it is there: counted as
	// an eof flush if end of input was already seen, else as a wait flush
	if !strings.Contains(r.stderr, "batch: 4 batches, avg 2.5 items (max 3); 3 full, 0 wait, 1 eof") &&
		!strings.Contains(r.stderr, "batch: 4 batches, avg 2.5 items (max 3); 3 full, 1 wait, 0 eof") {
		t.Errorf("verbose summary: %s", r.stderr)
	}
	var report struct {
		Nodes map[string]struct {
			Batch struct{ Batches, MaxBatchItems, MaxFlushes, EOFFlushes, WaitFlushes int }
		}
	}
	data, _ := os.ReadFile(rep)
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	if b := report.Nodes["mask-email-batch"].Batch; b.Batches != 4 || b.MaxBatchItems != 3 || b.MaxFlushes != 3 || b.EOFFlushes+b.WaitFlushes != 1 {
		t.Errorf("report: %s", data)
	}
	// the plan shows the effective settings
	v := cli(t, "", "validate", pipe, "--plan", "--batch", ".=7,0")
	if v.code != 0 {
		t.Fatalf("validate: %d %s", v.code, v.stderr)
	}
	mustContain(t, "plan", v.stdout, "batch   up to 7 items, no waiting")
	vj := cli(t, "", "validate", pipe, "--plan", "--json", "--batch", "mask-email-batch=7")
	mustContain(t, "plan JSON", vj.stdout, `"maxItems": 7`)
	// loosening, unknown node, malformed value
	l := cli(t, in, "run", pipe, "--batch", "1000")
	if l.code != 2 || l.stdout != "" {
		t.Errorf("loosening: code=%d stdout=%q", l.code, l.stdout)
	}
	mustContain(t, "loosening", l.stderr, "E_PARAM", "batch.maxItems 1000 is larger than the 256", "a node may only tighten batch settings: mask-email-batch declares maxItems 256")
	u := cli(t, in, "run", pipe, "--batch", "nope=3")
	if u.code != 2 {
		t.Errorf("unknown node: code=%d", u.code)
	}
	mustContain(t, "unknown node", u.stderr, "E_PARAM", `no node "nope"`, "mask-email-batch")
	m := cli(t, in, "run", pipe, "--batch", "many")
	if m.code != 2 {
		t.Errorf("malformed: code=%d", m.code)
	}
	mustContain(t, "malformed", m.stderr, "--batch expects [<node>=]<maxItems>[,<maxWaitMs>]")
	// a pipeline target takes node settings; `.` is refused with a pointer
	p := cli(t, "\"Alice@Example.COM\"\n", "run", "./examples/email/normalize-and-mask-email", "--batch", "5")
	if p.code != 2 {
		t.Errorf("pipeline target: code=%d", p.code)
	}
	mustContain(t, "pipeline target", p.stderr, "E_PARAM", "does not declare batch mode", "--batch <node>=<maxItems>")
	// test --batch: batch-mode pipes run tighter, the others unchanged
	tr := cli(t, "", "test", pipe, "./examples/email/pipes/lowercase", "--batch", "2")
	if tr.code != 0 {
		t.Errorf("test --batch: code=%d\n%s%s", tr.code, tr.stdout, tr.stderr)
	}
	if bad := cli(t, "", "test", pipe, "--batch", "x=2"); bad.code != 2 {
		t.Errorf("test --batch x=2: code=%d", bad.code)
	}
}

// A script with several ports binds its first-declared input and output to
// the standard streams (pipe specification 8.3); it used to bind none and
// emit nothing.
func TestScriptWithSeveralPortsBindsTheFirst(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	const tail = "---\n# P\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n"
	write("OPENFLANGE.md", "---\nspec: openflange.org/pipe/v0.1\nid: split\nversion: 0.1.0\ninputs:\n  records: {}\n  lookup: {required: false}\n"+
		"outputs:\n  kept: {}\n  dropped: {required: false}\nimplementation: {type: script, language: python, path: p.py}\npermissions: {subprocess: true}\n"+tail)
	write("p.py", "import sys\nfor line in sys.stdin:\n    sys.stdout.write(line)\n")
	r := cli(t, "{\"a\":1}\n{\"a\":2}\n", "run", dir, "--trusted", "--quiet")
	if r.code != 0 || r.stdout != "{\"a\":1}\n{\"a\":2}\n" {
		t.Fatalf("code=%d stdout=%q stderr=%q", r.code, r.stdout, r.stderr)
	}
	// the binding is never implicit to the reader: inspect states it
	in := cli(t, "", "inspect", dir)
	mustContain(t, "inspect", in.stdout, "stdin ← records", "stdout → kept", "over loopback endpoints: lookup, dropped")
	// a connected second input the script never fetches is discarded
	// (cli/v0.1 6.3) — with a warning, not silently
	write("lookup.ndjson", "{\"b\":1}\n{\"b\":2}\n")
	r = cli(t, "{\"a\":1}\n", "run", dir, "--trusted", "--input", "records=-", "--input", "lookup="+filepath.Join(dir, "lookup.ndjson"))
	if r.code != 0 || r.stdout != "{\"a\":1}\n" {
		t.Fatalf("code=%d stdout=%q stderr=%q", r.code, r.stdout, r.stderr)
	}
	mustContain(t, "unread input", r.stderr, "warning", `input "lookup" of split is connected but the program never read it`, "discarded")
	// `stdin:` on a script is refused, and the message says what to do
	write("OPENFLANGE.md", "---\nspec: openflange.org/pipe/v0.1\nid: split\nversion: 0.1.0\ninputs:\n  records: {}\noutputs:\n  kept: {}\n"+
		"implementation: {type: script, language: python, path: p.py, stdin: records}\npermissions: {subprocess: true}\n"+tail)
	v := cli(t, "", "validate", dir)
	if v.code != 2 {
		t.Fatalf("code=%d stderr=%q", v.code, v.stderr)
	}
	mustContain(t, "stdin on a script", v.stderr, "E_MANIFEST", "first-declared input")
}

// CSV text cannot enter a standalone pipeline file; the hint names the fix.
func TestStandalonePipelineTextInputHint(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "pipeline.yaml")
	if err := os.WriteFile(file, []byte("spec: openflange.org/pipeline/v0.1\nnodes:\n  decode:\n    pipe: std:csv-decode\n    inputs: {in: inputs.csv}\noutputs:\n  records: decode.outputs.out\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	v := cli(t, "", "validate", file)
	if v.code != 2 {
		t.Fatalf("code=%d stderr=%q", v.code, v.stderr)
	}
	mustContain(t, "hint", v.stderr, "E_SCHEMA", "standalone pipeline file are always `records`", "kind: text")
	if strings.Contains(v.stderr, "std:json-format") {
		t.Errorf("the hint still suggests a conversion that cannot help: %s", v.stderr)
	}
}

func TestOutputCreatesParentDirectories(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "a", "b", "out.ndjson")
	rep := filepath.Join(dir, "reports", "r.json")
	r := cli(t, "\"A@Example.com\"\n", "run", "std:limit", "--param", "count=1", "--output", "out="+out, "--report", rep)
	if r.code != 0 {
		t.Fatalf("code=%d stderr=%q", r.code, r.stderr)
	}
	if data, err := os.ReadFile(out); err != nil || len(data) == 0 {
		t.Errorf("output: %q, %v", data, err)
	}
	if _, err := os.Stat(rep); err != nil {
		t.Error(err)
	}
}

// std:partition run on its own: with partitions=N every output p0…p{N-1}
// is bound with --output and receives exactly the items whose integer key
// is i mod N; p{N}… stay disconnected. The first compile used to enable
// every output and refused p{N} with E_PARAM.
func TestPartitionStandaloneEveryPort(t *testing.T) {
	dir := t.TempDir()
	var in strings.Builder
	for i := 0; i < 24; i++ {
		fmt.Fprintf(&in, "{\"id\":%d}\n", i)
	}
	for n := 1; n <= 8; n++ {
		args := []string{"run", "std:partition", "--param", `key=item["id"]`, "--param", fmt.Sprintf("partitions=%d", n), "--quiet"}
		for i := 0; i < n; i++ {
			args = append(args, "--output", fmt.Sprintf("p%d=%s", i, filepath.Join(dir, fmt.Sprintf("n%d-p%d.ndjson", n, i))))
		}
		r := cli(t, in.String(), args...)
		if r.code != 0 {
			t.Fatalf("partitions=%d: code=%d stderr=%q", n, r.code, r.stderr)
		}
		for i := 0; i < n; i++ {
			got, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("n%d-p%d.ndjson", n, i)))
			if err != nil {
				t.Fatal(err)
			}
			var want strings.Builder
			for id := i; id < 24; id += n {
				fmt.Fprintf(&want, "{\"id\":%d}\n", id)
			}
			if string(got) != want.String() {
				t.Errorf("partitions=%d p%d: got %q, want %q", n, i, got, want.String())
			}
		}
	}
	// an output that partitions=N never routes to is still refused when bound
	r := cli(t, "{\"id\":1}\n", "run", "std:partition", "--param", `key=item["id"]`, "--param", "partitions=2",
		"--output", "p0="+filepath.Join(dir, "a"), "--output", "p1="+filepath.Join(dir, "b"), "--output", "p2="+filepath.Join(dir, "c"))
	if r.code != 2 || !strings.Contains(r.stderr, "E_PARAM") || !strings.Contains(r.stderr, `"p2"`) {
		t.Errorf("p2 with partitions=2: code=%d stderr=%q", r.code, r.stderr)
	}
}

// validate compiles a target as run would with the same bindings (cli 9.1):
// std:partition with partitions=3 validates with no --output (a note names
// what run needs), with p0…p2 bound, and refuses p3 or a missing p1 with a
// command-line hint.
func TestValidateWithBindings(t *testing.T) {
	base := []string{"validate", "std:partition", "--param", `key=item["id"]`, "--param", "partitions=3"}
	r := cli(t, "", base...)
	if r.code != 0 {
		t.Fatalf("no bindings: %+v", r)
	}
	mustContain(t, "note", r.stderr, "run will need --output p0=<path|-> --output p1=<path|-> --output p2=<path|->")
	if r := cli(t, "", append(base, "--output", "p0=-", "--output", "p1=a", "--output", "p2=b")...); r.code != 0 {
		t.Errorf("p0..p2 bound: %+v", r)
	}
	r = cli(t, "", append(base, "--output", "p0=-")...)
	if r.code != 2 {
		t.Fatalf("p1 missing: %+v", r)
	}
	mustContain(t, "p1 missing", r.stderr, "E_UNCONNECTED", `"p1"`, "--output p1=-", "--output p1=/dev/null")
	if strings.Contains(r.stderr, "discard: true") {
		t.Errorf("the hint is pipeline YAML, not a command-line fix: %s", r.stderr)
	}
	r = cli(t, "", append(base, "--output", "p0=-", "--output", "p1=a", "--output", "p2=b", "--output", "p3=c")...)
	if r.code != 2 {
		t.Fatalf("p3 bound: %+v", r)
	}
	mustContain(t, "p3 bound", r.stderr, "E_PARAM", "remove `--output p3=…`")
	if r := cli(t, "", append(base, "--output", "nope=x")...); r.code != 2 || !strings.Contains(r.stderr, "no output \"nope\"") {
		t.Errorf("unknown output: %+v", r)
	}
	// run gives the same command-line hint
	run := cli(t, "{\"id\":1}\n", "run", "std:partition", "--param", `key=item["id"]`, "--param", "partitions=2", "--output", "p0=-")
	if run.code != 2 {
		t.Fatalf("run p1 missing: %+v", run)
	}
	mustContain(t, "run hint", run.stderr, "--output p1=-", "--output p1=/dev/null")
}
