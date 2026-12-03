package exec_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/exec"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

func TestMain(m *testing.M) {
	if mode := os.Getenv("HELPER_MODE"); strings.HasPrefix(mode, "batch-") {
		os.Exit(batchHelper(mode)) // ... and as a batch-mode executable (batch_test.go)
	} else if mode != "" {
		os.Exit(helperMain(mode)) // this test binary doubles as the multi-port executable
	}
	goleak.VerifyTestMain(m)
}

const tail = "---\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n"

// pipeDir writes a pipe; files ending in .sh or .py are made executable.
func pipeDir(t *testing.T, front string, files map[string]string) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	files["OPENFLANGE.md"] = "---\nspec: openflange.org/pipe/v0.1\nversion: 0.1.0\n" + strings.TrimLeft(front, "\n") + tail
	for name, content := range files {
		mode := os.FileMode(0o644)
		if strings.HasSuffix(name, ".sh") || strings.HasSuffix(name, ".py") {
			mode = 0o755
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), mode); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func front(id, command, extra string) string {
	return fmt.Sprintf("id: %s\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation: {type: executable, command: %s}\npermissions: {subprocess: true}\n%s", id, command, extra)
}

func compile(t *testing.T, a *exec.Adapter, dir string, o pipeline.Options) (*pipeline.Plan, error) {
	t.Helper()
	reg := adapter.NewRegistry()
	reg.Register(a)
	o.Registry = reg
	return pipeline.Compile(context.Background(), dir, o)
}

type result struct {
	out []string
	rep *runner.Report
	err error
}

func run(t *testing.T, a *exec.Adapter, dir string, o pipeline.Options, in stream.Reader) result {
	t.Helper()
	plan, err := compile(t, a, dir, o)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	out := &stream.Collector{}
	rep, err := runner.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": in}, Outputs: map[string]stream.Writer{"out": out}})
	return result{out.Strings(), rep, err}
}

var trusted = pipeline.Options{Trusted: true}

func needPython(t *testing.T) {
	t.Helper()
	if _, err := osexec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
}

func TestHappyPath(t *testing.T) {
	dir := pipeDir(t, front("upper", `["./run.sh"]`, ""), map[string]string{"run.sh": "#!/bin/sh\nexec tr a-z A-Z\n"})
	res := run(t, exec.New(), dir, trusted, stream.FromItems(stream.String("alice"), stream.String("bob")))
	if res.err != nil {
		t.Fatal(res.err)
	}
	if got := strings.Join(res.out, ","); got != `"ALICE","BOB"` {
		t.Errorf("out = %s", got)
	}
	n := res.rep.Nodes["upper"]
	if res.rep.State != runner.Completed || n.Ports.Inputs["in"].Records != 2 || n.Ports.Outputs["out"].Records != 2 {
		t.Errorf("report = %+v", n)
	}
	// a larger stream crosses pipe buffers in order
	var many []stream.Item
	for i := 0; i < 50_000; i++ {
		many = append(many, stream.MustMarshal(i))
	}
	dir = pipeDir(t, front("cat", `["./run.sh"]`, ""), map[string]string{"run.sh": "#!/bin/sh\nexec cat\n"})
	res = run(t, exec.New(), dir, trusted, stream.FromItems(many...))
	if res.err != nil || len(res.out) != 50_000 || res.out[0] != "0" || res.out[49_999] != "49999" {
		t.Errorf("50k items: %d, %v", len(res.out), res.err)
	}
}

func TestArgumentsAreNotShellInterpreted(t *testing.T) {
	dir := pipeDir(t, front("args", `["./args.sh", "a b; echo injected", "$HOME", "x|y && z"]`, ""),
		map[string]string{"args.sh": "#!/bin/sh\ncat >/dev/null\nfor a in \"$@\"; do printf '\"%s\"\\n' \"$a\"; done\n"})
	res := run(t, exec.New(), dir, trusted, stream.Empty())
	if res.err != nil {
		t.Fatal(res.err)
	}
	if got := strings.Join(res.out, "\n"); got != "\"a b; echo injected\"\n\"$HOME\"\n\"x|y && z\"" {
		t.Errorf("arguments were altered: %s", got)
	}
}

func TestNonZeroExit(t *testing.T) {
	dir := pipeDir(t, front("failing", `["./run.sh"]`, ""), map[string]string{"run.sh": "#!/bin/sh\necho '\"partial\"'\ncat >/dev/null\necho 'something went wrong: code 42' >&2\nexit 3\n"})
	var diags []adapter.Diagnostic
	plan, err := compile(t, exec.New(), dir, trusted)
	if err != nil {
		t.Fatal(err)
	}
	out := &stream.Collector{}
	rep, err := runner.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"in": stream.FromItems(stream.String("x"))},
		Outputs: map[string]stream.Writer{"out": out}, Diagnostics: func(d adapter.Diagnostic) { diags = append(diags, d) }})
	e := errs.As(err, errs.Manifest)
	if e.Code != errs.Runtime || e.Node != "failing" || !strings.Contains(e.Message, "3") {
		t.Fatalf("want E_RUNTIME naming the exit status and node, got %+v", e)
	}
	if s, _ := e.Details["stderr"].(string); !strings.Contains(s, "something went wrong: code 42") {
		t.Errorf("stderr tail missing from details: %v", e.Details)
	}
	if rep.State != runner.Failed || rep.Nodes["failing"].State != runner.Failed || !rep.PartialOutput {
		t.Errorf("report: state=%s partial=%v", rep.State, rep.PartialOutput)
	}
	if len(out.Items()) != 1 {
		t.Errorf("output before the failure = %v", out.Strings())
	}
	seen := false
	for _, d := range diags {
		if d.Node == "failing" && strings.Contains(d.Message, "something went wrong") {
			seen = true
		}
	}
	if !seen {
		t.Errorf("stderr was not forwarded as a diagnostic: %+v", diags)
	}
}

func TestInvalidOutputIsFormatError(t *testing.T) {
	dir := pipeDir(t, front("garbage", `["./run.sh"]`, ""), map[string]string{"run.sh": "#!/bin/sh\ncat >/dev/null\necho '{not json'\n"})
	res := run(t, exec.New(), dir, trusted, stream.Empty())
	if errs.CodeOf(res.err) != errs.Format {
		t.Errorf("want E_FORMAT, got %v", res.err)
	}
}

const probe = `#!/usr/bin/env python3
import json, os, stat, sys
sys.stdin.read()
cfg = os.environ.get("OPENFLANGE_CONFIG", "")
st = os.stat(cfg)
print(json.dumps({
    "env": dict(os.environ),
    "cwd": os.getcwd(),
    "config": cfg,
    "configMode": stat.S_IMODE(st.st_mode),
    "dirMode": stat.S_IMODE(os.stat(os.path.dirname(cfg)).st_mode),
    "configBody": json.load(open(cfg)),
    "argv": sys.argv[1:],
}))
`

func TestEnvironmentConfigAndWorkingDirectory(t *testing.T) {
	needPython(t)
	const secret = "s3cr3t-token-value"
	dir := pipeDir(t, `
id: probe
inputs:
  in: {}
outputs:
  out: {}
parameters:
  preserveFirst: {type: integer, default: 2}
  character: {type: string, default: "*"}
  HTTPTimeoutMs: {type: integer, default: 5}
  tags: {type: array, default: [a, b]}
implementation:
  type: executable
  command: ["./probe.py", "--flag"]
  env: {FIXED: "from-manifest"}
permissions:
  subprocess: true
  environment: [MY_VAR]
  secrets: [API_TOKEN]
`, map[string]string{"probe.py": probe})
	a := &exec.Adapter{Environ: func() []string {
		return []string{"PATH=" + os.Getenv("PATH"), "HOME=/home/tester", "LANG=C.UTF-8", "TMPDIR=" + os.TempDir(),
			"MY_VAR=granted-value", "NOT_GRANTED=nope", "AWS_SECRET_ACCESS_KEY=ambient-credential", "DATABASE_URL=postgres://x",
			"TEAM_TOKEN=" + secret, "OPENFLANGE_SERVE_TOKEN=serve-token"}
	}}
	o := pipeline.Options{
		Grants:  manifest.Permissions{Subprocess: true, Environment: []string{"MY_VAR"}, Secrets: []string{"API_TOKEN"}},
		Secrets: func(k string) (string, bool) { return map[string]string{"API_TOKEN": secret}[k], k == "API_TOKEN" },
		Params:  map[string]any{"preserveFirst": int64(3)},
	}
	res := run(t, a, dir, o, stream.FromItems(stream.String("x")))
	if res.err != nil {
		t.Fatal(res.err)
	}
	if len(res.out) != 1 {
		t.Fatalf("out = %v", res.out)
	}
	var got struct {
		Env        map[string]string
		Cwd        string
		Config     string
		ConfigMode int
		DirMode    int
		ConfigBody exec.Config
		Argv       []string
	}
	if err := json.Unmarshal([]byte(res.out[0]), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"HOME": "/home/tester", "LANG": "C.UTF-8", "MY_VAR": "granted-value", "FIXED": "from-manifest", "API_TOKEN": secret,
		"OPENFLANGE_PARAM_PRESERVE_FIRST": "3", "OPENFLANGE_PARAM_CHARACTER": "*", "OPENFLANGE_PARAM_HTTP_TIMEOUT_MS": "5",
		"OPENFLANGE_PARAM_TAGS": `["a","b"]`,
	}
	for k, v := range want {
		if got.Env[k] != v {
			t.Errorf("env %s = %q, want %q", k, got.Env[k], v)
		}
	}
	allowed := map[string]bool{"PATH": true, "TMPDIR": true, "OPENFLANGE_CONFIG": true}
	for k := range got.Env {
		// LC_CTYPE and __CF_USER_TEXT_ENCODING are added by some Python builds themselves
		if !allowed[k] && want[k] == "" && k != "LC_CTYPE" && k != "__CF_USER_TEXT_ENCODING" {
			t.Errorf("unexpected variable %s leaked into the subprocess environment", k)
		}
	}
	for _, leak := range []string{"NOT_GRANTED", "AWS_SECRET_ACCESS_KEY", "DATABASE_URL", "TEAM_TOKEN", "OPENFLANGE_SERVE_TOKEN"} {
		if _, ok := got.Env[leak]; ok {
			t.Errorf("%s must not be passed to the subprocess", leak)
		}
	}
	if got.Cwd != dir {
		t.Errorf("working directory = %s, want the manifest directory %s", got.Cwd, dir)
	}
	if got.ConfigMode != 0o600 || got.DirMode != 0o700 {
		t.Errorf("config mode = %o, directory mode = %o; want 600 and 700", got.ConfigMode, got.DirMode)
	}
	if _, err := os.Stat(got.Config); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("config file %s was not removed after the run (%v)", got.Config, err)
	}
	if _, err := os.Stat(filepath.Dir(got.Config)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("config directory was not removed after the run (%v)", err)
	}
	c := got.ConfigBody
	if c.Pipe.ID != "probe" || c.Pipe.Version != "0.1.0" || c.Spec == "" {
		t.Errorf("config = %+v", c)
	}
	if fmt.Sprint(c.Parameters["preserveFirst"]) != "3" || c.Parameters["character"] != "*" {
		t.Errorf("config parameters = %v", c.Parameters)
	}
	if !c.Inputs["in"].Enabled || c.Inputs["in"].Transport != "stdin" || !c.Outputs["out"].Enabled || c.Outputs["out"].Transport != "stdout" {
		t.Errorf("config ports = %+v %+v", c.Inputs, c.Outputs)
	}
	raw, _ := json.Marshal(c)
	if strings.Contains(string(raw), secret) || strings.Contains(strings.Join(got.Argv, " "), secret) {
		t.Error("the secret must not appear in the config file or the argument vector")
	}
	if strings.Join(got.Argv, " ") != "--flag" {
		t.Errorf("argv = %v", got.Argv)
	}
	// nothing about the run mentions the secret
	rb, _ := json.Marshal(res.rep)
	if strings.Contains(string(rb), secret) {
		t.Error("secret leaked into the run report")
	}
}

func TestScriptLanguageInterpreter(t *testing.T) {
	needPython(t)
	dir := pipeDir(t, "id: pyscript\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation: {type: script, language: python, path: double.py}\npermissions: {subprocess: true}\n",
		map[string]string{"double.py": "import sys, json\nfor line in sys.stdin:\n    print(json.dumps(json.loads(line) * 2))\n"})
	res := run(t, exec.New(), dir, trusted, stream.FromItems(stream.MustMarshal(2), stream.MustMarshal(21)))
	if res.err != nil || strings.Join(res.out, ",") != "4,42" {
		t.Errorf("out = %v, %v", res.out, res.err)
	}
	plan, err := compile(t, exec.New(), dir, trusted)
	if err != nil {
		t.Fatal(err)
	}
	if n := plan.Nodes[0]; n.Location != adapter.Subprocess || n.Adapter != "exec" {
		t.Errorf("node = %+v", n)
	}
}

func TestCheckFailures(t *testing.T) {
	notFound := func(string) (string, error) { return "", osexec.ErrNotFound }
	cases := []struct {
		name  string
		a     *exec.Adapter
		front string
		files map[string]string
		o     pipeline.Options
		code  errs.Code
		msg   string
	}{
		{"missing interpreter", &exec.Adapter{LookPath: notFound},
			"id: r\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation: {type: script, language: r, path: s.R}\npermissions: {subprocess: true}\n",
			map[string]string{"s.R": "cat('x')\n"}, trusted, errs.Unsupported, "Rscript"},
		{"missing program on PATH", &exec.Adapter{LookPath: notFound}, front("p", `["no-such-program-xyz"]`, ""), map[string]string{}, trusted, errs.Unsupported, "no-such-program-xyz"},
		{"missing relative command", exec.New(), front("p", `["./nope.sh"]`, ""), map[string]string{}, trusted, errs.Manifest, "nope.sh"},
		{"command not executable", exec.New(), front("p", `["./data.txt"]`, ""), map[string]string{"data.txt": "x"}, trusted, errs.Unsupported, "not executable"},
		{"subprocess not granted", exec.New(), front("p", `["./run.sh"]`, ""), map[string]string{"run.sh": "#!/bin/sh\ncat\n"}, pipeline.Options{}, errs.Permission, "subprocess"},
		{"multi-port without transport", &exec.Adapter{},
			"id: multi\ninputs:\n  in: {}\n  lookup: {}\noutputs:\n  out: {}\n  rejected: {}\nimplementation: {type: executable, command: [\"./run.sh\"], stdin: in, stdout: out}\npermissions: {subprocess: true}\n",
			map[string]string{"run.sh": "#!/bin/sh\ncat\n"}, trusted, errs.Unsupported, "lookup, rejected"},
		{"command escaping the package", exec.New(), front("p", `["../outside.sh"]`, ""), map[string]string{}, trusted, errs.Path, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := compile(t, c.a, pipeDir(t, c.front, c.files), c.o)
			l := errs.Flatten(err, errs.Manifest)
			if !l.Has(c.code) {
				t.Fatalf("want %s, got %v", c.code, err)
			}
			if c.msg != "" && !strings.Contains(err.Error(), c.msg) {
				t.Errorf("message does not mention %q: %v", c.msg, err)
			}
		})
	}
	// optional extra ports left unconnected are fine without a transport
	dir := pipeDir(t, "id: opt\ninputs:\n  in: {}\noutputs:\n  out: {}\n  stats: {required: false}\nimplementation: {type: executable, command: [\"./run.sh\"], stdin: in, stdout: out}\npermissions: {subprocess: true}\n",
		map[string]string{"run.sh": "#!/bin/sh\nexec cat\n"})
	o := trusted
	o.DisabledOutputs = []string{"stats"}
	res := run(t, exec.New(), dir, o, stream.FromItems(stream.String("x")))
	if res.err != nil || len(res.out) != 1 {
		t.Errorf("optional port disabled: %v %v", res.out, res.err)
	}
}

func alive(pid int) bool {
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func readPID(t *testing.T, path string) int {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(path); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil && pid > 0 {
				return pid
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s was never written", path)
	return 0
}

func waitGone(pid int) bool {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if !alive(pid) {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// cancelRun starts the pipe with an input that never ends, waits for the
// process to write its pid files, cancels, and reports how the run ended.
func cancelRun(t *testing.T, script string, grace time.Duration) (parent, child int, elapsed time.Duration, rep *runner.Report, err error) {
	t.Helper()
	dir := pipeDir(t, front("stubborn", `["./run.sh"]`, ""), map[string]string{"run.sh": script})
	plan, cerr := compile(t, &exec.Adapter{Grace: grace}, dir, trusted)
	if cerr != nil {
		t.Fatal(cerr)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	in := stream.NewPipe(1)
	defer in.Close()
	type done struct {
		rep *runner.Report
		err error
	}
	ch := make(chan done, 1)
	go func() {
		r, e := runner.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": in}, DiscardUnbound: true})
		ch <- done{r, e}
	}()
	parent = readPID(t, filepath.Join(dir, "parent.pid"))
	child = readPID(t, filepath.Join(dir, "child.pid"))
	start := time.Now()
	cancel()
	select {
	case d := <-ch:
		return parent, child, time.Since(start), d.rep, d.err
	case <-time.After(60 * time.Second):
		t.Fatal("the run did not end after cancellation")
	}
	return
}

func TestCancellationSIGTERM(t *testing.T) {
	// a well-behaved process exits on SIGTERM, long before the grace period ends
	script := "#!/bin/sh\nsleep 300 &\necho $! > child.pid\necho $$ > parent.pid\nwait\n"
	parent, child, elapsed, rep, err := cancelRun(t, script, 30*time.Second)
	if rep.State != runner.Cancelled || errs.CodeOf(err) != errs.Cancelled {
		t.Errorf("state = %s, err = %v", rep.State, err)
	}
	if elapsed > 15*time.Second {
		t.Errorf("SIGTERM was not delivered promptly: the run took %s", elapsed)
	}
	if !waitGone(parent) || !waitGone(child) {
		t.Errorf("processes survived cancellation: parent alive=%v child alive=%v", alive(parent), alive(child))
	}
}

func TestCancellationSIGKILLAfterGrace(t *testing.T) {
	// the process and its child ignore SIGTERM; the whole group is killed after Grace
	script := "#!/bin/sh\ntrap '' TERM\nsleep 300 &\necho $! > child.pid\necho $$ > parent.pid\nwhile :; do sleep 1; done\n"
	const grace = 300 * time.Millisecond
	parent, child, elapsed, rep, err := cancelRun(t, script, grace)
	if rep.State != runner.Cancelled || errs.CodeOf(err) != errs.Cancelled {
		t.Errorf("state = %s, err = %v", rep.State, err)
	}
	if elapsed < grace {
		t.Errorf("the process was killed after %s, before the %s grace period", elapsed, grace)
	}
	if elapsed > 20*time.Second {
		t.Errorf("SIGKILL was not delivered: the run took %s", elapsed)
	}
	if !waitGone(parent) || !waitGone(child) {
		t.Errorf("processes survived SIGKILL of the group: parent alive=%v child alive=%v", alive(parent), alive(child))
	}
}

func TestProcessExitingWithoutReadingStdin(t *testing.T) {
	dir := pipeDir(t, front("early", `["./run.sh"]`, ""), map[string]string{"run.sh": "#!/bin/sh\necho '\"done\"'\nexit 0\n"})
	var many []stream.Item
	big := strings.Repeat("x", 1024)
	for i := 0; i < 20_000; i++ { // ~20 MiB: far beyond any OS pipe buffer
		many = append(many, stream.String(big))
	}
	done := make(chan result, 1)
	go func() { done <- run(t, exec.New(), dir, trusted, stream.FromItems(many...)) }()
	select {
	case res := <-done:
		if res.err != nil || res.rep.State != runner.Completed {
			t.Errorf("state = %s, err = %v", res.rep.State, res.err)
		}
		if strings.Join(res.out, ",") != `"done"` {
			t.Errorf("out = %v", res.out)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("deadlock: the run did not finish although the process exited")
	}
}

func TestEnvName(t *testing.T) {
	for in, want := range map[string]string{
		"preserveFirst": "PRESERVE_FIRST", "character": "CHARACTER", "x": "X", "timeoutMs": "TIMEOUT_MS",
		"HTTPTimeout": "HTTP_TIMEOUT", "snake_case": "SNAKE_CASE", "a1B": "A1_B", "URL": "URL",
	} {
		if got := exec.EnvName(in); got != want {
			t.Errorf("EnvName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCapabilities(t *testing.T) {
	a := &exec.Adapter{LookPath: func(f string) (string, error) {
		if f == "python3" {
			return "/usr/bin/python3", nil
		}
		return "", osexec.ErrNotFound
	}}
	caps := a.Capabilities()
	byLang := map[string]adapter.Capability{}
	for _, c := range caps {
		if c.Location != adapter.Subprocess {
			t.Errorf("capability %+v", c)
		}
		byLang[c.Language] = c
	}
	if !byLang[""].Available || !strings.Contains(byLang[""].Detail, "not available") {
		t.Errorf("executable capability = %+v", byLang[""])
	}
	if !byLang["python"].Available || byLang["r"].Available || byLang["node"].Available {
		t.Errorf("interpreter availability = %+v", byLang)
	}
	if !a.Supports(&manifest.Implementation{Type: manifest.ImplExecutable}) ||
		!a.Supports(&manifest.Implementation{Type: manifest.ImplScript, Language: "r"}) ||
		a.Supports(&manifest.Implementation{Type: manifest.ImplScript, Language: "starlark"}) ||
		a.Supports(&manifest.Implementation{Type: manifest.ImplExpression, Language: "starlark"}) {
		t.Error("Supports")
	}
}
