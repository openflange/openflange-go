package pipetest_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.uber.org/goleak"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/pipetest"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func md(front string) string {
	return "---\nspec: openflange.org/pipe/v0.1\nversion: 0.1.0\n" + strings.TrimLeft(front, "\n") + "---\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n"
}

var base = map[string]string{
	// identity with an optional `odd` output and a bounded parameter
	"router/OPENFLANGE.md": md(`
id: router
inputs:
  item: {}
outputs:
  out: {}
  odd: {required: false}
parameters:
  add: {type: integer, default: 0, minimum: 0, maximum: 5}
implementation: {type: script, language: starlark, path: route.star}
`),
	"router/route.star": `
def process(item, params):
    if type(item) == "int" and item % 2:
        emit("odd", item)
    elif type(item) == "int":
        emit("out", item + params["add"])
    else:
        emit("out", item)
`,
	"shout/OPENFLANGE.md": md("id: shout\ninputs:\n  text: {kind: text}\noutputs:\n  text: {kind: text}\nimplementation: {type: expression, language: starlark, expression: text.upper()}\n"),
	"join/OPENFLANGE.md":  md("id: join\ninputs:\n  in: {}\n  extra: {required: false}\noutputs:\n  out: {}\nimplementation: {type: pipeline, path: pipeline.yaml}\n"),
	"join/pipeline.yaml":  "spec: openflange.org/pipeline/v0.1\nnodes:\n  all:\n    pipe: std:merge\n    inputs:\n      in: {from: [inputs.in, inputs.extra]}\noutputs:\n  out: {from: all.outputs.out}\n",
	"shell/OPENFLANGE.md": md("id: shell\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation: {type: executable, command: [\"./run.sh\"]}\npermissions: {subprocess: true}\n"),
	"shell/run.sh":        "#!/bin/sh\nexec cat\n",
	// a pass-through that never touches item bytes (Starlark would re-encode floats)
	"pass/OPENFLANGE.md": md("id: pass\ninputs:\n  item: {}\noutputs:\n  out: {}\nimplementation: {type: pipeline, path: pipeline.yaml}\n"),
	"pass/pipeline.yaml": "spec: openflange.org/pipeline/v0.1\nnodes:\n  all:\n    pipe: std:merge\n    inputs:\n      in: {from: [inputs.item]}\noutputs:\n  out: {from: all.outputs.out}\n",
}

func project(t *testing.T, files map[string]string) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, content string) {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for name, content := range base {
		write(name, content)
	}
	for name, content := range files {
		write(name, content)
	}
	return root
}

func options(root string) pipetest.Options {
	eng := openflange.New()
	eng.Resolver = &pipeline.BasicResolver{Registry: eng.Registry, Root: root}
	return pipetest.Options{Registry: eng.Registry, Resolver: eng.Resolver, EvalExpr: openflange.EvalExpr}
}

const head = "spec: openflange.org/test/v0.1\n"

// runTests writes one test file beside the given pipe and returns the
// results by test name.
func runTests(t *testing.T, pipe, tests string, extra map[string]string, mod func(*pipetest.Options)) map[string]pipetest.Result {
	t.Helper()
	files := map[string]string{pipe + "/tests/x.test.yaml": head + "tests:\n" + tests}
	for k, v := range extra {
		files[k] = v
	}
	root := project(t, files)
	o := options(root)
	if mod != nil {
		mod(&o)
	}
	sum, err := pipetest.Run(context.Background(), filepath.Join(root, pipe), o)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	out := map[string]pipetest.Result{}
	for _, r := range sum.Results {
		out[r.Name] = r
	}
	if sum.Passed+sum.Failed != len(sum.Results) || sum.Files != 1 {
		t.Errorf("summary = %+v", sum)
	}
	return out
}

func wantPass(t *testing.T, res map[string]pipetest.Result, names ...string) {
	t.Helper()
	for _, n := range names {
		r, ok := res[n]
		if !ok {
			t.Errorf("test %q did not run", n)
		} else if !r.Passed {
			t.Errorf("test %q should pass: %+v", n, r.Failures)
		}
	}
}

func wantFail(t *testing.T, res map[string]pipetest.Result, name, fragment string) {
	t.Helper()
	r, ok := res[name]
	if !ok {
		t.Errorf("test %q did not run", name)
		return
	}
	if r.Passed {
		t.Errorf("test %q should fail", name)
		return
	}
	var all []string
	for _, f := range r.Failures {
		all = append(all, f.Port+": "+f.Message+"\n"+f.Diff)
	}
	if !strings.Contains(strings.Join(all, "\n"), fragment) {
		t.Errorf("test %q: failures do not mention %q:\n%s", name, fragment, strings.Join(all, "\n"))
	}
}

func TestValuesAssertions(t *testing.T) {
	res := runTests(t, "router", `
  - name: ordered values
    description: free text is allowed
    inputs: {item: {values: [2, 1, 4, "x", {b: 1, a: [true, null]}]}}
    expect:
      status: completed
      outputs:
        out: {values: [2, 4, "x", {a: [true, null], b: 1}], count: 4}
        odd: {values: [1], ordered: true}
  - name: wrong order
    inputs: {item: {values: [2, 4]}}
    expect: {outputs: {out: {values: [4, 2]}}}
  - name: unordered
    inputs: {item: {values: [2, 4, 2]}}
    expect: {outputs: {out: {values: [4, 2, 2], ordered: false}}}
  - name: unordered multiplicity
    inputs: {item: {values: [2, 4, 2]}}
    expect: {outputs: {out: {values: [4, 4, 2], ordered: false}}}
  - name: wrong value
    inputs: {item: {values: [{a: 1, b: [1, 2]}]}}
    expect: {outputs: {out: {values: [{a: 1, b: [1, 3]}]}}}
  - name: missing item
    inputs: {item: {values: [2]}}
    expect: {outputs: {out: {values: [2, 4]}}}
  - name: wrong count
    inputs: {item: {values: [2, 4]}}
    expect: {outputs: {out: {count: 3}}}
  - name: count only
    inputs: {item: {values: [2, 4, 1]}}
    expect: {outputs: {out: {count: 2}, odd: {count: 1}}}
  - name: empty stream
    inputs: {item: {values: []}}
    expect: {outputs: {out: {values: [], count: 0}}}
  - name: default expectation is completed
    inputs: {item: {values: [2]}}
  - name: type matters
    inputs: {item: {values: ["1"]}}
    expect: {outputs: {out: {values: [1]}}}
  - name: parameters apply
    parameters: {add: 3}
    inputs: {item: {values: [2]}}
    expect: {outputs: {out: {values: [5]}}}
`, nil, nil)
	wantPass(t, res, "ordered values", "unordered", "count only", "empty stream", "default expectation is completed", "parameters apply")
	wantFail(t, res, "wrong order", "differ")
	wantFail(t, res, "unordered multiplicity", "")
	wantFail(t, res, "wrong value", "expected")
	wantFail(t, res, "missing item", "expected 2 items, got 1")
	wantFail(t, res, "wrong count", "3")
	wantFail(t, res, "type matters", "expected")
	if r := res["wrong value"]; len(r.Failures) == 0 || r.Failures[0].Port != "out" || !strings.Contains(r.Failures[0].Diff, "actual") {
		t.Errorf("a failed comparison needs a readable diff naming the port: %+v", r.Failures)
	}
	if r := res["ordered values"]; r.Status != "completed" || r.Line == 0 || !strings.HasSuffix(r.File, "x.test.yaml") {
		t.Errorf("result metadata = %+v", r)
	}
}

func TestNumbersAreComparedExactly(t *testing.T) {
	res := runTests(t, "pass", `
  - name: equal decimals in different spellings
    inputs: {item: {text: "1.0\n100\n0.5\n"}}
    expect: {outputs: {out: {values: [1, 1e2, 0.50]}}}
  - name: big integers equal
    inputs: {item: {file: big.ndjson}}
    expect: {outputs: {out: {file: big.ndjson, count: 3}}}
  - name: big integers differ in the last digit
    inputs: {item: {file: big.ndjson}}
    expect: {outputs: {out: {file: big-wrong.ndjson}}}
  - name: big integer from yaml
    inputs: {item: {values: [12345678901234567890124]}}
    expect: {outputs: {out: {values: [12345678901234567890124]}}}
  - name: big integer from yaml differs
    inputs: {item: {values: [12345678901234567890124]}}
    expect: {outputs: {out: {values: [12345678901234567890123]}}}
  - name: decimals beyond double precision differ
    inputs: {item: {values: [0.1000000000000000055511151231257827]}}
    expect: {outputs: {out: {values: [0.1]}}}
  - name: decimals beyond double precision equal
    inputs: {item: {values: [0.1000000000000000055511151231257827]}}
    expect: {outputs: {out: {values: [0.1000000000000000055511151231257827]}}}
  - name: tolerance
    inputs: {item: {values: [{a: [0.30000000000000004, 10]}]}}
    expect: {outputs: {out: {values: [{a: [0.3, 10.001]}], tolerance: 0.01}}}
  - name: tolerance exceeded
    inputs: {item: {values: [{a: 0.5}]}}
    expect: {outputs: {out: {values: [{a: 0.3}], tolerance: 0.01}}}
  - name: without tolerance
    inputs: {item: {values: [0.30000000000000004]}}
    expect: {outputs: {out: {values: [0.3]}}}
`, map[string]string{
		"pass/tests/big.ndjson":       "12345678901234567890124\n\"x\"\n0.1000000000000000055511151231257827\n",
		"pass/tests/big-wrong.ndjson": "12345678901234567890123\n\"x\"\n0.1000000000000000055511151231257827\n",
	}, nil)
	wantPass(t, res, "equal decimals in different spellings", "big integers equal", "big integer from yaml", "decimals beyond double precision equal", "tolerance")
	wantFail(t, res, "big integers differ in the last digit", "12345678901234567890123")
	wantFail(t, res, "big integer from yaml differs", "12345678901234567890123")
	wantFail(t, res, "decimals beyond double precision differ", "0.1")
	wantFail(t, res, "tolerance exceeded", "")
	wantFail(t, res, "without tolerance", "")
}

func TestSchemaStatusAndDisabled(t *testing.T) {
	res := runTests(t, "router", `
  - name: schema holds
    inputs: {item: {values: [2, 4, 1]}}
    expect:
      outputs:
        out: {schema: {type: integer, minimum: 2}, count: 2}
        odd: {schema: {type: integer}}
  - name: schema violated
    inputs: {item: {values: [2, "x"]}}
    expect: {outputs: {out: {schema: {type: integer}}}}
  - name: disabled output fails the run on an odd item
    inputs: {item: {values: [2, 1]}}
    expect:
      status: failed
      error: {code: E_RUNTIME, node: router, port: odd}
      outputs: {odd: {disabled: true}}
  - name: disabled output without odd items
    inputs: {item: {values: [2]}}
    expect: {outputs: {odd: {disabled: true}, out: {values: [2]}}}
  - name: expected failure but completed
    inputs: {item: {values: [2]}}
    expect: {status: failed}
  - name: expected completion but failed
    inputs: {item: {values: [1]}}
    expect: {outputs: {odd: {disabled: true}}}
  - name: wrong error code
    inputs: {item: {values: [1]}}
    expect: {status: failed, error: {code: E_FORMAT}, outputs: {odd: {disabled: true}}}
  - name: wrong error node
    inputs: {item: {values: [1]}}
    expect: {status: failed, error: {code: E_RUNTIME, node: other}, outputs: {odd: {disabled: true}}}
  - name: parameter out of bounds is a failed status
    parameters: {add: 9}
    inputs: {item: {values: [2]}}
    expect: {status: failed, error: {code: E_PARAM}}
  - name: unknown parameter is a failed status
    parameters: {ad: 1}
    inputs: {item: {values: [2]}}
    expect: {status: failed, error: {code: E_PARAM}}
  - name: validation error not expected
    parameters: {add: 9}
    inputs: {item: {values: [2]}}
  - name: disabled on a required output is a test error
    inputs: {item: {values: [2]}}
    expect: {outputs: {out: {disabled: true}}}
  - name: unknown output
    inputs: {item: {values: [2]}}
    expect: {outputs: {nope: {count: 0}}}
  - name: invalid schema
    inputs: {item: {values: [2]}}
    expect: {outputs: {out: {schema: {type: 12}}}}
  - name: unknown input
    inputs: {item: {values: [2]}, itm: {values: []}}
  - name: missing required input
    expect: {status: completed}
`, nil, nil)
	wantPass(t, res, "schema holds", "disabled output fails the run on an odd item", "disabled output without odd items",
		"parameter out of bounds is a failed status", "unknown parameter is a failed status")
	wantFail(t, res, "schema violated", "schema")
	wantFail(t, res, "expected failure but completed", "expected status failed, got completed")
	wantFail(t, res, "expected completion but failed", "expected status completed, got failed")
	wantFail(t, res, "wrong error code", "E_FORMAT")
	wantFail(t, res, "wrong error node", "")
	wantFail(t, res, "validation error not expected", "E_PARAM")
	wantFail(t, res, "disabled on a required output is a test error", "")
	wantFail(t, res, "unknown output", "nope")
	wantFail(t, res, "invalid schema", "schema")
	wantFail(t, res, "unknown input", "itm")
	wantFail(t, res, "missing required input", "")
	if r := res["parameter out of bounds is a failed status"]; r.Status != "failed" || r.Error != "E_PARAM" {
		t.Errorf("validation errors must be observed as status failed with the code: %+v", r)
	}
}

func TestTextPortsAndFiles(t *testing.T) {
	res := runTests(t, "shout", `
  - name: text input and exact text output
    inputs: {text: {text: "hello\nwörld\n"}}
    expect: {outputs: {text: {text: "HELLO\nWÖRLD\n"}}}
  - name: text differs by one byte
    inputs: {text: {text: "hello\n"}}
    expect: {outputs: {text: {text: "HELLO"}}}
  - name: file input and file output
    inputs: {text: {file: in.txt}}
    expect: {outputs: {text: {file: expected.txt}}}
  - name: values on a text port is a test error
    inputs: {text: {values: ["hello"]}}
  - name: missing file
    inputs: {text: {file: nope.txt}}
  - name: file outside the suite
    inputs: {text: {file: ../../../outside.txt}}
`, map[string]string{"shout/tests/in.txt": "abc\ndef", "shout/tests/expected.txt": "ABC\nDEF"}, nil)
	wantPass(t, res, "text input and exact text output", "file input and file output")
	wantFail(t, res, "text differs by one byte", "byte")
	wantFail(t, res, "values on a text port is a test error", "text")
	wantFail(t, res, "missing file", "nope.txt")
	wantFail(t, res, "file outside the suite", "")
}

func TestDisconnectedInput(t *testing.T) {
	res := runTests(t, "join", `
  - name: optional input not listed is disconnected
    inputs: {in: {values: [1, 2]}}
    expect: {outputs: {out: {values: [1, 2]}}}
  - name: explicitly disconnected
    inputs: {in: {values: [1, 2]}, extra: {disconnected: true}}
    expect: {outputs: {out: {values: [1, 2]}}}
  - name: connected and empty
    inputs: {in: {values: [1, 2]}, extra: {values: []}}
    expect: {outputs: {out: {values: [1, 2]}}}
  - name: connected
    inputs: {in: {values: [1, 2]}, extra: {values: [3]}}
    expect: {outputs: {out: {values: [3, 1, 2], ordered: false}}}
  - name: disconnected required input is a test error
    inputs: {in: {disconnected: true}}
`, nil, nil)
	wantPass(t, res, "optional input not listed is disconnected", "explicitly disconnected", "connected and empty", "connected")
	wantFail(t, res, "disconnected required input is a test error", "")
}

func TestGrantsAndTrusted(t *testing.T) {
	tests := `
  - name: no grant
    inputs: {in: {values: [1]}}
    expect: {status: failed, error: {code: E_PERMISSION}}
  - name: granted
    grants: {subprocess: true}
    inputs: {in: {values: [1, "x"]}}
    expect: {outputs: {out: {values: [1, "x"]}}}
  - name: trusted
    trusted: true
    inputs: {in: {values: [1]}}
    expect: {outputs: {out: {values: [1]}}}
`
	res := runTests(t, "shell", tests, nil, nil)
	wantPass(t, res, "no grant", "granted")
	wantFail(t, res, "trusted", "trusted")
	if res["trusted"].Status == "completed" {
		t.Error("a trusted test must not run unless the invoker allows it")
	}
	res = runTests(t, "shell", tests, nil, func(o *pipetest.Options) { o.AllowTrusted = true })
	wantPass(t, res, "no grant", "granted", "trusted")
}

func TestTargets(t *testing.T) {
	root := project(t, map[string]string{
		// explicit targets: a std pipe, a pipeline file, a pipe elsewhere
		"suite/std.test.yaml":            head + "pipe: std:limit\ntests:\n  - name: limit\n    parameters: {count: 1}\n    inputs: {in: {values: [1, 2]}}\n    expect: {outputs: {out: {values: [1]}}}\n",
		"suite/pipeline.yaml":            "spec: openflange.org/pipeline/v0.1\nnodes:\n  r:\n    pipe: ../router\n    inputs: {item: {from: inputs.numbers}}\n    outputs: {odd: {discard: true}}\noutputs:\n  even: {from: r.outputs.out}\n",
		"suite/pl.test.yaml":             head + "pipe: ./pipeline.yaml\ntests:\n  - name: standalone pipeline\n    inputs: {numbers: {values: [1, 2]}}\n    expect: {outputs: {even: {values: [2]}}}\n",
		"suite/other.test.yaml":          head + "pipe: ../router\ntests:\n  - name: elsewhere\n    inputs: {item: {values: [2]}}\n    expect: {outputs: {out: {count: 1}}}\n",
		"suite/missing.test.yaml":        head + "pipe: ../nope\ntests:\n  - name: missing target\n    inputs: {item: {values: [2]}}\n",
		"router/openflange.test.yaml":    head + "tests:\n  - name: beside the manifest\n    inputs: {item: {values: [2]}}\n    expect: {outputs: {out: {count: 1}}}\n",
		"router/tests/a.test.yaml":       head + "tests:\n  - name: default target is the parent directory\n    inputs: {item: {values: [2]}}\n    expect: {outputs: {out: {count: 1}}}\n",
		"suite/.hidden/h.test.yaml":      head + "tests:\n  - name: hidden\n",
		"suite/node_modules/n.test.yaml": head + "tests:\n  - name: vendored\n",
	})
	o := options(root)
	var seen []string
	o.OnResult = func(r pipetest.Result) { seen = append(seen, r.Name) }
	sum, err := pipetest.Run(context.Background(), filepath.Join(root, "suite"), o)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]pipetest.Result{}
	for _, r := range sum.Results {
		got[r.Name] = r
	}
	wantPass(t, got, "limit", "standalone pipeline", "elsewhere")
	wantFail(t, got, "missing target", "")
	if got["missing target"].Status != "failed" || got["missing target"].Error != "E_REF" {
		t.Errorf("a missing target is observed as a failed status: %+v", got["missing target"])
	}
	if _, ok := got["hidden"]; ok {
		t.Error("dot directories must be skipped")
	}
	if _, ok := got["vendored"]; ok {
		t.Error("node_modules must be skipped")
	}
	if sum.Files != 4 || sum.Passed != 3 || sum.Failed != 1 || len(seen) != 4 {
		t.Errorf("summary = files %d passed %d failed %d, OnResult saw %v", sum.Files, sum.Passed, sum.Failed, seen)
	}

	// a pipe directory: its openflange.test.yaml and tests/*.test.yaml
	files, err := pipetest.Discover(filepath.Join(root, "router"))
	if err != nil || len(files) != 2 {
		t.Fatalf("Discover(pipe) = %v, %v", files, err)
	}
	sum, err = pipetest.Run(context.Background(), filepath.Join(root, "router"), options(root))
	if err != nil || sum.Passed != 2 || sum.Failed != 0 {
		t.Errorf("pipe tests: %+v, %v", sum, err)
	}
	// a single test file
	files, err = pipetest.Discover(filepath.Join(root, "suite", "std.test.yaml"))
	if err != nil || len(files) != 1 {
		t.Errorf("Discover(file) = %v, %v", files, err)
	}
	if _, err := pipetest.Discover(filepath.Join(root, "nowhere")); errs.CodeOf(err) != errs.Ref {
		t.Errorf("Discover(missing) = %v", err)
	}
}

func TestLoadErrors(t *testing.T) {
	cases := map[string]string{
		"not yaml":                  "{{{",
		"missing spec":              "tests:\n  - name: a\n",
		"wrong spec":                "spec: openflange.org/test/v9\ntests:\n  - name: a\n",
		"no tests":                  head + "tests: []\n",
		"missing tests":             head + "pipe: ..\n",
		"unknown top-level key":     head + "test:\n  - name: a\n",
		"unknown test key":          head + "tests:\n  - name: a\n    input: {}\n",
		"duplicate names":           head + "tests:\n  - name: a\n  - name: a\n",
		"duplicate yaml key":        head + "tests:\n  - name: a\n    name: b\n",
		"anchors":                   head + "tests:\n  - &t {name: a}\n  - *t\n",
		"two input forms":           head + "tests:\n  - name: a\n    inputs: {x: {values: [1], text: \"1\"}}\n",
		"empty input":               head + "tests:\n  - name: a\n    inputs: {x: {}}\n",
		"unknown input key":         head + "tests:\n  - name: a\n    inputs: {x: {value: [1]}}\n",
		"bad status":                head + "tests:\n  - name: a\n    expect: {status: exploded}\n",
		"values and file":           head + "tests:\n  - name: a\n    expect: {outputs: {o: {values: [1], file: x}}}\n",
		"disabled with assertions":  head + "tests:\n  - name: a\n    expect: {outputs: {o: {disabled: true, count: 0}}}\n",
		"negative count":            head + "tests:\n  - name: a\n    expect: {outputs: {o: {count: -1}}}\n",
		"non-numeric tolerance":     head + "tests:\n  - name: a\n    expect: {outputs: {o: {values: [1], tolerance: big}}}\n",
		"unknown assertion":         head + "tests:\n  - name: a\n    expect: {outputs: {o: {equals: [1]}}}\n",
		"unknown error key":         head + "tests:\n  - name: a\n    expect: {status: failed, error: {message: boom}}\n",
		"grants with unknown key":   head + "tests:\n  - name: a\n    grants: {root: true}\n",
		"non-finite number literal": head + "tests:\n  - name: a\n    inputs: {x: {values: [.inf]}}\n",
	}
	dir := t.TempDir()
	for name, body := range cases {
		p := filepath.Join(dir, "c.test.yaml")
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := pipetest.Load(p)
		if err == nil {
			t.Errorf("%s: Load must fail, got %+v", name, f)
			continue
		}
		for _, e := range errs.Flatten(err, errs.Manifest) {
			if e.Code != errs.Manifest && e.Code != errs.Duplicate {
				t.Errorf("%s: code %s, want E_MANIFEST (or E_DUPLICATE)", name, e.Code)
			}
			if e.File == "" {
				t.Errorf("%s: error without a file: %+v", name, e)
			}
		}
	}
	if _, err := pipetest.Load(filepath.Join(dir, "missing.test.yaml")); err == nil {
		t.Error("loading a missing file must fail")
	}

	// an invalid file is reported for the file as a whole; the others still run
	root := project(t, map[string]string{
		"router/tests/bad.test.yaml":  head + "tests:\n  - name: a\n    input: {}\n",
		"router/tests/good.test.yaml": head + "tests:\n  - name: good\n    inputs: {item: {values: [2]}}\n",
	})
	sum, err := pipetest.Run(context.Background(), filepath.Join(root, "router"), options(root))
	if err == nil || sum == nil || sum.Passed != 1 || sum.Files != 1 {
		t.Errorf("Run with one invalid file: %+v, %v", sum, err)
	}
}

func TestLoadParsesEveryForm(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "tests", "full.test.yaml")
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	body := head + `pipe: ../x
tests:
  - name: everything
    description: text
    parameters: {a: 1, b: [x], c: 0.5}
    grants: {subprocess: true, network: ["example.com:443"]}
    trusted: true
    inputs:
      v: {values: [1, {a: 2}]}
      f: {file: in.ndjson}
      t: {text: "x\n"}
      d: {disconnected: true}
    expect:
      status: failed
      error: {code: E_RUNTIME, node: n, port: p}
      outputs:
        a: {values: [1], ordered: false, tolerance: 0.5, count: 1, schema: {type: integer}}
        b: {file: out.ndjson}
        c: {disabled: true}
        d: {text: "y"}
`
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := pipetest.Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if f.Pipe != "../x" || len(f.Tests) != 1 {
		t.Fatalf("file = %+v", f)
	}
	c := f.Tests[0]
	if c.Name != "everything" || !c.Trusted || !c.Grants.Subprocess || len(c.Grants.Network) != 1 || c.Line != 4 {
		t.Errorf("case = %+v", c)
	}
	if c.Parameters["a"] != int64(1) || c.Parameters["c"] != 0.5 {
		t.Errorf("parameters = %#v", c.Parameters)
	}
	if in := c.Inputs["v"]; !in.HasValues || len(in.Values) != 2 || in.Values[1].String() != `{"a":2}` {
		t.Errorf("values input = %+v", in)
	}
	if c.Inputs["f"].File != "in.ndjson" || *c.Inputs["t"].Text != "x\n" || !c.Inputs["d"].Disconnected {
		t.Errorf("inputs = %+v", c.Inputs)
	}
	e := c.Expect
	if e.Status != "failed" || e.ErrorCode != "E_RUNTIME" || e.ErrorNode != "n" || e.ErrorPort != "p" {
		t.Errorf("expect = %+v", e)
	}
	a := e.Outputs["a"]
	if !a.HasValues || a.Ordered || a.Tolerance != 0.5 || a.Count == nil || *a.Count != 1 || a.Schema == nil {
		t.Errorf("output a = %+v", a)
	}
	if !e.Outputs["b"].Ordered || e.Outputs["b"].File != "out.ndjson" || !e.Outputs["c"].Disabled || *e.Outputs["d"].Text != "y" {
		t.Errorf("outputs = %+v %+v %+v", e.Outputs["b"], e.Outputs["c"], e.Outputs["d"])
	}
	// defaults
	if err := os.WriteFile(p, []byte(head+"tests:\n  - name: minimal\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err = pipetest.Load(p)
	if err != nil || f.Tests[0].Expect.Status != "completed" {
		t.Errorf("defaults: %+v, %v", f, err)
	}
}

func TestTimeout(t *testing.T) {
	res := runTests(t, "slow", `
  - name: never finishes
    inputs: {item: {values: [1]}}
`, map[string]string{
		"slow/OPENFLANGE.md": md("id: slow\ninputs:\n  item: {}\noutputs:\n  out: {}\nimplementation: {type: expression, language: starlark, expression: '[i for i in range(1 << 40)]'}\n"),
	}, func(o *pipetest.Options) { o.Timeout = 300_000_000 }) // 300 ms
	wantFail(t, res, "never finishes", "did not finish")
}

// A test may pin batch settings (test/v0.1 section 3.4): the same data must
// give the same output under every slicing; loosening is an error of the test.
func TestBatchPinning(t *testing.T) {
	extra := map[string]string{
		"pipes/sizes/OPENFLANGE.md": "---\nspec: openflange.org/pipe/v0.1\nid: sizes\nversion: 0.1.0\nbatch: {maxItems: 4}\ninputs: {in: {kind: values}}\noutputs: {out: {kind: values}}\n" +
			"implementation: {type: script, language: starlark, path: s.star}\n---\n# Sizes\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n",
		"pipes/sizes/s.star": "def process_batch(items, params):\n    return [len(items)]\n",
	}
	res := runTests(t, "pipes/sizes", `
  - name: declared
    inputs: {in: {values: [1, 2, 3, 4, 5, 6]}}
    expect: {outputs: {out: {values: [4, 2]}}}
  - name: pinned to two
    batch: {maxItems: 2}
    inputs: {in: {values: [1, 2, 3, 4, 5, 6]}}
    expect: {outputs: {out: {values: [2, 2, 2]}}}
  - name: pinned to one
    batch: {maxItems: 1, maxWaitMs: 0}
    inputs: {in: {values: [1, 2, 3]}}
    expect: {outputs: {out: {values: [1, 1, 1]}}}
  - name: loosened
    batch: {maxItems: 5}
    inputs: {in: {values: [1]}}
    expect: {outputs: {out: {values: [1]}}}
`, extra, nil)
	wantPass(t, res, "declared", "pinned to two", "pinned to one")
	wantFail(t, res, "loosened", "E_PARAM")
}

// Options.Batch (`openflange test --batch`) tightens every batch-mode pipe
// under test, leaves other pipes alone and combines with a test's own pin.
func TestInvokerBatch(t *testing.T) {
	extra := map[string]string{
		"pipes/sizes/OPENFLANGE.md": "---\nspec: openflange.org/pipe/v0.1\nid: sizes\nversion: 0.1.0\nbatch: {maxItems: 4}\ninputs: {in: {kind: values}}\noutputs: {out: {kind: values}}\n" +
			"implementation: {type: script, language: starlark, path: s.star}\n---\n# Sizes\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n",
		"pipes/sizes/s.star": "def process_batch(items, params):\n    return [len(items)]\n",
	}
	two := 2
	withBatch := func(o *pipetest.Options) { o.Batch = &manifest.BatchOverride{MaxItems: &two} }
	res := runTests(t, "pipes/sizes", `
  - name: invoker
    inputs: {in: {values: [1, 2, 3, 4, 5]}}
    expect: {outputs: {out: {values: [2, 2, 1]}}}
  - name: test pins less
    batch: {maxItems: 1}
    inputs: {in: {values: [1, 2]}}
    expect: {outputs: {out: {values: [1, 1]}}}
  - name: test pins more
    batch: {maxItems: 3}
    inputs: {in: {values: [1, 2, 3]}}
    expect: {outputs: {out: {values: [3]}}}
  - name: test loosens
    batch: {maxItems: 5}
    inputs: {in: {values: [1]}}
    expect: {status: failed, error: {code: E_PARAM}}
`, extra, withBatch)
	wantPass(t, res, "invoker", "test pins less", "test pins more", "test loosens")
	// a pipe that is not in batch mode is run unchanged
	res = runTests(t, "router", `
  - name: plain
    inputs: {item: {values: ["A"]}}
    expect: {outputs: {out: {values: ["A"]}}}
`, nil, withBatch)
	wantPass(t, res, "plain")
}

// Structural assertions on text outputs (test/v0.1 section 5): minLength and
// maxLength count Unicode code points of the whole output; pattern is an
// unanchored regular expression over the whole output.
func TestTextAssertions(t *testing.T) {
	res := runTests(t, "shout", `
  - name: all three hold
    inputs: {text: {text: "wörld one\nline two\n"}}
    expect: {outputs: {text: {minLength: 19, maxLength: 19, pattern: "^WÖRLD ONE\\nLINE \\w+\\n$"}}}
  - name: code points not bytes
    inputs: {text: {text: "äöü€"}}
    expect: {outputs: {text: {minLength: 4, maxLength: 4}}}
  - name: unanchored pattern matches anywhere
    inputs: {text: {text: "the summary mentions delivery twice"}}
    expect: {outputs: {text: {pattern: "DELIVERY"}}}
  - name: combined with exact text
    inputs: {text: {text: "abc"}}
    expect: {outputs: {text: {text: "ABC", minLength: 1, pattern: "^[A-Z]+$"}}}
  - name: empty output and zero bounds
    inputs: {text: {text: ""}}
    expect: {outputs: {text: {minLength: 0, maxLength: 0, pattern: "^$"}}}
  - name: too short
    inputs: {text: {text: "abc"}}
    expect: {outputs: {text: {minLength: 4}}}
  - name: too long
    inputs: {text: {text: "abcdef"}}
    expect: {outputs: {text: {maxLength: 5}}}
  - name: no match
    inputs: {text: {text: "abc"}}
    expect: {outputs: {text: {pattern: "^[0-9]+$"}}}
`, nil, nil)
	wantPass(t, res, "all three hold", "code points not bytes", "unanchored pattern matches anywhere", "combined with exact text", "empty output and zero bounds")
	wantFail(t, res, "too short", "the text has 3 code points; minLength is 4")
	wantFail(t, res, "too long", "the text has 6 code points; maxLength is 5")
	wantFail(t, res, "no match", "does not match the pattern ^[0-9]+$")

	// on a port that is not text they are an error of the test
	res = runTests(t, "router", `
  - name: not a text port
    inputs: {item: {values: ["a"]}}
    expect: {outputs: {out: {minLength: 1}}}
`, nil, nil)
	wantFail(t, res, "not a text port", "assertions for text outputs")

	// malformed assertions are errors of the test file (E_MANIFEST)
	for name, out := range map[string]string{
		"negative":         "{minLength: -1}",
		"not an integer":   "{maxLength: 1.5}",
		"string length":    `{minLength: "3"}`,
		"min above max":    "{minLength: 5, maxLength: 4}",
		"bad regexp":       `{pattern: "("}`,
		"look-ahead":       `{pattern: "a(?=b)"}`,
		"back-reference":   `{pattern: "(a)\\1"}`,
		"pattern not text": "{pattern: 5}",
		"with disabled":    "{disabled: true, minLength: 1}",
	} {
		root := project(t, map[string]string{"shout/tests/x.test.yaml": head + "tests:\n  - name: t\n    inputs: {text: {text: a}}\n    expect: {outputs: {text: " + out + "}}\n"})
		if _, err := pipetest.Load(filepath.Join(root, "shout/tests/x.test.yaml")); errs.CodeOf(err) != errs.Manifest {
			t.Errorf("%s: %v", name, err)
		}
	}
}
