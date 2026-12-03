package pipeline_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.uber.org/goleak"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/adapter/exec"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

const body = "\n# Pipe\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n"

// md builds a manifest from frontmatter (without the fences).
func md(front string) string {
	return "---\nspec: openflange.org/pipe/v0.1\nversion: 0.1.0\n" + strings.TrimLeft(front, "\n") + "---\n" + body
}

const lowerMD = `
id: lowercase
inputs:
  text: {kind: values, schema: {format: json-schema, definition: {type: string}}}
outputs:
  text: {kind: values, schema: {format: json-schema, definition: {type: string}}}
implementation: {type: expression, language: starlark, expression: text.lower()}
`

// splitter has a required output `out`, an optional output `rejected` and
// parameters of several types.
const splitMD = `
id: splitter
inputs:
  in: {}
outputs:
  out: {}
  rejected: {required: false}
parameters:
  mode: {type: string, default: a, enum: [a, b]}
  keep: {type: integer, default: 1, minimum: 0, maximum: 8}
  label: {type: string, required: true}
implementation: {type: script, language: starlark, path: split.star}
`

const splitStar = `
def process(item, params):
    if type(item) == "int":
        if enabled("rejected"):
            emit("rejected", item)
        return None
    emit("out", item)
`

const execMD = `
id: shell
inputs:
  in: {}
outputs:
  out: {}
implementation: {type: executable, command: ["./run.sh"]}
permissions:
  subprocess: true
  environment: [MY_VAR]
`

func project(t *testing.T, files map[string]string) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	base := map[string]string{
		"pipes/lowercase/OPENFLANGE.md": md(lowerMD),
		"pipes/splitter/OPENFLANGE.md":  md(splitMD),
		"pipes/splitter/split.star":     splitStar,
		"pipes/shell/OPENFLANGE.md":     md(execMD),
		"pipes/shell/run.sh":            "#!/bin/sh\ncat\n",
		"pipes/num/OPENFLANGE.md":       md("id: num\ninputs:\n  in: {}\noutputs:\n  out: {kind: values, schema: {format: json-schema, definition: {type: integer}}}\nimplementation: {type: script, language: starlark, path: n.star}\n"),
		"pipes/num/n.star":              "def process(item, params):\n    return 1\n",
	}
	for k, v := range files {
		base[k] = v
	}
	for name, content := range base {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func pl(s string) string {
	return "spec: openflange.org/pipeline/v0.1\n" + strings.TrimLeft(s, "\n")
}

func compile(t *testing.T, root, target string, o openflange.CompileOptions) (*pipeline.Plan, errs.List) {
	t.Helper()
	eng := openflange.New()
	eng.Resolver = &pipeline.BasicResolver{Registry: eng.Registry, Root: root}
	plan, err := eng.Compile(context.Background(), filepath.Join(root, target), o)
	return plan, errs.Flatten(err, errs.Manifest)
}

func codes(l errs.List) []string {
	seen := map[string]bool{}
	var out []string
	for _, e := range l {
		if !seen[string(e.Code)] {
			seen[string(e.Code)] = true
			out = append(out, string(e.Code))
		}
	}
	sort.Strings(out)
	return out
}

func find(l errs.List, code errs.Code) *errs.Error {
	for _, e := range l {
		if e.Code == code {
			return e
		}
	}
	return nil
}

// wantOnly asserts that exactly the given code is reported and returns the
// first such error.
func wantOnly(t *testing.T, l errs.List, code errs.Code) *errs.Error {
	t.Helper()
	got := codes(l)
	if len(got) != 1 || got[0] != string(code) {
		t.Fatalf("want only %s, got %v: %v", code, got, l)
	}
	e := find(l, code)
	if e.File == "" || e.Line == 0 {
		t.Errorf("%s has no location: %+v", code, e)
	}
	return e
}

func TestCompileErrorCodes(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		code errs.Code
		hint string // substring of the hint
		path string // substring of the YAML path
	}{
		{"unknown node", `
nodes:
  lowercase:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.email}}
outputs:
  out: {from: lowercas.outputs.text}
  ok: {from: lowercase.outputs.text}
`, errs.Ref, "lowercase.outputs.text", "outputs.out"},
		{"unknown output port", `
nodes:
  lowercase:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.email}}
outputs:
  out: {from: lowercase.outputs.txt}
  ok: {from: lowercase.outputs.text}
`, errs.Ref, "text", "outputs.out"},
		{"unknown input port", `
nodes:
  lowercase:
    pipe: ./pipes/lowercase
    inputs: {txt: {from: inputs.email}, text: {from: inputs.email}}
outputs:
  out: {from: lowercase.outputs.text}
`, errs.Ref, "text", "nodes.lowercase.inputs.txt"},
		{"unknown pipe", `
nodes:
  a:
    pipe: ./pipes/lowercas
    inputs: {text: {from: inputs.email}}
outputs:
  out: {from: a.outputs.text}
`, errs.Ref, "", "nodes.a.pipe"},
		{"unknown std pipe", `
nodes:
  a:
    pipe: std:fliter
    inputs: {in: {from: inputs.email}}
outputs:
  out: {from: a.outputs.out}
`, errs.Ref, "std:filter", "nodes.a.pipe"},
		{"input as source", `
nodes:
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.email}}
  b:
    pipe: ./pipes/lowercase
    inputs: {text: {from: a.inputs.text}}
outputs:
  out: {from: b.outputs.text}
  o2: {from: a.outputs.text}
`, errs.Direction, "a.outputs", "nodes.b.inputs.text"},
		{"cycle", `
nodes:
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: b.outputs.text}}
  b:
    pipe: ./pipes/lowercase
    inputs: {text: {from: a.outputs.text}}
outputs:
  out: {from: b.outputs.text}
`, errs.Cycle, "", ""},
		{"self cycle", `
nodes:
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: a.outputs.text}}
outputs:
  out: {from: a.outputs.text}
`, errs.Cycle, "", ""},
		{"two producers", `
nodes:
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: [inputs.x, inputs.y]}}
outputs:
  out: {from: a.outputs.text}
`, errs.Duplicate, "std:merge", "nodes.a.inputs.text"},
		{"duplicate node id", `
nodes:
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.x}}
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.x}}
outputs:
  out: {from: a.outputs.text}
`, errs.Duplicate, "", ""},
		{"reserved node id", `
nodes:
  inputs:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.x}}
outputs:
  out: {from: inputs.outputs.text}
`, errs.Reserved, "", "nodes.inputs"},
		{"required input unconnected", `
nodes:
  a:
    pipe: ./pipes/lowercase
outputs:
  out: {from: a.outputs.text}
`, errs.Unconnected, "inputs", "nodes.a"},
		{"required output unconsumed", `
nodes:
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.x}}
  b:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.x}}
outputs:
  out: {from: a.outputs.text}
`, errs.Unconnected, "discard", "nodes.b"},
		{"required output disabled", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: x}
    outputs: {out: {enabled: false}}
  b:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.x}}
outputs:
  out: {from: b.outputs.text}
`, errs.Unconnected, "", "nodes.a.outputs.out"},
		{"consumer of disabled output", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: x}
    outputs: {rejected: {enabled: false}}
outputs:
  out: {from: a.outputs.out}
  rej: {from: a.outputs.rejected}
`, errs.Ref, "", ""},
		{"control for unknown output", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: x}
    outputs: {rejectd: {discard: true}}
outputs:
  out: {from: a.outputs.out}
`, errs.Ref, "rejected", "nodes.a.outputs.rejectd"},
		{"unknown parameter", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: x, mod: b}
outputs:
  out: {from: a.outputs.out}
`, errs.Param, "mode", "nodes.a.parameters.mod"},
		{"missing required parameter", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
outputs:
  out: {from: a.outputs.out}
`, errs.Param, "", "nodes.a"},
		{"parameter wrong type", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: x, keep: "two"}
outputs:
  out: {from: a.outputs.out}
`, errs.Param, "", "nodes.a.parameters.keep"},
		{"parameter out of bounds", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: x, keep: 9}
outputs:
  out: {from: a.outputs.out}
`, errs.Param, "", "nodes.a.parameters.keep"},
		{"parameter not in enum", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: x, mode: c}
outputs:
  out: {from: a.outputs.out}
`, errs.Param, "", "nodes.a.parameters.mode"},
		{"$param undeclared", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: {$param: nope}}
outputs:
  out: {from: a.outputs.out}
`, errs.Param, "", "nodes.a.parameters.label"},
		{"$expr fails", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: {$expr: "1 +"}}
outputs:
  out: {from: a.outputs.out}
`, errs.Param, "", "nodes.a.parameters.label"},
		{"$env without grant", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: {$env: HOME}}
outputs:
  out: {from: a.outputs.out}
`, errs.Permission, "environment", "nodes.a.parameters.label"},
		{"incompatible schema", `
nodes:
  n:
    pipe: ./pipes/num
    inputs: {in: {from: inputs.x}}
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: n.outputs.out}}
outputs:
  out: {from: a.outputs.text}
`, errs.Schema, "", "nodes.a.inputs.text"},
		{"incompatible kind", `
nodes:
  f:
    pipe: std:json-format
    inputs: {in: {from: inputs.x}}
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: f.outputs.out}}
outputs:
  out: {from: a.outputs.text}
`, errs.Schema, "", "nodes.a.inputs.text"},
		{"ungranted permission", `
nodes:
  a:
    pipe: ./pipes/shell
    inputs: {in: {from: inputs.x}}
outputs:
  out: {from: a.outputs.out}
`, errs.Permission, "--grant subprocess", "nodes.a"},
		{"layout in pipeline", `
layout: {a: {x: 1}}
nodes:
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.x}}
outputs:
  out: {from: a.outputs.text}
`, errs.Manifest, "", "layout"},
		{"connections section", `
connections: []
nodes:
  a:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.x}}
outputs:
  out: {from: a.outputs.text}
`, errs.Manifest, "", "connections"},
		{"$secret as parameter", `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: {$secret: TOKEN}}
outputs:
  out: {from: a.outputs.out}
`, errs.Manifest, "", "nodes.a.parameters.label"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := project(t, map[string]string{"pipeline.yaml": pl(c.yaml)})
			_, l := compile(t, root, "pipeline.yaml", openflange.CompileOptions{})
			e := wantOnly(t, l, c.code)
			if c.hint != "" && !strings.Contains(e.Hint, c.hint) {
				t.Errorf("hint %q does not mention %q", e.Hint, c.hint)
			}
			if c.path != "" && !strings.Contains(e.Path, c.path) {
				t.Errorf("path %q does not contain %q (%v)", e.Path, c.path, e)
			}
			if e.Message == "" {
				t.Error("empty message")
			}
		})
	}
}

func TestCompileStandaloneWithoutSpec(t *testing.T) {
	root := project(t, map[string]string{"pipeline.yaml": "nodes:\n  a:\n    pipe: ./pipes/lowercase\n    inputs: {text: {from: inputs.x}}\noutputs:\n  out: {from: a.outputs.text}\n"})
	_, l := compile(t, root, "pipeline.yaml", openflange.CompileOptions{})
	wantOnly(t, l, errs.Manifest)
}

func TestCompileReportsAllErrorsInOnePass(t *testing.T) {
	root := project(t, map[string]string{"pipeline.yaml": pl(`
nodes:
  lowercase:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.email}}
  split:
    pipe: ./pipes/splitter
    inputs: {inn: {from: lowercase.outputs.txt}}
    parameters: {keep: 12, mod: b}
  shout:
    pipe: std:mapp
    inputs: {in: {from: split.inputs.in}}
outputs:
  a: {from: split.outputs.out}
  b: {from: shoutt.outputs.out}
`)})
	_, l := compile(t, root, "pipeline.yaml", openflange.CompileOptions{})
	got := strings.Join(codes(l), ",")
	for _, want := range []string{"E_REF", "E_PARAM", "E_DIRECTION"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %s in %s", want, got)
		}
	}
	if len(l) < 6 {
		t.Errorf("expected at least 6 errors in one pass, got %d: %v", len(l), l)
	}
	hints := 0
	for _, e := range l {
		if strings.Contains(e.Hint, "did you mean") {
			hints++
		}
	}
	if hints < 3 {
		t.Errorf("expected did-you-mean hints, got %d: %v", hints, l)
	}
}

func TestMediaMismatch(t *testing.T) {
	root := project(t, map[string]string{
		"pipes/csvout/OPENFLANGE.md": md(`
id: csvout
inputs:
  in: {}
outputs:
  out: {kind: text, mediaTypes: [text/csv]}
implementation: {type: executable, command: ["./run.sh"]}
`),
		"pipes/csvout/run.sh": "#!/bin/sh\ncat\n",
		"pipes/plain/OPENFLANGE.md": md(`
id: plain
inputs:
  in: {kind: text, mediaTypes: [text/plain]}
outputs:
  out: {kind: text}
implementation: {type: executable, command: ["./run.sh"]}
`),
		"pipes/plain/run.sh": "#!/bin/sh\ncat\n",
		"pipeline.yaml": pl(`
nodes:
  a:
    pipe: ./pipes/csvout
    inputs: {in: {from: inputs.x}}
  b:
    pipe: ./pipes/plain
    inputs: {in: {from: a.outputs.out}}
outputs:
  out: {from: b.outputs.out}
`)})
	_, l := compile(t, root, "pipeline.yaml", openflange.CompileOptions{Trusted: true})
	e := wantOnly(t, l, errs.Media)
	if !strings.Contains(e.Path, "nodes.b.inputs.in") {
		t.Errorf("path = %q", e.Path)
	}
}

func TestUnsupported(t *testing.T) {
	root := project(t, map[string]string{
		"pipes/wasm/OPENFLANGE.md": md("id: wasm\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation: {type: wasm, path: x.wasm}\n"),
		"pipes/feat/OPENFLANGE.md": md("id: feat\nrequires: [quantum]\ninputs:\n  item: {}\noutputs:\n  out: {}\nimplementation: {type: expression, language: starlark, expression: item}\n"),
		"pipes/multi/OPENFLANGE.md": md(`
id: multi
inputs:
  in: {}
  lookup: {}
outputs:
  out: {}
implementation: {type: executable, command: ["./run.sh"], stdin: in, stdout: out}
permissions: {subprocess: true}
`),
		"pipes/multi/run.sh": "#!/bin/sh\ncat\n",
		"w.yaml":             pl("nodes:\n  a:\n    pipe: ./pipes/wasm\n    inputs: {in: {from: inputs.x}}\noutputs:\n  out: {from: a.outputs.out}\n"),
		"m.yaml":             pl("nodes:\n  a:\n    pipe: ./pipes/multi\n    inputs: {in: {from: inputs.x}, lookup: {from: inputs.y}}\noutputs:\n  out: {from: a.outputs.out}\n"),
	})
	_, l := compile(t, root, "w.yaml", openflange.CompileOptions{})
	if find(l, errs.Unsupported) == nil {
		t.Errorf("wasm: want E_UNSUPPORTED, got %v", l)
	}
	_, l = compile(t, root, "pipes/feat", openflange.CompileOptions{})
	if find(l, errs.Unsupported) == nil {
		t.Errorf("requires: want E_UNSUPPORTED, got %v", l)
	}
	// additional ports are served by the loopback endpoint transport …
	if _, l = compile(t, root, "m.yaml", openflange.CompileOptions{Trusted: true}); len(l) != 0 {
		t.Errorf("multi-port with the default transport: %v", l)
	}
	// … and refused when a runner is built without one
	eng := openflange.New()
	eng.Registry.Register(&exec.Adapter{})
	eng.Resolver = &pipeline.BasicResolver{Registry: eng.Registry, Root: root}
	_, err := eng.Compile(context.Background(), filepath.Join(root, "m.yaml"), openflange.CompileOptions{Trusted: true})
	if e := find(errs.Flatten(err, errs.Manifest), errs.Unsupported); e == nil || !strings.Contains(e.Message, "lookup") {
		t.Errorf("multi-port without a transport: want E_UNSUPPORTED naming the port, got %v", err)
	}
}

func TestOptionalOutputEnablement(t *testing.T) {
	const unconnected = `
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: x}
outputs:
  out: {from: a.outputs.out}
`
	root := project(t, map[string]string{
		"un.yaml": pl(unconnected),
		"discard.yaml": pl(`
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    parameters: {label: x}
    outputs: {rejected: {discard: true}}
  b:
    pipe: ./pipes/lowercase
    inputs: {text: {from: inputs.y}}
    outputs: {text: {discard: true}}
outputs:
  out: {from: a.outputs.out}
`)})
	plan, l := compile(t, root, "un.yaml", openflange.CompileOptions{})
	if len(l) > 0 {
		t.Fatal(l)
	}
	a := plan.Node("a")
	if a.Outputs["rejected"].Enabled || !a.Outputs["out"].Enabled {
		t.Errorf("optional output without consumer must be disabled: %+v", a.Outputs["rejected"])
	}
	// items for the disabled port are not emitted (the script checks enabled())
	out := &stream.Collector{}
	rep, err := runner.Run(context.Background(), plan, runner.Options{
		Inputs:  map[string]stream.Reader{"x": stream.FromItems(stream.String("a"), stream.MustMarshal(1), stream.String("b"))},
		Outputs: map[string]stream.Writer{"out": out}})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(out.Strings(), ","); got != `"a","b"` {
		t.Errorf("out = %s", got)
	}
	if st := rep.Nodes["a"].Ports.Outputs["rejected"].State; st != runner.PortDisconnected {
		t.Errorf("rejected state = %s", st)
	}

	plan, l = compile(t, root, "discard.yaml", openflange.CompileOptions{})
	if len(l) > 0 {
		t.Fatal(l)
	}
	if p := plan.Node("a").Outputs["rejected"]; !p.Enabled || !p.Discard {
		t.Errorf("discarded optional output must be enabled and drained: %+v", p)
	}
	if p := plan.Node("b").Outputs["text"]; !p.Enabled || !p.Discard {
		t.Errorf("discarded required output: %+v", p)
	}
	out = &stream.Collector{}
	rep, err = runner.Run(context.Background(), plan, runner.Options{
		Inputs: map[string]stream.Reader{"x": stream.FromItems(stream.MustMarshal(1), stream.String("b")),
			"y": stream.FromItems(stream.String("Q"))},
		Outputs: map[string]stream.Writer{"out": out}})
	if err != nil {
		t.Fatal(err)
	}
	if n := rep.Nodes["a"].Ports.Outputs["rejected"].Records; n != 1 {
		t.Errorf("rejected records = %d", n)
	}
	if n := rep.Nodes["b"].Ports.Outputs["text"].Records; n != 1 {
		t.Errorf("discarded records = %d", n)
	}
}

func TestParameterBindings(t *testing.T) {
	root := project(t, map[string]string{"pipeline.yaml": pl(`
parameters:
  keep: {type: integer, default: 2, minimum: 0, maximum: 4}
  name: {type: string, required: true}
nodes:
  a:
    pipe: ./pipes/splitter
    inputs: {in: {from: inputs.x}}
    grants: {environment: [OF_TEST_MODE]}
    parameters:
      label: {$param: name}
      keep: {$expr: 'params["keep"] * 3'}
      mode: {$env: OF_TEST_MODE}
outputs:
  out: {from: a.outputs.out}
`)})
	env := func(k string) (string, bool) {
		if k == "OF_TEST_MODE" {
			return "b", true
		}
		return "", false
	}
	plan, l := compile(t, root, "pipeline.yaml", openflange.CompileOptions{Params: map[string]any{"name": "hello"}, Env: env})
	if len(l) > 0 {
		t.Fatal(l)
	}
	p := plan.Node("a").Parameters
	if p["label"] != "hello" || p["mode"] != "b" {
		t.Errorf("parameters = %v", p)
	}
	if b, _ := json.Marshal(p["keep"]); string(b) != "6" {
		t.Errorf("keep = %s", b)
	}
	// missing required top-level parameter
	_, l = compile(t, root, "pipeline.yaml", openflange.CompileOptions{Env: env})
	if e := find(l, errs.Param); e == nil || !strings.Contains(e.Message, "name") {
		t.Errorf("want E_PARAM for name, got %v", l)
	}
	// out of bounds after $expr
	_, l = compile(t, root, "pipeline.yaml", openflange.CompileOptions{Params: map[string]any{"name": "x", "keep": int64(4)}, Env: env})
	if len(l) == 0 || l[0].Code != errs.Param {
		t.Errorf("want E_PARAM, got %v", l)
	}
	// CLI coercion: strings are parsed as JSON for non-string parameters
	plan, l = compile(t, root, "pipeline.yaml", openflange.CompileOptions{Params: map[string]any{"name": "7", "keep": "1"}, CoerceParams: true, Env: env})
	if len(l) > 0 {
		t.Fatal(l)
	}
	if plan.Node("a").Parameters["label"] != "7" {
		t.Errorf("string parameter must stay verbatim: %v", plan.Node("a").Parameters)
	}
	// without coercion a string is not an integer
	_, l = compile(t, root, "pipeline.yaml", openflange.CompileOptions{Params: map[string]any{"name": "x", "keep": "1"}, Env: env})
	if len(l) == 0 || l[0].Code != errs.Param {
		t.Errorf("want E_PARAM, got %v", l)
	}
	// unknown top-level parameter with a suggestion
	_, l = compile(t, root, "pipeline.yaml", openflange.CompileOptions{Params: map[string]any{"name": "x", "kep": int64(1)}, Env: env})
	if e := find(l, errs.Param); e == nil || !strings.Contains(e.Hint, "keep") {
		t.Errorf("want did-you-mean keep, got %v", l)
	}
}

const compositeMD = `
id: outer
inputs:
  in: {}
outputs:
  out: {}
implementation: {type: pipeline, path: pipeline.yaml}
`

func TestCompositeNesting(t *testing.T) {
	root := project(t, map[string]string{
		"inner/OPENFLANGE.md": md("id: inner\ninputs:\n  in: {}\noutputs:\n  out: {}\nparameters:\n  suffix: {type: string, default: '!'}\nimplementation: {type: pipeline, path: pipeline.yaml}\n"),
		"inner/pipeline.yaml": pl(`
nodes:
  m:
    pipe: std:map
    inputs: {in: {from: inputs.in}}
    parameters: {expr: {$expr: '"item + " + repr(params["suffix"])'}}
outputs:
  out: {from: m.outputs.out}
`),
		"outer/OPENFLANGE.md": md(compositeMD),
		"outer/pipeline.yaml": pl(`
nodes:
  first:
    pipe: ../inner
    inputs: {in: {from: inputs.in}}
  second:
    pipe: ../inner
    inputs: {in: {from: first.outputs.out}}
    parameters: {suffix: "?"}
outputs:
  out: {from: second.outputs.out}
`)})
	plan, l := compile(t, root, "outer", openflange.CompileOptions{})
	if len(l) > 0 {
		t.Fatal(l)
	}
	var paths []string
	plan.Walk(func(p string, n *pipeline.Node) { paths = append(paths, p) })
	if got := strings.Join(paths, " "); got != "first first/m second second/m" {
		t.Errorf("walk = %q", got)
	}
	out := &stream.Collector{}
	rep, err := runner.Run(context.Background(), plan, runner.Options{
		Inputs: map[string]stream.Reader{"in": stream.FromItems(stream.String("a"))}, Outputs: map[string]stream.Writer{"out": out}})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.Strings(); len(got) != 1 || got[0] != `"a!?"` {
		t.Errorf("out = %v", got)
	}
	if rep.Nodes["second/m"] == nil || rep.Nodes["second/m"].State != runner.Completed {
		t.Errorf("nested node report missing: %v", rep.Nodes)
	}
}

func TestCompositeCycle(t *testing.T) {
	root := project(t, map[string]string{
		"a/OPENFLANGE.md": md(strings.Replace(compositeMD, "outer", "a", 1)),
		"a/pipeline.yaml": pl("nodes:\n  n:\n    pipe: ../b\n    inputs: {in: {from: inputs.in}}\noutputs:\n  out: {from: n.outputs.out}\n"),
		"b/OPENFLANGE.md": md(strings.Replace(compositeMD, "outer", "b", 1)),
		"b/pipeline.yaml": pl("nodes:\n  n:\n    pipe: ../a\n    inputs: {in: {from: inputs.in}}\noutputs:\n  out: {from: n.outputs.out}\n"),
	})
	_, l := compile(t, root, "a", openflange.CompileOptions{})
	if e := find(l, errs.Cycle); e == nil || !strings.Contains(e.Message, "→") {
		t.Fatalf("want E_CYCLE with the chain, got %v", l)
	}
}

func TestCompositeErrors(t *testing.T) {
	root := project(t, map[string]string{
		"c/OPENFLANGE.md": md("id: c\ninputs:\n  in: {}\noutputs:\n  out: {}\n  extra: {}\nimplementation: {type: pipeline, path: pipeline.yaml}\n"),
		"c/pipeline.yaml": pl(`
nodes:
  n:
    pipe: ../pipes/lowercase
    inputs: {text: {from: inputs.inn}}
outputs:
  out: {from: n.outputs.text}
  other: {from: n.outputs.text}
`)})
	_, l := compile(t, root, "c", openflange.CompileOptions{})
	got := strings.Join(codes(l), ",")
	if got != "E_REF,E_UNCONNECTED" {
		t.Fatalf("codes = %s: %v", got, l)
	}
	var sawInput, sawOutput bool
	for _, e := range l {
		if e.Code == errs.Ref && strings.Contains(e.Hint, "inputs.in") {
			sawInput = true
		}
		if e.Code == errs.Ref && strings.Contains(e.Message, "other") {
			sawOutput = true
		}
	}
	if !sawInput || !sawOutput {
		t.Errorf("missing E_REF for the undeclared input/output: %v", l)
	}
}

func TestChildGrantsCannotExceedParent(t *testing.T) {
	files := map[string]string{
		"comp/OPENFLANGE.md": md("id: comp\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation: {type: pipeline, path: pipeline.yaml}\npermissions: {subprocess: true, environment: [MY_VAR]}\n"),
		"comp/pipeline.yaml": pl(`
nodes:
  sh:
    pipe: ../pipes/shell
    inputs: {in: {from: inputs.in}}
    grants: {subprocess: true, environment: [MY_VAR]}
outputs:
  out: {from: sh.outputs.out}
`),
		"ok.yaml":   pl("nodes:\n  c:\n    pipe: ./comp\n    inputs: {in: {from: inputs.x}}\n    grants: {subprocess: true, environment: [MY_VAR]}\noutputs:\n  out: {from: c.outputs.out}\n"),
		"less.yaml": pl("nodes:\n  c:\n    pipe: ./comp\n    inputs: {in: {from: inputs.x}}\n    grants: {subprocess: true}\noutputs:\n  out: {from: c.outputs.out}\n"),
	}
	root := project(t, files)
	plan, l := compile(t, root, "ok.yaml", openflange.CompileOptions{})
	if len(l) > 0 {
		t.Fatal(l)
	}
	if g := plan.Node("c").Sub.Node("sh").Grants; !g.Subprocess {
		t.Errorf("child grants = %+v", g)
	}
	_, l = compile(t, root, "less.yaml", openflange.CompileOptions{})
	if got := codes(l); len(got) != 1 || got[0] != "E_PERMISSION" {
		t.Fatalf("want E_PERMISSION, got %v", l)
	}
	exceeds := false
	for _, e := range l {
		if strings.Contains(e.Message, "more than") {
			exceeds = true
		}
	}
	if !exceeds {
		t.Errorf("want a child-exceeds-parent error, got %v", l)
	}
	// run-level grants and trusted mode satisfy the requirement
	if _, l = compile(t, root, "less.yaml", openflange.CompileOptions{Grants: manifest.Permissions{Environment: []string{"MY_VAR"}}}); len(l) > 0 {
		t.Errorf("run-level grant: %v", l)
	}
	if _, l = compile(t, root, "less.yaml", openflange.CompileOptions{Trusted: true}); len(l) > 0 {
		t.Errorf("trusted: %v", l)
	}
}

func TestSecretsRedactedInPlan(t *testing.T) {
	const secret = "s3cr3t-value-do-not-leak"
	root := project(t, map[string]string{
		"pipes/tok/OPENFLANGE.md": md("id: tok\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation: {type: executable, command: [\"./run.sh\"]}\npermissions: {subprocess: true, secrets: [API_TOKEN]}\n"),
		"pipes/tok/run.sh":        "#!/bin/sh\ncat\n",
		"pipeline.yaml": pl(`
nodes:
  t:
    pipe: ./pipes/tok
    inputs: {in: {from: inputs.x}}
    secrets: {API_TOKEN: {$secret: TEAM_TOKEN}}
    grants: {subprocess: true, secrets: [API_TOKEN]}
outputs:
  out: {from: t.outputs.out}
`),
		"bad.yaml": pl(`
nodes:
  t:
    pipe: ./pipes/tok
    inputs: {in: {from: inputs.x}}
    secrets: {OTHER: {$secret: TEAM_TOKEN}}
    grants: {subprocess: true, secrets: [API_TOKEN]}
outputs:
  out: {from: t.outputs.out}
`)})
	secrets := func(k string) (string, bool) {
		if k == "TEAM_TOKEN" {
			return secret, true
		}
		return "", false
	}
	plan, l := compile(t, root, "pipeline.yaml", openflange.CompileOptions{Secrets: secrets})
	if len(l) > 0 {
		t.Fatal(l)
	}
	if plan.Node("t").Spec.Secrets["API_TOKEN"] != secret {
		t.Error("the adapter node must receive the secret out of band")
	}
	b, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), secret) {
		t.Fatal("secret value leaked into the plan JSON")
	}
	var decoded struct {
		Nodes map[string]struct {
			Secrets map[string]string `json:"secrets"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(b, &decoded); err != nil || decoded.Nodes["t"].Secrets["API_TOKEN"] != "<redacted>" {
		t.Errorf("plan does not show the redacted binding: %s", b)
	}
	// missing secret: an error unless validating only
	_, l = compile(t, root, "pipeline.yaml", openflange.CompileOptions{Secrets: func(string) (string, bool) { return "", false }})
	if e := find(l, errs.Param); e == nil || strings.Contains(e.Message, secret) {
		t.Errorf("want E_PARAM for the unavailable secret, got %v", l)
	}
	if _, l = compile(t, root, "pipeline.yaml", openflange.CompileOptions{ValidateOnly: true, Secrets: func(string) (string, bool) { return "", false }}); len(l) > 0 {
		t.Errorf("validate-only must tolerate unavailable secrets: %v", l)
	}
	_, l = compile(t, root, "bad.yaml", openflange.CompileOptions{Secrets: secrets})
	if e := find(l, errs.Param); e == nil || !strings.Contains(e.Message, "OTHER") {
		t.Errorf("want E_PARAM for the undeclared secret name, got %v", l)
	}
}

func TestPlanJSONShape(t *testing.T) {
	root := project(t, map[string]string{"pipeline.yaml": pl(`
nodes:
  lowercase:
    pipe: ./pipes/lowercase
    inputs: {text: inputs.email}
  split:
    pipe: ./pipes/splitter
    inputs: {in: {from: lowercase.outputs.text}}
    parameters: {label: x}
    outputs: {rejected: {discard: true}}
outputs:
  masked: {from: split.outputs.out}
  normalized: lowercase.outputs.text
`)})
	plan, l := compile(t, root, "pipeline.yaml", openflange.CompileOptions{})
	if len(l) > 0 {
		t.Fatal(l)
	}
	b, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Spec  string `json:"spec"`
		Order []string
		Nodes map[string]struct {
			Pipe, Adapter, Location string
			Parameters              map[string]any
			EnabledInputs           []string
			EnabledOutputs          []string
			DiscardedOutputs        []string
		}
		Edges []struct {
			From, To, MediaType string
			Conversion          *string
		}
		Warnings []any
	}
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec != "openflange.org/pipeline/v0.1" || strings.Join(got.Order, ",") != "lowercase,split" {
		t.Errorf("spec/order = %s %v", got.Spec, got.Order)
	}
	sp := got.Nodes["split"]
	if sp.Pipe != "./pipes/splitter" || sp.Location != "local-go" || sp.Adapter == "" ||
		strings.Join(sp.EnabledOutputs, ",") != "out,rejected" || strings.Join(sp.DiscardedOutputs, ",") != "rejected" ||
		sp.Parameters["label"] != "x" || sp.Parameters["mode"] != "a" {
		t.Errorf("split node = %+v", sp)
	}
	var edges []string
	for _, e := range got.Edges {
		if e.MediaType != stream.MediaNDJSON || e.Conversion != nil {
			t.Errorf("edge %+v", e)
		}
		edges = append(edges, e.From+">"+e.To)
	}
	sort.Strings(edges)
	want := "inputs.email>lowercase.inputs.text,lowercase.outputs.text>outputs.normalized,lowercase.outputs.text>split.inputs.in,split.outputs.out>outputs.masked"
	if strings.Join(edges, ",") != want {
		t.Errorf("edges = %v", edges)
	}
	if got.Warnings == nil {
		t.Error("warnings must be an array, not null")
	}

	schemaDir := filepath.Join("..", "..", "spec", "schemas")
	planSchema := filepath.Join(schemaDir, "plan-v0.1.schema.json")
	if _, err := os.Stat(planSchema); err != nil {
		t.Skipf("spec schemas not found at %s; skipping schema validation", schemaDir)
	}
	comp := jsonschema.NewCompiler()
	var id string
	for _, name := range []string{"error-v0.1.schema.json", "plan-v0.1.schema.json"} {
		f, err := os.Open(filepath.Join(schemaDir, name))
		if err != nil {
			t.Skipf("%s: %v", name, err)
		}
		doc, err := jsonschema.UnmarshalJSON(f)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		id = doc.(map[string]any)["$id"].(string)
		if err := comp.AddResource(id, doc); err != nil {
			t.Fatal(err)
		}
	}
	sch, err := comp.Compile(id)
	if err != nil {
		t.Fatal(err)
	}
	inst, err := jsonschema.UnmarshalJSON(strings.NewReader(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	if err := sch.Validate(inst); err != nil {
		t.Errorf("plan JSON violates plan-v0.1.schema.json: %v", err)
	}
}

func TestSinglePipeTargetAndDetect(t *testing.T) {
	root := project(t, nil)
	plan, l := compile(t, root, "pipes/lowercase", openflange.CompileOptions{})
	if len(l) > 0 {
		t.Fatal(l)
	}
	if len(plan.Nodes) != 1 || plan.Pipe == nil || plan.Pipe.ID != "lowercase" || plan.Input("text") == nil || plan.Output("text") == nil {
		t.Errorf("plan = %+v", plan)
	}
	if k, p, err := pipeline.Detect(filepath.Join(root, "pipes/lowercase")); err != nil || k != pipeline.TargetPipe || filepath.Base(p) != "OPENFLANGE.md" {
		t.Errorf("Detect dir = %v %v %v", k, p, err)
	}
	if _, _, err := pipeline.Detect(filepath.Join(root, "nope")); err == nil {
		t.Error("Detect of a missing path must fail")
	}
	// a std reference as the target
	eng := openflange.New()
	plan, err := eng.Compile(context.Background(), "std:limit", openflange.CompileOptions{Params: map[string]any{"count": int64(1)}})
	if err != nil {
		t.Fatal(err)
	}
	out := &stream.Collector{}
	if _, err := runner.Run(context.Background(), plan, runner.Options{
		Inputs: map[string]stream.Reader{"in": stream.FromItems(stream.String("a"), stream.String("b"))}, Outputs: map[string]stream.Writer{"out": out}}); err != nil {
		t.Fatal(err)
	}
	if len(out.Items()) != 1 {
		t.Errorf("limit emitted %v", out.Strings())
	}
	// disabling a required external output is refused; an optional one is fine
	if _, l := compile(t, root, "pipes/splitter", openflange.CompileOptions{Params: map[string]any{"label": "x"}, DisabledOutputs: []string{"rejected"}}); len(l) > 0 {
		t.Errorf("disabling an optional output: %v", l)
	}
	if _, l := compile(t, root, "pipes/splitter", openflange.CompileOptions{Params: map[string]any{"label": "x"}, DisabledOutputs: []string{"out"}}); len(l) == 0 {
		t.Error("disabling a required output must fail")
	}
}

func TestLocalReferenceCannotEscapeRoot(t *testing.T) {
	root := project(t, map[string]string{"sub/pipeline.yaml": pl("nodes:\n  a:\n    pipe: ../../outside\n    inputs: {text: {from: inputs.x}}\noutputs:\n  out: {from: a.outputs.text}\n")})
	_, l := compile(t, root, "sub/pipeline.yaml", openflange.CompileOptions{})
	if find(l, errs.Path) == nil && find(l, errs.Ref) == nil {
		t.Fatalf("want E_PATH or E_REF, got %v", l)
	}
}

// std:merge in concat mode reads its producers one after the other. Two
// producers that descend from one source deadlock once the stream exceeds
// the bounded buffers, so the compiler refuses the shape (std/v0.1 §5.3).
func TestConcatOverBranchesOfOneStreamIsRefused(t *testing.T) {
	merge := func(mode, a, b string) string {
		return "  both:\n    pipe: std:merge\n    inputs: {in: {from: [" + a + ", " + b + "]}}\n    parameters: {mode: " + mode + "}\noutputs:\n  out: {from: both.outputs.out}\n"
	}
	two := "nodes:\n  evens:\n    pipe: std:filter\n    inputs: {in: {from: inputs.x}}\n    parameters: {expr: 'item % 2 == 0'}\n" +
		"  odds:\n    pipe: std:filter\n    inputs: {in: {from: inputs.x}}\n    parameters: {expr: 'item % 2 == 1'}\n"
	split := "nodes:\n  src:\n    pipe: std:map\n    inputs: {in: {from: inputs.x}}\n    parameters: {expr: 'item'}\n" +
		"  evens:\n    pipe: std:filter\n    inputs: {in: {from: src.outputs.out}}\n    parameters: {expr: 'item % 2 == 0'}\n"
	root := project(t, map[string]string{
		"broadcast-input.yaml": pl(two + merge("concat", "evens.outputs.out", "odds.outputs.out")),
		"broadcast-node.yaml":  pl(split + merge("concat", "evens.outputs.out", "src.outputs.out")),
		"two-outputs.yaml":     pl("nodes:\n  f:\n    pipe: std:filter\n    inputs: {in: {from: inputs.x}}\n    parameters: {expr: 'item > 0'}\n" + merge("concat", "f.outputs.out", "f.outputs.rejected")),
		"interleave.yaml":      pl(two + merge("interleave", "evens.outputs.out", "odds.outputs.out")),
		"independent.yaml": pl("nodes:\n  a:\n    pipe: std:filter\n    inputs: {in: {from: inputs.x}}\n    parameters: {expr: 'item > 0'}\n" +
			merge("concat", "a.outputs.out", "inputs.y")),
	})
	for file, source := range map[string]string{"broadcast-input.yaml": "pipeline input `x`", "broadcast-node.yaml": "pipeline input `x`", "two-outputs.yaml": "node `f`"} {
		_, l := compile(t, root, file, openflange.CompileOptions{})
		e := find(l, errs.Unsupported)
		if e == nil || len(l) != 1 || e.Node != "both" || !strings.Contains(e.Message, "both descend from "+source) || !strings.Contains(e.Hint, "mode: interleave") || e.Line == 0 {
			t.Errorf("%s: want one E_UNSUPPORTED naming %s, got %v", file, source, l)
		}
	}
	for _, file := range []string{"interleave.yaml", "independent.yaml"} {
		if _, l := compile(t, root, file, openflange.CompileOptions{}); len(l) != 0 {
			t.Errorf("%s: %v", file, l)
		}
	}
}
