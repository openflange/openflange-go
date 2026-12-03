package composite_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/composite"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func md(front string) string {
	return "---\nspec: openflange.org/pipe/v0.1\nversion: 0.1.0\n" + strings.TrimLeft(front, "\n") + "---\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n"
}

func pl(s string) string { return "spec: openflange.org/pipeline/v0.1\n" + strings.TrimLeft(s, "\n") }

func project(t *testing.T, files map[string]string) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for name, content := range files {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// A router with a required `out` and an optional `odd` output; an odd item
// fails the run when `odd` is not connected.
const routerMD = `
id: router
inputs:
  item: {}
outputs:
  out: {}
  odd: {required: false}
implementation: {type: script, language: starlark, path: route.star}
`

const routerStar = `
def process(item, params):
    if type(item) == "string":
        fail("strings are not supported")
    if item % 2:
        emit("odd", item)
    else:
        emit("out", item)
`

// inner wraps the router and forwards both outputs; outer wraps inner twice
// deep and adds a std node.
var files = map[string]string{
	"router/OPENFLANGE.md": md(routerMD),
	"router/route.star":    routerStar,
	"inner/OPENFLANGE.md":  md("id: inner\ninputs:\n  in: {}\noutputs:\n  out: {}\n  odd: {required: false}\nimplementation: {type: pipeline, path: pipeline.yaml}\n"),
	"inner/pipeline.yaml": pl(`
nodes:
  route:
    pipe: ../router
    inputs: {item: {from: inputs.in}}
outputs:
  out: {from: route.outputs.out}
  odd: {from: route.outputs.odd}
`),
	"outer/OPENFLANGE.md": md("id: outer\ninputs:\n  in: {}\noutputs:\n  out: {}\n  odd: {required: false}\nparameters:\n  factor: {type: integer, default: 10}\nimplementation: {type: pipeline, path: pipeline.yaml}\n"),
	"outer/pipeline.yaml": pl(`
nodes:
  scale:
    pipe: std:map
    inputs: {in: {from: inputs.in}}
    parameters: {expr: {$expr: '"item * " + str(params["factor"]) + " if type(item) == \"int\" else item"'}}
  nested:
    pipe: ../inner
    inputs: {in: {from: scale.outputs.out}}
outputs:
  out: {from: nested.outputs.out}
  odd: {from: nested.outputs.odd}
`),
}

type result struct {
	outs map[string][]string
	rep  *runner.Report
	err  error
}

func run(t *testing.T, target string, o openflange.CompileOptions, in ...stream.Item) (*pipeline.Plan, result) {
	t.Helper()
	root := project(t, files)
	eng := openflange.New()
	eng.Resolver = &pipeline.BasicResolver{Registry: eng.Registry, Root: root}
	plan, err := eng.Compile(context.Background(), filepath.Join(root, target), o)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	cols := map[string]*stream.Collector{}
	outs := map[string]stream.Writer{}
	for _, p := range plan.Outputs {
		if p.Enabled {
			cols[p.Name] = &stream.Collector{}
			outs[p.Name] = cols[p.Name]
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	rep, err := eng.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": stream.FromItems(in...)}, Outputs: outs})
	res := result{outs: map[string][]string{}, rep: rep, err: err}
	for name, c := range cols {
		res.outs[name] = c.Strings()
	}
	return plan, res
}

func ints(n ...int) []stream.Item {
	out := make([]stream.Item, len(n))
	for i, v := range n {
		out[i] = stream.MustMarshal(v)
	}
	return out
}

func TestNestedCompositeRuns(t *testing.T) {
	plan, res := run(t, "outer", openflange.CompileOptions{Params: map[string]any{"factor": int64(3)}}, ints(1, 2, 3, 4)...)
	if res.err != nil {
		t.Fatal(res.err)
	}
	if got := strings.Join(res.outs["out"], ","); got != "6,12" {
		t.Errorf("out = %s", got)
	}
	if got := strings.Join(res.outs["odd"], ","); got != "3,9" {
		t.Errorf("odd = %s", got)
	}
	// the composite target is unwrapped: its nodes are the top level of the plan
	nested := plan.Node("nested")
	if nested == nil || nested.Adapter != "composite" || nested.Sub == nil || nested.Sub.Node("route") == nil || nested.Location != adapter.LocalGo {
		t.Fatalf("nested node = %+v", nested)
	}
	// nested nodes are reported under their path and share the run
	for id, in := range map[string]int64{"scale": 4, "nested": 4, "nested/route": 4} {
		n := res.rep.Nodes[id]
		if n == nil || n.State != runner.Completed {
			t.Fatalf("node %s: %+v (have %v)", id, n, keys(res.rep.Nodes))
		}
		var got int64
		for _, p := range n.Ports.Inputs {
			got += p.Records
		}
		if got != in {
			t.Errorf("node %s consumed %d records, want %d", id, got, in)
		}
	}
	if r := res.rep.Nodes["nested/route"].Ports.Outputs; r["out"].Records != 2 || r["odd"].Records != 2 {
		t.Errorf("nested route outputs = %+v %+v", r["out"], r["odd"])
	}
}

func keys(m map[string]*runner.NodeReport) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestEnablementPropagatesInwards(t *testing.T) {
	// with the composite's optional output disconnected, the inner pipe's
	// `odd` output is disabled too: the router's emit fails the run
	plan, res := run(t, "outer", openflange.CompileOptions{DisabledOutputs: []string{"odd"}}, ints(2, 4)...)
	if res.err != nil {
		t.Fatal(res.err)
	}
	if got := strings.Join(res.outs["out"], ","); got != "20,40" {
		t.Errorf("out = %s", got)
	}
	if p := plan.Node("nested").Outputs["odd"]; p.Enabled {
		t.Errorf("composite node's odd output should be disabled: %+v", p)
	}
	if p := plan.Node("nested").Sub.Node("route").Outputs["odd"]; p.Enabled {
		t.Errorf("inner route.odd should be disabled: %+v", p)
	}
	if pr := res.rep.Nodes["nested/route"].Ports.Outputs["odd"]; pr == nil || pr.State != runner.PortDisconnected {
		b, _ := json.Marshal(res.rep.Nodes["nested/route"])
		t.Errorf("inner odd port = %+v (%s)", pr, b)
	}

	_, res = run(t, "outer", openflange.CompileOptions{DisabledOutputs: []string{"odd"}, Params: map[string]any{"factor": int64(1)}}, ints(2, 3)...)
	if res.err == nil {
		t.Fatal("an odd item with `odd` disconnected must fail the run")
	}
	e := errs.As(res.err, errs.Manifest)
	if e.Code != errs.Runtime || e.Node != "nested/route" || e.Port != "odd" {
		t.Errorf("want E_RUNTIME at nested/route port odd, got %+v", e)
	}
}

func TestNestedFailureFailsParent(t *testing.T) {
	_, res := run(t, "outer", openflange.CompileOptions{}, append(ints(2), stream.String("x"))...)
	if res.err == nil {
		t.Fatal("the run must fail")
	}
	e := errs.As(res.err, errs.Manifest)
	if e.Code != errs.Runtime || e.Node != "nested/route" || !strings.Contains(e.Message, "strings are not supported") {
		t.Fatalf("want E_RUNTIME from nested/route, got %+v", e)
	}
	if res.rep.State != runner.Failed {
		t.Errorf("run state = %s", res.rep.State)
	}
	if st := res.rep.Nodes["nested/route"].State; st != runner.Failed {
		t.Errorf("nested/route state = %s", st)
	}
	if st := res.rep.Nodes["nested"].State; st != runner.Failed {
		t.Errorf("the composite node must be failed when a nested node fails, got %s", st)
	}
	if res.rep.Error == nil || res.rep.Error.Node != "nested/route" {
		t.Errorf("report error = %+v", res.rep.Error)
	}
}

func TestLargeStreamThroughComposite(t *testing.T) {
	var in []stream.Item
	for i := 0; i < 100_000; i++ {
		in = append(in, stream.MustMarshal(i*2))
	}
	_, res := run(t, "outer", openflange.CompileOptions{Params: map[string]any{"factor": int64(1)}}, in...)
	if res.err != nil {
		t.Fatal(res.err)
	}
	if n := len(res.outs["out"]); n != 100_000 || res.outs["out"][99_999] != "199998" {
		t.Errorf("out: %d items, last %s", n, res.outs["out"][n-1])
	}
}

func TestAdapterDirectly(t *testing.T) {
	a := composite.New()
	if a.Name() != "composite" || !a.Supports(&manifest.Implementation{Type: manifest.ImplPipeline}) || a.Supports(&manifest.Implementation{Type: manifest.ImplExpression}) {
		t.Error("Name/Supports")
	}
	if caps := a.Capabilities(); len(caps) != 1 || !caps[0].Available || caps[0].Type != manifest.ImplPipeline {
		t.Errorf("capabilities = %+v", caps)
	}
	n := &adapter.Node{ID: "c", Manifest: &manifest.Manifest{ID: "c"}}
	if err := a.Check(context.Background(), n); errs.CodeOf(err) != errs.Manifest {
		t.Errorf("Check without a nested plan: %v", err)
	}
	// without a runner host there is nothing to execute the nested plan
	err := a.Run(context.Background(), n, adapter.NewIO("c", nil, nil))
	if errs.CodeOf(err) != errs.Unsupported {
		t.Errorf("Run without a host: %v", err)
	}
}
