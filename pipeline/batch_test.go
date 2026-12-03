package pipeline_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
)

const batchStarMD = `
id: mask-email
batch: {maxItems: 100, maxWaitMs: 1000}
inputs:
  in: {}
outputs:
  out: {}
implementation: {type: script, language: starlark, path: m.star}
`

const batchExecMD = `
id: bulk
batch: {maxItems: 5000, maxWaitMs: 200, delivery: file}
inputs:
  in: {}
outputs:
  out: {}
implementation: {type: executable, command: ["./run.sh"]}
permissions: {subprocess: true}
`

func batchProject(t *testing.T, pipelineYAML string) string {
	return project(t, map[string]string{
		"pipes/mask/OPENFLANGE.md": md(batchStarMD),
		"pipes/mask/m.star":        "def process_batch(items, params):\n    return items\n",
		"pipes/bulk/OPENFLANGE.md": md(batchExecMD),
		"pipes/bulk/run.sh":        "#!/bin/sh\ncat\n",
		"pipeline.yaml":            pl(pipelineYAML),
	})
}

func node(batch string) string {
	return "nodes:\n  mask:\n    pipe: ./pipes/mask\n    inputs: {in: inputs.in}\n" + batch + "outputs:\n  out: mask.outputs.out\n"
}

func TestNodeBatchSettings(t *testing.T) {
	// no override: the declared settings are the effective ones
	plan, l := compile(t, batchProject(t, node("")), "pipeline.yaml", openflange.CompileOptions{})
	if len(l) != 0 || plan.Nodes[0].Batch == nil || *plan.Nodes[0].Batch != (manifest.Batch{MaxItems: 100, MaxWaitMs: 1000}) {
		t.Fatalf("declared: %+v %v", plan, l)
	}
	// tightening, one key or both; equal values are allowed
	for override, want := range map[string]manifest.Batch{
		"    batch: {maxItems: 16}\n":                   {MaxItems: 16, MaxWaitMs: 1000},
		"    batch: {maxWaitMs: 0}\n":                   {MaxItems: 100, MaxWaitMs: 0},
		"    batch: {maxItems: 1, maxWaitMs: 5}\n":      {MaxItems: 1, MaxWaitMs: 5},
		"    batch: {maxItems: 100, maxWaitMs: 1000}\n": {MaxItems: 100, MaxWaitMs: 1000},
	} {
		plan, l := compile(t, batchProject(t, node(override)), "pipeline.yaml", openflange.CompileOptions{})
		if len(l) != 0 || *plan.Nodes[0].Batch != want {
			t.Errorf("%s→ %+v %v", override, plan, l)
		}
	}
	// the plan document shows the effective settings per node
	plan, _ = compile(t, batchProject(t, node("    batch: {maxItems: 16}\n")), "pipeline.yaml", openflange.CompileOptions{})
	raw, err := json.Marshal(plan)
	if err != nil || !strings.Contains(string(raw), `"batch":{"maxItems":16,"maxWaitMs":1000}`) {
		t.Errorf("plan JSON: %s %v", raw, err)
	}
}

func TestNodeBatchErrors(t *testing.T) {
	cases := []struct {
		name, yaml string
		code       errs.Code
		msg, hint  string
	}{
		{"loosen maxItems", node("    batch: {maxItems: 101}\n"), errs.Param, "batch.maxItems 101 is larger than the 100", "a node may only tighten batch settings: mask-email declares maxItems 100"},
		{"loosen maxWaitMs", node("    batch: {maxWaitMs: 1001}\n"), errs.Param, "batch.maxWaitMs 1001 is larger", "a node may only tighten batch settings: mask-email declares maxWaitMs 1000"},
		{"non-batch pipe", "nodes:\n  n:\n    pipe: ./pipes/num\n    inputs: {in: inputs.in}\n    batch: {maxItems: 5}\noutputs:\n  out: n.outputs.out\n", errs.Param, "does not declare batch mode", ""},
		{"std pipe", "nodes:\n  n:\n    pipe: std:skip\n    inputs: {in: inputs.in}\n    parameters: {count: 1}\n    batch: {maxItems: 5}\noutputs:\n  out: n.outputs.out\n", errs.Param, "does not declare batch mode", ""},
		{"empty", node("    batch: {}\n"), errs.Manifest, "", ""},
		{"zero", node("    batch: {maxItems: 0}\n"), errs.Manifest, "maxItems must be between", ""},
		{"delivery is not a node setting", node("    batch: {delivery: file}\n"), errs.Manifest, "delivery", ""},
		{"binding", node("    batch: {maxItems: parameters.n}\n"), errs.Manifest, "maxItems must be an integer", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, l := compile(t, batchProject(t, c.yaml), "pipeline.yaml", openflange.CompileOptions{})
			e := find(l, c.code)
			if e == nil {
				t.Fatalf("want %s, got %v", c.code, l)
			}
			if !strings.Contains(e.Error(), c.msg) || !strings.Contains(e.Hint, c.hint) {
				t.Errorf("message %q hint %q", e.Error(), e.Hint)
			}
		})
	}
}

// A target-level override (CompileOptions.Batch: `run`, portable tests)
// follows the same rule for a single pipe.
func TestTargetBatchOverride(t *testing.T) {
	root := batchProject(t, node(""))
	p := func(i int) *int { return &i }
	plan, l := compile(t, root, "pipes/mask", openflange.CompileOptions{Batch: &manifest.BatchOverride{MaxItems: p(3)}})
	if len(l) != 0 || plan.Nodes[0].Batch.MaxItems != 3 {
		t.Fatalf("%+v %v", plan, l)
	}
	if _, l = compile(t, root, "pipes/mask", openflange.CompileOptions{Batch: &manifest.BatchOverride{MaxItems: p(1000)}}); find(l, errs.Param) == nil {
		t.Errorf("loosening target override: %v", l)
	}
	if _, l = compile(t, root, "pipes/num", openflange.CompileOptions{Batch: &manifest.BatchOverride{MaxItems: p(3)}}); find(l, errs.Param) == nil {
		t.Errorf("override on a non-batch pipe: %v", l)
	}
	if _, l = compile(t, root, "pipeline.yaml", openflange.CompileOptions{Batch: &manifest.BatchOverride{MaxItems: p(3)}}); find(l, errs.Param) == nil {
		t.Errorf("override on a pipeline file: %v", l)
	}
	// an executable keeps its delivery mode; a node cannot change it
	plan, l = compile(t, root, "pipes/bulk", openflange.CompileOptions{Trusted: true, Batch: &manifest.BatchOverride{MaxItems: p(10)}})
	if len(l) != 0 || *plan.Nodes[0].Batch != (manifest.Batch{MaxItems: 10, MaxWaitMs: 200, Delivery: manifest.DeliveryFile}) {
		t.Fatalf("%+v %v", plan, l)
	}
}

// Settings addressed to nodes from the command line (`run --batch node=…`)
// are applied after the node's own `batch` and may only tighten.
func TestCommandLineNodeBatch(t *testing.T) {
	p := func(i int) *int { return &i }
	nb := func(node string, o manifest.BatchOverride) openflange.CompileOptions {
		return openflange.CompileOptions{NodeBatch: map[string]*manifest.BatchOverride{node: &o}}
	}
	root := batchProject(t, node("    batch: {maxItems: 16}\n"))
	plan, l := compile(t, root, "pipeline.yaml", nb("mask", manifest.BatchOverride{MaxItems: p(4), MaxWaitMs: p(10)}))
	if len(l) != 0 || *plan.Nodes[0].Batch != (manifest.Batch{MaxItems: 4, MaxWaitMs: 10}) {
		t.Fatalf("%+v %v", plan, l)
	}
	// above what the node sets, although below what the pipe declares
	_, l = compile(t, root, "pipeline.yaml", nb("mask", manifest.BatchOverride{MaxItems: p(50)}))
	if e := find(l, errs.Param); e == nil || !strings.Contains(e.Message, `--batch mask: batch.maxItems 50 is larger than the 16 that node "mask" sets`) ||
		!strings.Contains(e.Hint, "a node may only tighten batch settings") {
		t.Errorf("loosening the node's setting: %v", l)
	}
	// above what the pipe declares: the existing hint
	_, l = compile(t, batchProject(t, node("")), "pipeline.yaml", nb("mask", manifest.BatchOverride{MaxWaitMs: p(5000)}))
	if e := find(l, errs.Param); e == nil || e.Hint != "a node may only tighten batch settings: mask-email declares maxWaitMs 1000" {
		t.Errorf("loosening the declaration: %v", l)
	}
	// unknown node, and a node that is not in batch mode
	_, l = compile(t, root, "pipeline.yaml", nb("maks", manifest.BatchOverride{MaxItems: p(1)}))
	if e := find(l, errs.Param); e == nil || !strings.Contains(e.Message, `no node "maks"`) || !strings.Contains(e.Hint, `"mask"`) {
		t.Errorf("unknown node: %v", l)
	}
	plain := batchProject(t, "nodes:\n  n:\n    pipe: ./pipes/num\n    inputs: {in: inputs.in}\noutputs:\n  out: n.outputs.out\n")
	_, l = compile(t, plain, "pipeline.yaml", nb("n", manifest.BatchOverride{MaxItems: p(1)}))
	if e := find(l, errs.Param); e == nil || !strings.Contains(e.Message, "does not declare batch mode") {
		t.Errorf("node without batch mode: %v", l)
	}
	// a pipe target answers to its own node id as well as to `.`
	plan, l = compile(t, root, "pipes/mask", nb("mask-email", manifest.BatchOverride{MaxItems: p(2)}))
	if len(l) != 0 || plan.Nodes[0].Batch.MaxItems != 2 {
		t.Errorf("pipe target by node id: %+v %v", plan, l)
	}
}

// plainAdapter runs executables but knows nothing about batch mode;
// refusingAdapter knows the interface and says no.
type plainAdapter struct{ ran *bool }

func (plainAdapter) Name() string { return "plain" }
func (plainAdapter) Supports(im *manifest.Implementation) bool {
	return im.Type == manifest.ImplExecutable
}
func (plainAdapter) Location(*manifest.Implementation) adapter.Location { return adapter.Subprocess }
func (plainAdapter) Capabilities() []adapter.Capability                 { return nil }
func (plainAdapter) Check(context.Context, *adapter.Node) error         { return nil }
func (a plainAdapter) Run(context.Context, *adapter.Node, *adapter.IO) error {
	*a.ran = true
	return nil
}

type refusingAdapter struct{ plainAdapter }

func (refusingAdapter) SupportsBatch(*manifest.Implementation) bool { return false }

// A pipe that declares batch mode is refused with E_UNSUPPORTED before
// anything runs when its adapter does not implement adapter.BatchAdapter, or
// implements it and reports false: a batch pipe is never run unbatched.
func TestBatchNeedsABatchAdapter(t *testing.T) {
	root := batchProject(t, "nodes:\n  bulk:\n    pipe: ./pipes/bulk\n    inputs: {in: inputs.in}\n    grants: {subprocess: true}\noutputs:\n  out: bulk.outputs.out\n")
	for name, mk := range map[string]func(ran *bool) adapter.Adapter{
		"no BatchAdapter":        func(ran *bool) adapter.Adapter { return plainAdapter{ran} },
		"SupportsBatch is false": func(ran *bool) adapter.Adapter { return refusingAdapter{plainAdapter{ran}} },
	} {
		for _, target := range []string{"pipeline.yaml", "pipes/bulk"} {
			t.Run(name+"/"+target, func(t *testing.T) {
				ran := false
				eng := openflange.New()
				eng.Registry.Register(mk(&ran)) // registered last: it takes the executable type over
				eng.Resolver = &pipeline.BasicResolver{Registry: eng.Registry, Root: root}
				plan, err := eng.Compile(context.Background(), root+"/"+target, openflange.CompileOptions{Trusted: true})
				e := find(errs.Flatten(err, errs.Manifest), errs.Unsupported)
				if plan != nil || e == nil {
					t.Fatalf("plan %v, err %v", plan, err)
				}
				if !strings.Contains(e.Message, "pipe bulk declares batch mode, which this runner does not support for implementation type \"executable\"") ||
					!strings.Contains(e.Hint, "openflange version --capabilities") || e.Node != "bulk" {
					t.Errorf("message %q, hint %q, node %q", e.Message, e.Hint, e.Node)
				}
				if ran {
					t.Error("the pipe was run")
				}
				// the same pipe without `batch` compiles under that adapter
				if _, err := eng.Compile(context.Background(), root+"/pipes/shell", openflange.CompileOptions{Trusted: true}); err != nil {
					t.Errorf("a pipe without batch mode: %v", err)
				}
			})
		}
	}
}
