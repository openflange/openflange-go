package pipeline_test

import (
	"encoding/json"
	"strings"
	"testing"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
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
