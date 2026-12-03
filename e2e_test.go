package openflange_test

import (
	"context"
	"testing"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/pipetest"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

func TestEmailFixtureEndToEnd(t *testing.T) {
	eng := openflange.New()
	ctx := context.Background()
	plan, err := eng.Compile(ctx, "./examples/email/normalize-and-mask-email", openflange.CompileOptions{})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	out := &stream.Collector{}
	rep, err := eng.Run(ctx, plan, runner.Options{
		Inputs:  map[string]stream.Reader{"email": stream.FromItems(stream.String("Alice@Example.COM"), stream.String("Ünïcödé@example.com"), stream.String("AB@x.io"))},
		Outputs: map[string]stream.Writer{"email": out},
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	got := out.Strings()
	want := []string{`"a***e@example.com"`, `"ü*****é@example.com"`, `"**@x.io"`}
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("item %d: got %s want %s", i, got[i], want[i])
		}
	}
	if rep.State != runner.Completed || rep.Nodes["mask"].Ports.Outputs["email"].Records != 3 {
		t.Errorf("unexpected report: %+v", rep.Nodes["mask"])
	}
}

func TestBranchingBroadcast(t *testing.T) {
	eng := openflange.New()
	ctx := context.Background()
	plan, err := eng.Compile(ctx, "./examples/email/normalize-and-mask-email-branching", openflange.CompileOptions{})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	masked, norm, rej := &stream.Collector{}, &stream.Collector{}, &stream.Collector{}
	rep, err := eng.Run(ctx, plan, runner.Options{
		Inputs:  map[string]stream.Reader{"email": stream.FromItems(stream.String("Alice@Example.COM"), stream.String("nope"))},
		Outputs: map[string]stream.Writer{"masked": masked, "normalized": norm, "rejected": rej},
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if g := masked.Strings(); len(g) != 1 || g[0] != `"a***e@example.com"` {
		t.Errorf("masked: %v", g)
	}
	if g := norm.Strings(); len(g) != 2 || g[0] != `"alice@example.com"` {
		t.Errorf("normalized: %v", g)
	}
	if g := rej.Strings(); len(g) != 1 || g[0] != `{"value":"nope","reason":"expected exactly one @"}` {
		t.Errorf("rejected: %v", g)
	}
	if n := rep.Nodes["lowercase"].Ports.Outputs["text"].Records; n != 2 {
		t.Errorf("lowercase ran more than once? records=%d", n)
	}
}

// TestExamples runs the portable tests of the examples that need nothing but
// this module. The examples that need other tools or a running server (R,
// DuckDB, Python, npm, …) are run by examples/examples_test.go, which skips
// what the machine lacks.
func TestExamples(t *testing.T) {
	eng := openflange.New()
	total := 0
	for _, dir := range []string{"examples/email", "examples/starlark-transform"} {
		sum, err := pipetest.Run(context.Background(), dir, pipetest.Options{Registry: eng.Registry, Resolver: eng.Resolver, EvalExpr: openflange.EvalExpr})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range sum.Results {
			if !r.Passed {
				for _, f := range r.Failures {
					t.Errorf("%s › %s: [%s] %s\n%s", r.File, r.Name, f.Port, f.Message, f.Diff)
				}
			}
		}
		total += len(sum.Results)
	}
	if total == 0 {
		t.Fatal("no example tests found")
	}
	t.Logf("%d example tests", total)
}
