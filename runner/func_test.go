package runner_test

import (
	"context"
	"fmt"
	"testing"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/std"
	"github.com/openflange/openflange-go/stream"
)

type planT = pipeline.Plan

func loadManifest(t testing.TB, path string) *manifest.Manifest {
	t.Helper()
	m, err := manifest.Load(path, manifest.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestFuncCallsFunctionLikePipe(t *testing.T) {
	eng := openflange.New()
	f, err := eng.NewFunc(context.Background(), loadManifest(t, "../examples/email/pipes/lowercase/OPENFLANGE.md"), nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		in := fmt.Sprintf("User%d@Example.COM", i)
		out, err := f.Call(context.Background(), stream.String(in))
		if err != nil {
			t.Fatal(err)
		}
		if want := fmt.Sprintf(`"user%d@example.com"`, i); out.String() != want {
			t.Fatalf("call %d: got %s want %s", i, out, want)
		}
	}
	if err := f.Close(); err != nil {
		t.Errorf("close: %v", err)
	}
	if _, err := f.Call(context.Background(), stream.String("x")); err == nil {
		t.Error("call after Close must fail")
	}
}

func TestFuncStdMapWithParams(t *testing.T) {
	eng := openflange.New()
	m, err := std.Manifest("map")
	if err != nil {
		t.Fatal(err)
	}
	f, err := eng.NewFunc(context.Background(), m, map[string]any{"expr": `item["a"] + params_n if False else item["a"] * 2`})
	if err == nil {
		// the expression references an unknown name: it must be rejected at compile time
		f.Close()
		t.Fatal("unknown identifier accepted")
	}
	f, err = eng.NewFunc(context.Background(), m, map[string]any{"expr": `item["a"] * 2`})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	out, err := f.Call(context.Background(), stream.Raw([]byte(`{"a":123456789012345678901234567890}`)))
	if err != nil || out.String() != "246913578024691357802469135780" {
		t.Errorf("got %s, %v", out, err)
	}
	// a failing call reports the error and the function stays failed
	if _, err := f.Call(context.Background(), stream.Raw([]byte(`{"b":1}`))); errs.CodeOf(err) != errs.Runtime {
		t.Errorf("want E_RUNTIME, got %v", err)
	}
}

func TestFuncRefusesUnsuitablePipes(t *testing.T) {
	eng := openflange.New()
	ctx := context.Background()
	// not one-to-one
	if _, err := eng.NewFunc(ctx, loadManifest(t, "../examples/email/pipes/mask-email/OPENFLANGE.md"), nil); errs.CodeOf(err) != errs.Unsupported {
		t.Errorf("mask-email is not function-like: %v", err)
	}
	// function-like on paper but needs a subprocess
	m, err := manifest.Parse([]byte(`---
spec: openflange.org/pipe/v0.1
id: shell-upper
version: 0.1.0
cardinality: one-to-one
deterministic: true
inputs:
  in: {kind: records}
outputs:
  out: {kind: records}
implementation: {type: executable, command: [tr, a-z, A-Z]}
permissions: {subprocess: true}
---
# Upper
`+attribution), manifest.ParseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.NewFunc(ctx, m, nil); errs.CodeOf(err) != errs.Permission {
		t.Errorf("a pipe needing permissions must be refused: %v", err)
	}
	// bad parameters are rejected up front
	sm, _ := std.Manifest("select")
	if _, err := eng.NewFunc(ctx, sm, map[string]any{"fields": "not-a-list"}); errs.CodeOf(err) != errs.Param {
		t.Errorf("want E_PARAM, got %v", err)
	}
}

func TestFuncCancelledContext(t *testing.T) {
	eng := openflange.New()
	f, err := eng.NewFunc(context.Background(), loadManifest(t, "../examples/email/pipes/lowercase/OPENFLANGE.md"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := f.Call(ctx, stream.String("A")); err == nil {
		t.Error("cancelled call must fail")
	}
}
