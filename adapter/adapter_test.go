package adapter_test

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

const front = `---
spec: openflange.org/pipe/v0.1
id: echo
version: 0.1.0
inputs:
  in: {}
outputs:
  out: {}
parameters:
  path: {type: string}
implementation: {type: builtin, name: "NAME"}
---
Implements the [OpenFlange](https://openflange.org/) specification.
`

func echoManifest(t *testing.T, name string) *manifest.Manifest {
	t.Helper()
	m, err := manifest.Parse([]byte(strings.Replace(front, "NAME", name, 1)), manifest.ParseOptions{File: "echo/OPENFLANGE.md"})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func echo(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	_, err := stream.Copy(ctx, nio.Out("out"), nio.In("in"))
	return err
}

type fakeAdapter struct{ lang string }

func (f fakeAdapter) Name() string { return "fake-" + f.lang }
func (f fakeAdapter) Supports(im *manifest.Implementation) bool {
	return im.Type == manifest.ImplScript && im.Language == f.lang
}
func (fakeAdapter) Location(*manifest.Implementation) adapter.Location { return adapter.Subprocess }
func (f fakeAdapter) Capabilities() []adapter.Capability {
	return []adapter.Capability{{Adapter: f.Name(), Type: manifest.ImplScript, Language: f.lang, Location: adapter.Subprocess, Available: true}}
}
func (fakeAdapter) Check(context.Context, *adapter.Node) error            { return nil }
func (fakeAdapter) Run(context.Context, *adapter.Node, *adapter.IO) error { return nil }

func TestRegistryBuiltins(t *testing.T) {
	reg := adapter.NewRegistry()
	m := echoManifest(t, "builtin:test/echo")
	checked := 0
	b := &adapter.Builtin{Name: "builtin:test/echo", Manifest: m, Run: echo,
		Check: func(context.Context, *adapter.Node) error { checked++; return nil },
		Permissions: func(p adapter.Params, baseDir string) manifest.Permissions {
			return manifest.Permissions{Filesystem: manifest.Filesystem{Read: []string{baseDir + "/" + p.String("path")}}}
		}}
	if err := reg.RegisterBuiltin(b); err != nil {
		t.Fatal(err)
	}
	if err := reg.RegisterBuiltin(b); err != nil { // re-registering replaces the entry
		t.Errorf("re-registration: %v", err)
	}
	if err := reg.RegisterBuiltin(&adapter.Builtin{Name: "test:echo", Manifest: m, Run: echo}); err == nil {
		t.Error("a builtin name without the std: or builtin: prefix must be refused")
	}
	if err := reg.RegisterBuiltin(&adapter.Builtin{Name: "builtin:test/other", Manifest: m, Run: echo}); err == nil {
		t.Error("a manifest naming another builtin must be refused")
	}
	if err := reg.RegisterBuiltin(&adapter.Builtin{Name: "builtin:test/echo2", Manifest: echoManifest(t, "builtin:test/echo2")}); err == nil {
		t.Error("a builtin without Run must be refused")
	}
	if got, ok := reg.Builtin("builtin:test/echo"); !ok || got != b {
		t.Error("Builtin lookup failed")
	}
	if _, ok := reg.Builtin("builtin:test/nope"); ok {
		t.Error("unknown builtin found")
	}
	if names := reg.BuiltinNames("builtin:"); len(names) != 1 || names[0] != "builtin:test/echo" {
		t.Errorf("BuiltinNames = %v", names)
	}
	if names := reg.BuiltinNames("std:"); len(names) != 0 {
		t.Errorf("BuiltinNames(std:) = %v", names)
	}

	ad, err := reg.Lookup(&m.Implementation)
	if err != nil {
		t.Fatal(err)
	}
	if ad.Location(&m.Implementation) != adapter.LocalGo {
		t.Errorf("builtin location = %s", ad.Location(&m.Implementation))
	}
	node := &adapter.Node{ID: "n", Manifest: m, Params: adapter.Params{"path": "x.ndjson"}}
	if err := ad.Check(context.Background(), node); err != nil || checked != 1 {
		t.Errorf("Check: %v (called %d times)", err, checked)
	}
	out := &stream.Collector{}
	nio := adapter.NewIO("n", map[string][]stream.Reader{"in": {stream.FromItems(stream.String("a"), stream.String("b"))}}, map[string]stream.Writer{"out": out})
	if err := ad.Run(context.Background(), node, nio); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(out.Strings(), ","); got != `"a","b"` {
		t.Errorf("out = %s", got)
	}
	pd, ok := ad.(adapter.PermissionDeriver)
	if !ok {
		t.Fatal("the builtin adapter must derive permissions")
	}
	if p := pd.DerivedPermissions(m, node.Params, "/base"); len(p.Filesystem.Read) != 1 || p.Filesystem.Read[0] != "/base/x.ndjson" {
		t.Errorf("derived permissions = %+v", p)
	}

	// unknown builtin / implementation type
	_, err = reg.Lookup(&manifest.Implementation{Type: manifest.ImplBuiltin, Name: "builtin:test/nope"})
	if errs.CodeOf(err) != errs.Unsupported || !strings.Contains(err.Error(), "builtin:test/nope") {
		t.Errorf("unknown builtin: %v", err)
	}
	_, err = reg.Lookup(&manifest.Implementation{Type: manifest.ImplScript, Language: "cobol"})
	if errs.CodeOf(err) != errs.Unsupported || !strings.Contains(err.Error(), "cobol") {
		t.Errorf("unknown language: %v", err)
	}
}

func TestRegistryUnavailableBuiltin(t *testing.T) {
	reg := adapter.NewRegistry()
	m := echoManifest(t, "std:echo")
	if err := reg.RegisterBuiltin(&adapter.Builtin{Name: "std:echo", Manifest: m, Run: echo, Unavailable: "built without the frobnicator"}); err != nil {
		t.Fatal(err)
	}
	ad, err := reg.Lookup(&m.Implementation)
	if err != nil {
		t.Fatal(err)
	}
	err = ad.Check(context.Background(), &adapter.Node{ID: "n", Manifest: m})
	if errs.CodeOf(err) != errs.Unsupported || !strings.Contains(err.Error(), "frobnicator") {
		t.Errorf("want E_UNSUPPORTED with the reason, got %v", err)
	}
}

func TestRegistryAdaptersAndCapabilities(t *testing.T) {
	reg := adapter.NewRegistry()
	reg.Register(fakeAdapter{"cobol"})
	reg.Register(fakeAdapter{"fortran"})
	if err := reg.RegisterBuiltin(&adapter.Builtin{Name: "std:echo", Manifest: echoManifest(t, "std:echo"), Run: echo}); err != nil {
		t.Fatal(err)
	}
	reg.SetFeature("windows", true)
	reg.SetFeature("arrow", false)
	reg.SetReference("npm", true)
	if !reg.HasFeature("windows") || reg.HasFeature("arrow") || reg.HasFeature("unknown") {
		t.Error("HasFeature")
	}
	ad, err := reg.Lookup(&manifest.Implementation{Type: manifest.ImplScript, Language: "fortran"})
	if err != nil || ad.Name() != "fake-fortran" {
		t.Fatalf("Lookup = %v, %v", ad, err)
	}
	caps := reg.Capabilities()
	if len(caps.Specs) == 0 || caps.Specs[0] != manifest.Spec {
		t.Errorf("specs = %v", caps.Specs)
	}
	if !caps.Features["windows"] || caps.Features["arrow"] || !caps.References["npm"] {
		t.Errorf("features = %v references = %v", caps.Features, caps.References)
	}
	if len(caps.Std) != 1 || caps.Std[0] != "std:echo" {
		t.Errorf("std = %v", caps.Std)
	}
	langs := map[string]bool{}
	for _, c := range caps.Adapters {
		langs[c.Language] = true
	}
	if !langs["cobol"] || !langs["fortran"] {
		t.Errorf("adapters = %+v", caps.Adapters)
	}
	if _, err := json.Marshal(caps); err != nil {
		t.Errorf("capabilities must marshal: %v", err)
	}
}

func TestIO(t *testing.T) {
	out := &stream.Collector{}
	nio := adapter.NewIO("node-1",
		map[string][]stream.Reader{"in": {stream.FromItems(stream.String("a"))}, "many": {stream.FromItems(stream.String("x")), stream.FromItems(stream.String("y"))}},
		map[string]stream.Writer{"out": out})
	ctx := context.Background()
	if !nio.Connected("in") || nio.Connected("lookup") || !nio.Enabled("out") || nio.Enabled("stats") {
		t.Error("Connected/Enabled")
	}
	if len(nio.Ins("many")) != 2 || len(nio.Ins("lookup")) != 0 {
		t.Error("Ins")
	}
	// a disconnected input is an empty stream, never nil
	if _, err := nio.In("lookup").Read(ctx); err != io.EOF {
		t.Errorf("disconnected input: %v", err)
	}
	// a disabled output accepts and drops writes without failing
	if err := nio.Out("stats").Write(ctx, stream.BatchOf(stream.String("z"))); err != nil {
		t.Errorf("disabled output: %v", err)
	}
	if err := nio.Out("out").Write(ctx, stream.BatchOf(stream.String("z"))); err != nil || len(out.Items()) != 1 {
		t.Errorf("enabled output: %v %v", err, out.Strings())
	}
	// side channels are optional
	nio.Logf("info", "ignored %d", 1)
	nio.ReportUsage(map[string]any{"tokens": 1})
	var diags []adapter.Diagnostic
	var usage map[string]any
	nio.Diag = func(d adapter.Diagnostic) { diags = append(diags, d) }
	nio.Usage = func(u map[string]any) { usage = u }
	nio.Logf("warn", "slow: %d ms", 12)
	nio.ReportUsage(map[string]any{"tokens": int64(7)})
	if len(diags) != 1 || diags[0].Node != "node-1" || diags[0].Level != "warn" || diags[0].Message != "slow: 12 ms" || diags[0].Time.IsZero() {
		t.Errorf("diagnostics = %+v", diags)
	}
	if usage["tokens"] != int64(7) {
		t.Errorf("usage = %v", usage)
	}
}

func TestParams(t *testing.T) {
	p := adapter.Params{"s": "x", "b": true, "i": int64(3), "f": 1.5, "n": json.Number("7"), "nf": json.Number("2.5"),
		"big": json.Number("123456789012345678901234567890"), "l": []any{"a", "b"}, "mixed": []any{"a", 1}, "nil": nil}
	if p.String("s") != "x" || p.String("i") != "" || p.String("missing") != "" {
		t.Error("String")
	}
	if !p.Bool("b", false) || !p.Bool("missing", true) || p.Bool("s", false) {
		t.Error("Bool")
	}
	if p.Int("i", 0) != 3 || p.Int("n", 0) != 7 || p.Int("missing", 9) != 9 || p.Int("s", 4) != 4 {
		t.Error("Int")
	}
	if p.Float("f", 0) != 1.5 || p.Float("i", 0) != 3 || p.Float("nf", 0) != 2.5 || p.Float("missing", 0.5) != 0.5 {
		t.Error("Float")
	}
	if !p.Has("s") || p.Has("missing") {
		t.Error("Has")
	}
	if l, ok := p.Strings("l"); !ok || strings.Join(l, ",") != "a,b" {
		t.Errorf("Strings = %v %v", l, ok)
	}
	if _, ok := p.Strings("mixed"); ok {
		t.Error("Strings must refuse a list with non-strings")
	}
	if _, ok := p.Strings("s"); ok {
		t.Error("Strings must refuse a non-list")
	}
}

func TestNodeEnablement(t *testing.T) {
	n := &adapter.Node{Inputs: map[string]adapter.PortInfo{"in": {Enabled: true}, "lookup": {}},
		Outputs: map[string]adapter.PortInfo{"out": {Enabled: true}, "stats": {}}}
	if !n.InputEnabled("in") || n.InputEnabled("lookup") || n.InputEnabled("nope") {
		t.Error("InputEnabled")
	}
	if !n.OutputEnabled("out") || n.OutputEnabled("stats") || n.OutputEnabled("nope") {
		t.Error("OutputEnabled")
	}
}
