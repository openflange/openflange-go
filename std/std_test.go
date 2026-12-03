package std_test

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/composite"
	"github.com/openflange/openflange-go/adapter/starlark"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/pipetest"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/std"
	"github.com/openflange/openflange-go/stream"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newRegistry(t testing.TB) *adapter.Registry {
	t.Helper()
	reg := adapter.NewRegistry()
	if err := std.Register(reg); err != nil {
		t.Fatalf("std.Register: %v", err)
	}
	reg.Register(starlark.New())
	reg.Register(composite.New())
	return reg
}

// tc describes one run of a single std pipe or of a pipeline file.
type tc struct {
	pipe     string         // std pipe name, e.g. "cast"
	file     string         // or: path of a pipeline.yaml / OPENFLANGE.md
	params   map[string]any //
	grants   manifest.Permissions
	in       map[string]string // port -> NDJSON lines (or raw text for text ports)
	disabled []string          // optional outputs left disconnected
}

type result struct {
	out  map[string][]string // port -> items as text
	err  error
	code errs.Code
}

func (r result) lines(port string) string { return strings.Join(r.out[port], "\n") }

func parse(t testing.TB, lines string) []stream.Item {
	t.Helper()
	var items []stream.Item
	for _, l := range strings.Split(lines, "\n") {
		if strings.TrimSpace(l) == "" {
			continue
		}
		it, err := stream.ParseJSON([]byte(l))
		if err != nil {
			t.Fatalf("bad test input %q: %v", l, err)
		}
		items = append(items, it)
	}
	return items
}

func run(t testing.TB, c tc) result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	reg := newRegistry(t)
	for k, v := range c.params { // parameter integers are int64, as decoded from YAML/JSON
		if i, ok := v.(int); ok {
			c.params[k] = int64(i)
		}
	}
	opts := pipeline.Options{Registry: reg, Resolver: &pipeline.BasicResolver{Registry: reg}, Params: c.params, Grants: c.grants,
		DisabledOutputs: c.disabled}
	target := c.file
	if target == "" {
		target = "std:" + c.pipe
	}
	res := result{out: map[string][]string{}}
	plan, err := pipeline.Compile(ctx, target, opts)
	if err != nil {
		res.err, res.code = err, errs.CodeOf(err)
		return res
	}
	inputs := map[string]stream.Reader{}
	for _, p := range plan.Inputs {
		text, ok := c.in[p.Name]
		if !ok {
			continue
		}
		if p.Kind == stream.Text || p.Kind == stream.Binary || p.Kind == stream.Batches {
			inputs[p.Name] = stream.FromItems(stream.Raw([]byte(text)))
		} else {
			inputs[p.Name] = stream.FromItems(parse(t, text)...)
		}
	}
	cols := map[string]*stream.Collector{}
	outputs := map[string]stream.Writer{}
	for _, p := range plan.Outputs {
		if !p.Enabled {
			continue
		}
		cols[p.Name] = &stream.Collector{}
		outputs[p.Name] = cols[p.Name]
	}
	_, err = runner.Run(ctx, plan, runner.Options{Inputs: inputs, Outputs: outputs})
	for name, col := range cols {
		for _, it := range col.Items() {
			res.out[name] = append(res.out[name], string(it.Bytes()))
		}
	}
	if err != nil {
		res.err, res.code = err, errs.CodeOf(err)
	}
	return res
}

func wantOK(t testing.TB, r result) {
	t.Helper()
	if r.err != nil {
		t.Fatalf("unexpected failure: %v", r.err)
	}
}

func wantCode(t testing.TB, r result, code errs.Code) {
	t.Helper()
	if r.err == nil {
		t.Fatalf("run succeeded (outputs %v), want %s", r.out, code)
	}
	if r.code != code {
		t.Fatalf("error code = %s (%v), want %s", r.code, r.err, code)
	}
}

func wantLines(t testing.TB, r result, port, want string) {
	t.Helper()
	wantOK(t, r)
	if got := r.lines(port); got != want {
		t.Fatalf("output %q:\n got: %s\nwant: %s", port, strings.ReplaceAll(got, "\n", "\n      "), strings.ReplaceAll(want, "\n", "\n      "))
	}
}

// Every registered pipe ships a complete manifest with attribution, and
// every shipped manifest belongs to a registered pipe.
func TestEmbeddedManifests(t *testing.T) {
	names := std.Names()
	if len(names) != 28 {
		t.Errorf("std registers %d pipes, the std specification v0.1 defines 28: %v", len(names), names)
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			m, err := std.Manifest(name)
			if err != nil {
				t.Fatalf("manifest does not parse: %v", err)
			}
			if m.ID != name || m.Version != "0.1.0" || m.License != "Apache-2.0" {
				t.Errorf("id/version/license = %q/%q/%q", m.ID, m.Version, m.License)
			}
			if m.Implementation.Type != "builtin" || m.Implementation.Name != "std:"+name {
				t.Errorf("implementation = %+v", m.Implementation)
			}
			raw, err := fs.ReadFile(std.Manifests(), name+"/OPENFLANGE.md")
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(raw), "[OpenFlange](https://openflange.org/)") {
				t.Error("manifest body lacks the visible attribution link [OpenFlange](https://openflange.org/)")
			}
			tests, _ := fs.Glob(std.Manifests(), name+"/tests/*.test.yaml")
			if len(tests) == 0 {
				t.Error("no portable tests shipped")
			}
		})
	}
	dirs, err := fs.ReadDir(std.Manifests(), ".")
	if err != nil {
		t.Fatal(err)
	}
	if len(dirs) != len(names) {
		t.Errorf("%d manifest directories for %d registered pipes", len(dirs), len(names))
	}
}

func reportPipetest(t *testing.T, sum *pipetest.Summary) {
	t.Helper()
	for _, r := range sum.Results {
		if r.Passed {
			continue
		}
		var b strings.Builder
		for _, f := range r.Failures {
			b.WriteString("\n    " + f.Port + ": " + f.Message)
			if f.Diff != "" {
				b.WriteString("\n      " + strings.ReplaceAll(f.Diff, "\n", "\n      "))
			}
		}
		t.Errorf("%s: %q: status=%s error=%s%s", filepath.Base(r.File), r.Name, r.Status, r.Error, b.String())
	}
	t.Logf("%d files, %d passed, %d failed", sum.Files, sum.Passed, sum.Failed)
}

// The portable tests shipped next to each manifest pass.
func TestShippedPortableTests(t *testing.T) {
	reg := newRegistry(t)
	sum, err := pipetest.Run(context.Background(), "manifests", pipetest.Options{Registry: reg, Resolver: &pipeline.BasicResolver{Registry: reg}})
	if err != nil {
		t.Fatalf("loading shipped tests: %v", err)
	}
	if sum.Files != len(std.Names()) {
		t.Errorf("ran %d test files for %d pipes", sum.Files, len(std.Names()))
	}
	if !std.ArrowAvailable { // built with -tags openflange_noarrow: the Arrow pipes only report E_UNSUPPORTED
		kept := sum.Results[:0]
		for _, r := range sum.Results {
			if strings.Contains(filepath.ToSlash(r.File), "arrow") {
				if r.Error != string(errs.Unsupported) {
					t.Errorf("%s: %q: error=%s, want E_UNSUPPORTED in a build without Arrow", filepath.Base(r.File), r.Name, r.Error)
				}
				continue
			}
			kept = append(kept, r)
		}
		sum.Results = kept
	}
	reportPipetest(t, sum)
}

// specRuns locates the specification repository's run fixtures:
// $OPENFLANGE_SPEC_DIR/conformance/runs, or ../../spec/conformance/runs.
func specRuns(t *testing.T) string {
	t.Helper()
	root := os.Getenv("OPENFLANGE_SPEC_DIR")
	if root == "" {
		root = filepath.Join("..", "..", "spec")
	}
	dir := filepath.Join(root, "conformance", "runs")
	if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		t.Skipf("specification run fixtures not found at %s (set OPENFLANGE_SPEC_DIR to the spec repository)", dir)
	}
	return dir
}

// The specification's portable run fixtures for the standard library pass.
func TestSpecRunFixtures(t *testing.T) {
	dir := specRuns(t)
	for _, sub := range []string{"std", "empty", "precision", "windows", "ordering", "optional-ports"} {
		t.Run(sub, func(t *testing.T) {
			reg := newRegistry(t)
			sum, err := pipetest.Run(context.Background(), filepath.Join(dir, sub), pipetest.Options{Registry: reg, Resolver: &pipeline.BasicResolver{Registry: reg}})
			if err != nil {
				t.Fatalf("loading fixtures: %v", err)
			}
			if sum.Files == 0 {
				t.Fatal("no fixtures found")
			}
			reportPipetest(t, sum)
		})
	}
}

// notifyWriter signals the first batch written, then collects.
type notifyWriter struct {
	stream.Collector
	first chan struct{}
	once  bool
}

func (w *notifyWriter) Write(ctx context.Context, b stream.Batch) error {
	err := w.Collector.Write(ctx, b)
	if !w.once && b.Len() > 0 {
		w.once = true
		close(w.first)
	}
	return err
}

// runObserved runs a source pipe and closes first when its output `out`
// receives its first item.
func runObserved(t testing.TB, c tc, first chan struct{}) result {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	reg := newRegistry(t)
	res := result{out: map[string][]string{}}
	plan, err := pipeline.Compile(ctx, "std:"+c.pipe, pipeline.Options{Registry: reg, Resolver: &pipeline.BasicResolver{Registry: reg}, Params: c.params, Grants: c.grants})
	if err != nil {
		res.err, res.code = err, errs.CodeOf(err)
		return res
	}
	w := &notifyWriter{first: first}
	_, err = runner.Run(ctx, plan, runner.Options{Outputs: map[string]stream.Writer{"out": w}})
	for _, it := range w.Items() {
		res.out["out"] = append(res.out["out"], string(it.Bytes()))
	}
	if err != nil {
		res.err, res.code = err, errs.CodeOf(err)
	}
	return res
}
