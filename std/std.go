// Package std implements the OpenFlange portable standard library
// (`std:<name>`, version 0.1) as in-process Go pipes. Every pipe ships its
// OPENFLANGE.md manifest and portable tests, embedded under manifests/<name>/.
//
// Call Register to add all std pipes to an adapter.Registry.
package std

import (
	"context"
	"embed"
	"fmt"
	"io"
	"io/fs"
	"sort"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/starlark"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
	sl "go.starlark.net/starlark"
)

// Version is the version of the standard library implemented here.
const Version = "0.1.0"

//go:embed manifests
var manifestFS embed.FS

// Manifests returns the embedded std manifests and tests, rooted so that
// `<name>/OPENFLANGE.md` and `<name>/tests/*.test.yaml` are the entries.
func Manifests() fs.FS {
	sub, err := fs.Sub(manifestFS, "manifests")
	if err != nil {
		panic(err)
	}
	return sub
}

// pipe is one std implementation.
type pipe struct {
	check func(ctx context.Context, n *adapter.Node) error
	run   func(ctx context.Context, n *adapter.Node, io *adapter.IO) error
	// unavailable explains why the pipe cannot run in this build ("" = it can).
	unavailable string
}

// pipes is the table of implementations, filled by the files of this package.
var pipes = map[string]*pipe{}

func register(name string, p *pipe) { pipes[name] = p }

// Names lists the std pipes of this build (without the `std:` prefix), sorted.
func Names() []string {
	out := make([]string, 0, len(pipes))
	for n := range pipes {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Manifest returns the parsed embedded manifest of one std pipe.
func Manifest(name string) (*manifest.Manifest, error) {
	file := name + "/" + manifest.FileName
	data, err := fs.ReadFile(Manifests(), file)
	if err != nil {
		return nil, fmt.Errorf("std: no manifest for %s: %w", name, err)
	}
	m, err := manifest.Parse(data, manifest.ParseOptions{File: "std:" + file})
	if err != nil {
		return nil, fmt.Errorf("std: invalid manifest for %s: %w", name, err)
	}
	m.Path = ""
	return m, nil
}

// Register adds every std pipe to the registry and declares the features
// this implementation supports (`windows`, and `arrow` when built in).
func Register(reg *adapter.Registry) error {
	for _, name := range Names() {
		p := pipes[name]
		m, err := Manifest(name)
		if err != nil {
			return err
		}
		if err := reg.RegisterBuiltin(&adapter.Builtin{Name: "std:" + name, Manifest: m, Check: p.check, Run: p.run, Unavailable: p.unavailable}); err != nil {
			return err
		}
	}
	reg.SetFeature("windows", true)
	reg.SetFeature("processing-time-windows", true)
	reg.SetFeature("variadic", true)
	reg.SetFeature("arrow", ArrowAvailable)
	return nil
}

// ---- helpers shared by the pipes ------------------------------------------

// eachBatch calls fn for every batch of the reader until EOF.
func eachBatch(ctx context.Context, r stream.Reader, fn func(b stream.Batch) error) error {
	for {
		b, err := r.Read(ctx)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := fn(b); err != nil {
			return err
		}
	}
}

// exprState is a compiled `expr` parameter, prepared once per plan.
type exprState struct {
	prog   *starlark.Program
	params sl.Value
}

// compileExpr compiles the Starlark expression parameter `param` over the
// variables `item` and `params`.
func compileExpr(n *adapter.Node, param string) (*exprState, error) {
	src := n.Params.String(param)
	if src == "" {
		return nil, errs.New(errs.Param, "parameter %q must be a non-empty Starlark expression over `item`", param)
	}
	prog, err := starlark.CompileExpr(src, "item", "params")
	if err != nil {
		e := errs.As(err, errs.Param)
		return nil, errs.New(errs.Param, "parameter %q: %s", param, e.Message)
	}
	pv, err := starlark.GoValue(map[string]any(n.Params))
	if err != nil {
		return nil, errs.New(errs.Param, "%v", err)
	}
	pv.Freeze()
	return &exprState{prog: prog, params: pv}, nil
}

// evaluator evaluates a compiled expression per item on one goroutine.
type evaluator struct {
	r    *starlark.Runner
	args [2]sl.Value
	kind stream.Kind
	n    int64
}

func (e *exprState) start(ctx context.Context, nio *adapter.IO, kind stream.Kind) (*evaluator, error) {
	r, err := e.prog.NewRunner(ctx, starlark.RunnerOptions{Print: func(msg string) { nio.Logf("info", "%s", msg) }})
	if err != nil {
		return nil, err
	}
	ev := &evaluator{r: r, kind: kind}
	ev.args[1] = e.params
	return ev, nil
}

func (ev *evaluator) close() { ev.r.Close() }

// eval evaluates the expression for one item.
func (ev *evaluator) eval(ctx context.Context, it stream.Item) (sl.Value, error) {
	ev.n++
	v, err := starlark.ItemValue(it, ev.kind)
	if err == nil {
		ev.args[0] = v
		v, err = ev.r.Call(ev.args[:]...)
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		e := errs.As(err, errs.Runtime)
		return nil, errs.New(e.Code, "item %d: %s", ev.n, e.Message).WithDetail("item", ev.n)
	}
	return v, nil
}

// arena builds the items of one output batch in a single allocation.
type arena struct {
	buf  []byte
	ends []int
}

func (a *arena) appendJSON(v sl.Value) error {
	start := len(a.buf)
	var err error
	a.buf, err = starlark.AppendJSON(a.buf, v)
	if err != nil {
		a.buf = a.buf[:start]
		return err
	}
	a.ends = append(a.ends, len(a.buf))
	return nil
}

func (a *arena) take() stream.Batch {
	if len(a.ends) == 0 {
		return stream.Batch{}
	}
	items := make([]stream.Item, len(a.ends))
	start := 0
	for i, end := range a.ends {
		items[i] = stream.Raw(a.buf[start:end:end])
		start = end
	}
	n := len(a.buf)
	a.buf = make([]byte, 0, n+n/8)
	a.ends = a.ends[:0]
	return stream.NewBatch(items)
}

func prepared[T any](ctx context.Context, n *adapter.Node, check func(context.Context, *adapter.Node) error) (T, error) {
	if v, ok := n.Prepared.(T); ok {
		return v, nil
	}
	var zero T
	if err := check(ctx, n); err != nil {
		return zero, err
	}
	v, ok := n.Prepared.(T)
	if !ok {
		return zero, errs.New(errs.Runtime, "internal: node %q was not prepared", n.ID)
	}
	return v, nil
}
