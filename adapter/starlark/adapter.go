package starlark

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sort"
	"strings"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
	sl "go.starlark.net/starlark"
)

// Language is the language identifier handled by this adapter.
const Language = "starlark"

// MaxScriptSize bounds a Starlark script file.
const MaxScriptSize = 4 << 20

// Adapter runs `expression` and `script` implementations written in Starlark
// in-process (location local-go). It needs no permission grants.
type Adapter struct {
	// MaxSteps is the execution step limit per item (0 = DefaultMaxSteps).
	MaxSteps uint64
}

// New returns the Starlark adapter with default limits.
func New() *Adapter { return &Adapter{} }

// Name implements adapter.Adapter.
func (a *Adapter) Name() string { return "starlark" }

// Supports implements adapter.Adapter.
func (a *Adapter) Supports(impl *manifest.Implementation) bool {
	return (impl.Type == manifest.ImplExpression || impl.Type == manifest.ImplScript) && impl.Language == Language
}

// Location implements adapter.Adapter.
func (a *Adapter) Location(*manifest.Implementation) adapter.Location { return adapter.LocalGo }

// Capabilities implements adapter.Adapter.
func (a *Adapter) Capabilities() []adapter.Capability {
	return []adapter.Capability{
		{Adapter: "starlark", Type: manifest.ImplExpression, Language: Language, Location: adapter.LocalGo, Available: true, Detail: "go.starlark.net (in-process, sandboxed)"},
		{Adapter: "starlark", Type: manifest.ImplScript, Language: Language, Location: adapter.LocalGo, Available: true, Batch: true,
			Detail: "go.starlark.net (in-process, sandboxed); batch mode supported (process_batch)"},
	}
}

// SupportsBatch implements adapter.BatchAdapter: scripts can declare batch
// mode (`def process_batch(items, params)`); expressions cannot.
func (a *Adapter) SupportsBatch(impl *manifest.Implementation) bool {
	return impl.Type == manifest.ImplScript
}

type prepared struct {
	prog   *Program
	in     string
	script bool
	batch  bool // batch mode: the entry point takes a list of items
	params sl.Value
	outs   []string
}

// Check compiles the expression or script once; the compiled program is
// reused by every run of the plan.
func (a *Adapter) Check(ctx context.Context, n *adapter.Node) error {
	m := n.Manifest
	im := m.Implementation
	if len(m.Inputs) != 1 {
		return errs.New(errs.Unsupported, "Starlark %s implementations take exactly one input in v0.1; %q declares %d", im.Type, m.ID, len(m.Inputs)).
			WithHint("combine inputs first (e.g. std:merge) or use an executable implementation")
	}
	p := &prepared{in: m.InputOrder[0], script: im.Type == manifest.ImplScript, batch: n.Batch != nil}
	if p.batch && !p.script {
		return errs.New(errs.Manifest, "an expression implementation cannot declare batch mode")
	}
	p.outs = append(p.outs, m.OutputOrder...)
	sort.Strings(p.outs)
	if m.Inputs[p.in].Variadic {
		return errs.New(errs.Unsupported, "Starlark implementations do not support variadic inputs")
	}
	var err error
	if p.script {
		path, perr := m.ResolvePath(im.Path)
		if perr != nil {
			return perr
		}
		st, serr := os.Stat(path)
		if serr != nil {
			return errs.New(errs.Manifest, "cannot read script %s", im.Path)
		}
		if st.Size() > MaxScriptSize {
			return errs.New(errs.Resource, "script %s is larger than %d bytes", im.Path, MaxScriptSize)
		}
		src, rerr := os.ReadFile(path)
		if rerr != nil {
			return errs.New(errs.Manifest, "cannot read script %s", im.Path)
		}
		p.prog, err = CompileScript(im.Path, src, im.Entrypoint, 2, "emit", "enabled")
		if err != nil {
			return errs.New(errs.Manifest, "%s: %s", im.Path, errs.As(err, errs.Manifest).Message).At(path, 0, 0)
		}
		// Initialise the module once now (sandboxed and step-bounded), so that
		// a missing or mis-shaped entry point, a load() statement or failing
		// top-level code is a validation error rather than a run failure.
		stub := func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error) { return sl.None, nil }
		trial, terr := p.prog.NewRunner(ctx, RunnerOptions{MaxSteps: a.MaxSteps,
			Builtins: map[string]*sl.Builtin{"emit": sl.NewBuiltin("emit", stub), "enabled": sl.NewBuiltin("enabled", stub)}})
		if terr != nil {
			if terr == context.Canceled || terr == context.DeadlineExceeded {
				return terr
			}
			te := errs.As(terr, errs.Manifest)
			e := errs.New(errs.Manifest, "%s: %s", im.Path, te.Message).At(path, 0, 0)
			e.Hint, e.Details = te.Hint, te.Details
			if p.batch && strings.Contains(te.Message, "does not define the entrypoint") {
				e = e.WithHint("%s declares batch mode: define `def %s(items, params):` (called once per slice with a list of items), or set `implementation.entrypoint`", m.ID, im.Entrypoint)
			}
			return e
		}
		trial.Close()
	} else {
		if len(m.Outputs) != 1 {
			return errs.New(errs.Manifest, "an expression implementation needs exactly one output")
		}
		if IsKeyword(p.in) || p.in == "params" {
			return errs.New(errs.Manifest, "input port %q cannot be bound as a Starlark variable (keyword or reserved name)", p.in).
				WithHint("rename the port, e.g. `item` or `text`")
		}
		p.prog, err = CompileExpr(im.Expression, p.in, "params")
		if err != nil {
			e := errs.As(err, errs.Manifest)
			return errs.New(errs.Manifest, "%s", e.Message).At(m.Path, 0, 0).WithPath("implementation.expression")
		}
	}
	pv, err := GoValue(map[string]any(n.Params))
	if err != nil {
		return errs.New(errs.Param, "%v", err)
	}
	pv.Freeze()
	p.params = pv
	n.Prepared = p
	return nil
}

// portBuf accumulates the encoded outputs of one input batch for one port in
// a single arena so that each batch costs one allocation per port.
type portBuf struct {
	kind  stream.Kind
	arena []byte
	ends  []int
}

func (pb *portBuf) add(v sl.Value) error {
	switch pb.kind {
	case stream.Text:
		s, ok := v.(sl.String)
		if !ok {
			return errs.New(errs.Runtime, "a text output needs a string, got %s", v.Type())
		}
		pb.arena = append(pb.arena, s...)
	case stream.Binary, stream.Batches:
		switch t := v.(type) {
		case sl.Bytes:
			pb.arena = append(pb.arena, t...)
		case sl.String:
			pb.arena = append(pb.arena, t...)
		default:
			return errs.New(errs.Runtime, "a binary output needs bytes, got %s", v.Type())
		}
	default:
		start := len(pb.arena)
		var err error
		pb.arena, err = AppendJSON(pb.arena, v)
		if err != nil {
			pb.arena = pb.arena[:start]
			return err
		}
	}
	pb.ends = append(pb.ends, len(pb.arena))
	return nil
}

func (pb *portBuf) take() stream.Batch {
	if len(pb.ends) == 0 {
		return stream.Batch{}
	}
	items := make([]stream.Item, len(pb.ends))
	start := 0
	for i, end := range pb.ends {
		items[i] = stream.Raw(pb.arena[start:end:end])
		start = end
	}
	hint := len(pb.arena)
	pb.arena = make([]byte, 0, hint+hint/8)
	pb.ends = pb.ends[:0]
	return stream.NewBatch(items)
}

// Run implements adapter.Adapter.
func (a *Adapter) Run(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	p, ok := n.Prepared.(*prepared)
	if !ok {
		if err := a.Check(ctx, n); err != nil {
			return err
		}
		p = n.Prepared.(*prepared)
	}
	m := n.Manifest
	bufs := map[string]*portBuf{}
	for _, name := range p.outs {
		if nio.Enabled(name) {
			bufs[name] = &portBuf{kind: m.Outputs[name].Kind}
		}
	}
	// A returned value goes to the sole output; with several outputs, to the
	// only required one (optional side outputs such as `rejected` use emit()).
	sole := ""
	if len(m.Outputs) == 1 {
		sole = p.outs[0]
	} else {
		for _, name := range p.outs {
			if m.Outputs[name].Required {
				if sole != "" {
					sole = ""
					break
				}
				sole = name
			}
		}
	}
	builtins := map[string]*sl.Builtin{
		"emit": sl.NewBuiltin("emit", func(_ *sl.Thread, b *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
			var port string
			var v sl.Value
			if err := sl.UnpackPositionalArgs("emit", args, kwargs, 2, &port, &v); err != nil {
				return nil, err
			}
			if _, declared := m.Outputs[port]; !declared {
				hint := errs.DidYouMean(port, p.outs)
				return nil, errs.New(errs.Runtime, "emit: %q is not a declared output of %s %s", port, m.ID, hint)
			}
			pb := bufs[port]
			if pb == nil {
				return nil, errs.New(errs.Runtime, "emit: output %q of %s is not enabled (nothing consumes it); data is never dropped silently", port, m.ID).
					WithHint("connect the output, set `outputs: {%s: {discard: true}}` on the node, or guard the call with `if enabled(%q):`", port, port).WithPort(port)
			}
			if err := pb.add(v); err != nil {
				return nil, err
			}
			return sl.None, nil
		}),
		"enabled": sl.NewBuiltin("enabled", func(_ *sl.Thread, b *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
			var port string
			if err := sl.UnpackPositionalArgs("enabled", args, kwargs, 1, &port); err != nil {
				return nil, err
			}
			return sl.Bool(bufs[port] != nil), nil
		}),
	}
	opts := RunnerOptions{MaxSteps: a.MaxSteps, Print: func(msg string) { nio.Logf("info", "%s", msg) }}
	if p.script {
		opts.Builtins = builtins
	}
	r, err := p.prog.NewRunner(ctx, opts)
	if err != nil {
		return err
	}
	defer r.Close()

	oneToOne := m.OneToOne() && sole != ""
	// In batch mode every batch read here is one slice (the runner slices by
	// the delivery rule; BatchIn does it for a bare IO).
	in := nio.BatchIn(n)
	flush := func() error {
		for _, name := range p.outs {
			if pb := bufs[name]; pb != nil && len(pb.ends) > 0 {
				if err := nio.Out(name).Write(ctx, pb.take()); err != nil {
					return err
				}
			}
		}
		return nil
	}
	inKind := m.Inputs[p.in].Kind
	var ordinal int64
	args := make([]sl.Value, 2)
	args[1] = p.params
	for {
		batch, err := in.Read(ctx)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if p.batch {
			// one call per slice: process_batch(items, params)
			first := ordinal + 1
			ordinal += int64(batch.Len())
			vals := make([]sl.Value, 0, batch.Len())
			for i, it := range batch.All() {
				v, err := ItemValue(it, inKind)
				if err != nil {
					return itemErr(err, first+int64(i))
				}
				vals = append(vals, v)
			}
			args[0] = sl.NewList(vals)
			pb := bufs[sole]
			before := 0
			if pb != nil {
				before = len(pb.ends)
			}
			out, err := r.Call(args...)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return sliceErr(err, first, ordinal)
			}
			returned := 0
			if out != sl.None {
				if sole == "" {
					return sliceErr(errs.New(errs.Runtime, "`%s` returned a value but %s has %d outputs and no single required one; use emit(port, value) and return None",
						m.Implementation.Entrypoint, m.ID, len(m.Outputs)), first, ordinal)
				}
				var elems sl.Indexable
				switch t := out.(type) {
				case *sl.List:
					elems = t
				case sl.Tuple:
					elems = t
				default:
					return sliceErr(errs.New(errs.Runtime, "`%s` must return None or a list of output items, got %s", m.Implementation.Entrypoint, out.Type()).
						WithHint("in batch mode return one list for the whole slice, e.g. `return [f(item) for item in items]`; to emit a single item return `[value]`"), first, ordinal)
				}
				returned = elems.Len()
				if pb != nil {
					for i := 0; i < returned; i++ {
						if err := pb.add(elems.Index(i)); err != nil {
							return sliceErr(err, first, ordinal)
						}
					}
				}
			}
			if oneToOne {
				produced := returned
				if pb != nil {
					produced = len(pb.ends) - before
				}
				if produced != batch.Len() {
					return sliceErr(errs.New(errs.Runtime, "%s declares cardinality one-to-one but produced %d outputs for a batch of %d items", m.ID, produced, batch.Len()).
						WithHint("every slice must yield exactly as many output items as it has input items, in the same order"), first, ordinal)
				}
			}
			if err := flush(); err != nil {
				return err
			}
			continue
		}
		for _, it := range batch.All() {
			ordinal++
			v, err := r.ItemValue(it, inKind)
			if err != nil {
				return itemErr(err, ordinal)
			}
			args[0] = v
			out, err := r.Call(args...)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return itemErr(err, ordinal)
			}
			if oneToOne {
				// expression (one-to-one by construction) or a script declared
				// `cardinality: one-to-one`: exactly one output item per input item
				pb := bufs[sole]
				before := 0
				if pb != nil {
					before = len(pb.ends)
				}
				if out != sl.None || !p.script {
					if pb != nil {
						if err := pb.add(out); err != nil {
							return itemErr(err, ordinal)
						}
					}
				}
				if pb != nil && len(pb.ends)-before != 1 {
					return itemErr(errs.New(errs.Runtime, "%s declares cardinality one-to-one but produced %d outputs for one input item", m.ID, len(pb.ends)-before), ordinal)
				}
				if pb == nil && p.script && out == sl.None {
					return itemErr(errs.New(errs.Runtime, "%s declares cardinality one-to-one but produced no output for one input item", m.ID), ordinal)
				}
				continue
			}
			if out != sl.None {
				if sole == "" {
					return errs.New(errs.Runtime, "item %d: `%s` returned a value but %s has %d outputs and no single required one; use emit(port, value)", ordinal, m.Implementation.Entrypoint, m.ID, len(m.Outputs))
				}
				if pb := bufs[sole]; pb != nil {
					if err := pb.add(out); err != nil {
						return itemErr(err, ordinal)
					}
				}
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}
}

// sliceErr locates an error of a batch-mode call: the slice covered the
// input items first..last (1-based ordinals).
func sliceErr(err error, first, last int64) error {
	if err == context.Canceled || err == context.DeadlineExceeded {
		return err
	}
	e := errs.As(err, errs.Runtime)
	c := *e
	if first == last {
		c.Message = "item " + itoa(first) + ": " + e.Message
	} else {
		c.Message = "items " + itoa(first) + ".." + itoa(last) + ": " + e.Message
	}
	return c.WithDetail("firstItem", first).WithDetail("lastItem", last)
}

func itemErr(err error, ordinal int64) error {
	if err == context.Canceled || err == context.DeadlineExceeded {
		return err
	}
	e := errs.As(err, errs.Runtime)
	c := *e
	c.Message = "item " + itoa(ordinal) + ": " + e.Message
	return c.WithDetail("item", ordinal)
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// Scalar implements adapter.ScalarAdapter for expression pipes: the compiled
// expression is called directly, one item in and one item out.
func (a *Adapter) Scalar(ctx context.Context, n *adapter.Node) (adapter.ScalarFunc, error) {
	p, ok := n.Prepared.(*prepared)
	if !ok {
		if err := a.Check(ctx, n); err != nil {
			return nil, err
		}
		p = n.Prepared.(*prepared)
	}
	m := n.Manifest
	if p.script || len(p.outs) != 1 {
		return nil, nil
	}
	r, err := p.prog.NewRunner(ctx, RunnerOptions{MaxSteps: a.MaxSteps})
	if err != nil {
		return nil, err
	}
	return &scalar{r: r, params: p.params, inKind: m.Inputs[p.in].Kind, out: portBuf{kind: m.Outputs[p.outs[0]].Kind}}, nil
}

type scalar struct {
	r      *Runner
	params sl.Value
	inKind stream.Kind
	out    portBuf
	args   [2]sl.Value
}

func (s *scalar) Call(ctx context.Context, item stream.Item) (stream.Item, error) {
	if err := ctx.Err(); err != nil {
		return stream.Item{}, err
	}
	v, err := s.r.ItemValue(item, s.inKind)
	if err != nil {
		return stream.Item{}, errs.As(err, errs.Runtime)
	}
	s.args[0], s.args[1] = v, s.params
	res, err := s.r.Call(s.args[:]...)
	if err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() == nil {
			return stream.Item{}, errs.New(errs.Cancelled, "the function pipe was closed")
		}
		return stream.Item{}, err
	}
	s.out.arena, s.out.ends = s.out.arena[:0], s.out.ends[:0]
	if err := s.out.add(res); err != nil {
		return stream.Item{}, err
	}
	return stream.Raw(bytes.Clone(s.out.arena)), nil
}

func (s *scalar) Close() { s.r.Close() }
