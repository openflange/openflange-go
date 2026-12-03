package runner

import (
	"context"
	"io"
	"sync"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/stream"
)

// Func calls a function-like pipe as a scalar function: one input item in,
// exactly one output item out. The pipe is compiled once and kept running;
// each Call hands one item to it and waits for the result. A Func is safe for
// sequential use only (one Call at a time). Close it when done.
type Func struct {
	in     chan stream.Batch
	out    chan stream.Item
	done   chan struct{}
	stop   chan struct{} // closed by Close
	scalar adapter.ScalarFunc
	node   string
	cancel context.CancelFunc
	once   sync.Once
	err    error // valid after done is closed
}

// FuncOptions configures NewFunc.
type FuncOptions struct {
	// Registry provides the adapters. Required.
	Registry *adapter.Registry
	// Resolver resolves references of composite pipes (default: local paths,
	// std: and builtin:).
	Resolver pipeline.Resolver
	// EvalExpr evaluates `$expr` bindings inside composites.
	EvalExpr func(ctx context.Context, expr string, params map[string]any) (any, error)
}

// NewFunc prepares a function-like pipe (manifest.IsFunctionLike) for
// repeated scalar calls. It refuses pipes that are not function-like, that
// need any permission, or that do not execute entirely in-process. The
// returned Func lives until Close or until ctx is done.
func NewFunc(ctx context.Context, m *manifest.Manifest, params map[string]any, o FuncOptions) (*Func, error) {
	if !m.IsFunctionLike() {
		return nil, errs.New(errs.Unsupported, "pipe %q is not function-like", m.ID).
			WithHint("a function-like pipe has exactly one input and one output, `scope: record`, `cardinality: one-to-one` and `deterministic: true`")
	}
	if need := pipeline.RequiredPermissions(m); !need.IsZero() {
		return nil, errs.New(errs.Permission, "pipe %q needs permissions and cannot be called as a function", m.ID)
	}
	popts := pipeline.Options{Registry: o.Registry, Resolver: o.Resolver, Params: params, EvalExpr: o.EvalExpr}
	if m.Batch != nil {
		// A scalar call hands over one item and waits for its result, so a
		// batch-mode pipe must never hold that item back: tighten maxWaitMs
		// to 0 (each call is then a slice of one).
		zero := 0
		popts.Batch = &manifest.BatchOverride{MaxWaitMs: &zero}
	}
	plan, err := pipeline.CompileManifest(ctx, m, popts)
	if err != nil {
		return nil, err
	}
	var bad error
	plan.Walk(func(path string, n *pipeline.Node) {
		if n.Location != adapter.LocalGo || !pipeline.RequiredPermissions(n.Manifest).IsZero() {
			bad = errs.New(errs.Unsupported, "pipe %q cannot be called as a function: node %q does not run in-process without permissions", m.ID, path)
		}
	})
	if bad != nil {
		return nil, bad
	}
	// Fast path: a single in-process node whose adapter can evaluate it
	// directly (Starlark expressions) needs no streams or goroutines.
	if len(plan.Nodes) == 1 && plan.Nodes[0].Sub == nil {
		if sa, ok := plan.Nodes[0].Impl.(adapter.ScalarAdapter); ok {
			sf, err := sa.Scalar(ctx, plan.Nodes[0].Spec)
			if err != nil {
				return nil, err
			}
			if sf != nil {
				return &Func{scalar: sf, node: plan.Nodes[0].ID, stop: make(chan struct{})}, nil
			}
		}
	}
	rctx, cancel := context.WithCancel(ctx)
	f := &Func{in: make(chan stream.Batch), out: make(chan stream.Item, 1), done: make(chan struct{}), stop: make(chan struct{}), cancel: cancel}
	reader := stream.ReaderFunc(func(ctx context.Context) (stream.Batch, error) {
		select {
		case b := <-f.in:
			return b, nil
		case <-f.stop:
			return stream.Batch{}, io.EOF
		case <-ctx.Done():
			return stream.Batch{}, ctx.Err()
		}
	})
	writer := stream.WriterFunc(func(ctx context.Context, b stream.Batch) error {
		for _, it := range b.All() {
			select {
			case f.out <- it:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	inName, outName := m.InputOrder[0], m.OutputOrder[0]
	go func() {
		defer close(f.done)
		defer cancel()
		_, err := Run(rctx, plan, Options{Inputs: map[string]stream.Reader{inName: reader}, Outputs: map[string]stream.Writer{outName: writer}})
		f.err = err
	}()
	return f, nil
}

// Call applies the pipe to one item.
func (f *Func) Call(ctx context.Context, item stream.Item) (stream.Item, error) {
	select {
	case <-f.stop:
		return stream.Item{}, errs.New(errs.Runtime, "the function pipe is closed")
	default:
	}
	if f.scalar != nil {
		out, err := f.scalar.Call(ctx, item)
		if err != nil {
			if ctx.Err() != nil {
				return stream.Item{}, ctx.Err()
			}
			return stream.Item{}, errs.As(err, errs.Runtime).WithNode(f.node)
		}
		return out, nil
	}
	select {
	case f.in <- stream.BatchOf(item):
	case <-f.done:
		return stream.Item{}, f.failure()
	case <-ctx.Done():
		return stream.Item{}, ctx.Err()
	}
	select {
	case out := <-f.out:
		return out, nil
	case <-f.done:
		select {
		case out := <-f.out:
			return out, nil
		default:
		}
		return stream.Item{}, f.failure()
	case <-ctx.Done():
		// the result of this call would be mistaken for the next one's
		f.cancel()
		return stream.Item{}, ctx.Err()
	}
}

func (f *Func) failure() error {
	if f.err != nil {
		return f.err
	}
	return errs.New(errs.Runtime, "the function pipe has stopped")
}

// Close stops the pipe and releases its goroutines. It returns the pipe's
// failure, if it failed before being closed.
func (f *Func) Close() error {
	var err error
	f.once.Do(func() {
		if f.scalar != nil {
			close(f.stop)
			f.scalar.Close()
			return
		}
		select {
		case <-f.done:
			err = f.err
		default:
			close(f.stop)
			<-f.done
			if f.err != nil && errs.CodeOf(f.err) != errs.Cancelled {
				err = f.err
			}
		}
		f.cancel()
	})
	return err
}
