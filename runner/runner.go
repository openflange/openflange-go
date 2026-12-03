// Package runner executes a compiled pipeline.Plan: one goroutine per node,
// bounded pipes with blocking backpressure between nodes, broadcast of
// immutable batches to every enabled consumer, explicit draining of discarded
// outputs, fail-fast cancellation that unblocks every wait, and a structured
// run report. Diagnostics, progress and previews are delivered through
// callbacks and never enter data streams.
package runner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/stream"
)

// Options configures one Run.
type Options struct {
	// Inputs binds the plan's external inputs by name. A missing optional
	// input is an empty stream; a missing required input fails the run with
	// E_UNCONNECTED before anything starts.
	Inputs map[string]stream.Reader
	// Outputs binds the plan's enabled external outputs by name. A missing
	// binding fails with E_UNCONNECTED unless DiscardUnbound is set.
	Outputs map[string]stream.Writer
	// DiscardUnbound drains enabled outputs that have no binding.
	DiscardUnbound bool
	// Diagnostics receives out-of-band messages from nodes and the runner.
	// Calls are serialised.
	Diagnostics func(adapter.Diagnostic)
	// Tap observes batches as they are produced (see Tap, Preview).
	Tap Tap
	// Progress, when set, is called every ProgressInterval (default 200 ms)
	// and once at the end with Final set.
	Progress         func(Snapshot)
	ProgressInterval time.Duration
	// PipeCapacity is the number of batches buffered per edge (default
	// stream.DefaultPipeCapacity = 64).
	PipeCapacity int
	// RunID overrides the generated run id.
	RunID string
	// Clock drives the maxWaitMs timers of nodes in batch mode (default: real
	// time). Tests inject a manual clock.
	Clock stream.Clock
}

// TapPoint identifies where a batch was observed: a node output
// (Node="mask", Port="email") or a pipeline input (Node="", Port="email").
// Node is the full path for nested nodes ("outer/inner").
type TapPoint struct {
	Node string
	Port string
}

func (t TapPoint) String() string {
	if t.Node == "" {
		return "inputs." + t.Port
	}
	return t.Node + ".outputs." + t.Port
}

// Tap observes produced batches. Observe is called synchronously on the
// producer's goroutine, so it must be fast and must not block; batches are
// immutable and may be retained. Returning false tells the runner to stop
// calling the tap for that point (bounded capture). Observe may be called
// concurrently for different points.
type Tap interface {
	Observe(at TapPoint, b stream.Batch) (more bool)
}

type run struct {
	opts   Options
	ctx    context.Context
	cancel context.CancelFunc
	start  time.Time

	mu       sync.Mutex
	firstErr *errs.Error
	nodes    map[string]*nodeRun
	order    []string
	diagMu   sync.Mutex
	buffers  map[string]*stream.Pipe // edge "from -> to" → its bounded buffer
}

func newRunID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// Run executes the plan and blocks until it reaches a terminal state. The
// Report is always returned. The error is nil when the run completed, and a
// *errs.Error otherwise (E_CANCELLED / E_TIMEOUT when ctx ended the run, the
// first node failure otherwise). When Run returns, every goroutine it started
// has exited.
func Run(ctx context.Context, plan *pipeline.Plan, opts Options) (*Report, error) {
	if opts.RunID == "" {
		opts.RunID = newRunID()
	}
	r := &run{opts: opts, start: time.Now(), nodes: map[string]*nodeRun{}}
	rep := &Report{RunID: opts.RunID, State: Pending, StartedAt: r.start.UTC(), Nodes: map[string]*NodeReport{},
		Conversions: []pipeline.Conversion{}, Inputs: map[string]*PortReport{}, Outputs: map[string]*PortReport{}, Buffers: map[string]BufferReport{}}
	plan.Walk(func(path string, n *pipeline.Node) {
		nr := &nodeRun{id: path, plan: n, ins: map[string]*portStat{}, outs: map[string]*portStat{}}
		nr.state.Store(Pending)
		for name, p := range n.Inputs {
			nr.ins[name] = newStat(p.Enabled)
		}
		for name, p := range n.Outputs {
			nr.outs[name] = newStat(p.Enabled)
		}
		if n.Manifest.Cardinality == manifest.CardinalityOneToOne && len(n.Manifest.InputOrder) == 1 && len(n.Manifest.OutputOrder) == 1 {
			nr.oneIn, nr.oneOut = nr.ins[n.Manifest.InputOrder[0]], nr.outs[n.Manifest.OutputOrder[0]]
		}
		r.nodes[path] = nr
		r.order = append(r.order, path)
	})
	collectConversions(plan, "", &rep.Conversions)

	finish := func(state State, e *errs.Error) (*Report, error) {
		now := time.Now()
		rep.State, rep.Error = state, e
		r.mu.Lock()
		for name, p := range r.buffers {
			rep.Buffers[name] = BufferReport{Capacity: p.Capacity(), HighWater: p.HighWater()}
		}
		r.mu.Unlock()
		rep.Duration = now.Sub(r.start)
		rep.DurationMs = rep.Duration.Milliseconds()
		for id, nr := range r.nodes {
			rep.Nodes[id] = nr.report(now)
		}
		if state != Completed {
			for _, p := range rep.Outputs {
				if p.Records > 0 {
					rep.PartialOutput = true
				}
			}
			for _, nr := range r.nodes {
				if len(nr.plan.Outputs) == 0 {
					for _, in := range nr.ins {
						if in.Records() > 0 {
							rep.PartialOutput = true
						}
					}
				}
			}
		}
		if opts.Progress != nil {
			s := r.snapshot()
			s.Final = true
			opts.Progress(s)
		}
		if e != nil {
			return rep, e
		}
		return rep, nil
	}

	// bind external ports
	extIn := map[string]stream.Reader{}
	inStats := map[string]*portStat{}
	for _, p := range plan.Inputs {
		rd, bound := opts.Inputs[p.Name]
		st := newStat(bound && p.Enabled)
		inStats[p.Name] = st
		if !p.Enabled {
			continue
		}
		if !bound {
			if p.Required {
				return finish(Failed, errs.New(errs.Unconnected, "required input %q is not bound", p.Name).WithPort(p.Name).
					WithHint("bind it with `--input %s=<path>` (or `-` for stdin)", p.Name))
			}
			continue
		}
		extIn[p.Name] = &countingReader{r: rd, stat: st}
	}
	extOut := map[string]stream.Writer{}
	outStats := map[string]*portStat{}
	for _, p := range plan.Outputs {
		st := newStat(p.Enabled)
		outStats[p.Name] = st
		if !p.Enabled {
			continue
		}
		w, bound := opts.Outputs[p.Name]
		if !bound {
			if !opts.DiscardUnbound {
				return finish(Failed, errs.New(errs.Unconnected, "output %q is not bound", p.Name).WithPort(p.Name).
					WithHint("bind it with `--output %s=<path>` (or `-` for stdout)", p.Name))
			}
			w = stream.Discard
		}
		extOut[p.Name] = &countingWriter{w: w, stat: st}
	}

	r.ctx, r.cancel = context.WithCancel(ctx)
	defer r.cancel()

	var progDone chan struct{}
	if opts.Progress != nil {
		progDone = make(chan struct{})
		iv := opts.ProgressInterval
		if iv <= 0 {
			iv = 200 * time.Millisecond
		}
		stop := make(chan struct{})
		go func() {
			defer close(progDone)
			t := time.NewTicker(iv)
			defer t.Stop()
			for {
				select {
				case <-t.C:
					opts.Progress(r.snapshot())
				case <-stop:
					return
				}
			}
		}()
		defer func() { close(stop); <-progDone }()
	}

	rep.State = Running
	lerr := r.level(r.ctx, plan, "", extIn, extOut)

	r.mu.Lock()
	first := r.firstErr
	r.mu.Unlock()
	ok := first == nil && lerr == nil
	for name, st := range inStats {
		st.finish(ok)
		rep.Inputs[name] = st.report()
	}
	for name, st := range outStats {
		st.finish(ok)
		rep.Outputs[name] = st.report()
	}
	switch {
	case first != nil:
		return finish(Failed, first)
	case ctx.Err() != nil || lerr != nil:
		for _, nr := range r.nodes {
			if s, _ := nr.state.Load().(State); s == Pending || s == Running {
				nr.state.Store(Cancelled)
			}
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return finish(Cancelled, errs.New(errs.Timeout, "the run exceeded its deadline and was cancelled"))
		}
		if ctx.Err() == nil && lerr != nil {
			return finish(Failed, errs.As(lerr, errs.Runtime))
		}
		return finish(Cancelled, errs.New(errs.Cancelled, "the run was cancelled"))
	}
	return finish(Completed, nil)
}

func collectConversions(p *pipeline.Plan, prefix string, out *[]pipeline.Conversion) {
	for _, c := range p.Conversions {
		cc := c
		if cc.From.Node != "" {
			cc.From.Node = prefix + cc.From.Node
		}
		if cc.To.Node != "" {
			cc.To.Node = prefix + cc.To.Node
		}
		*out = append(*out, cc)
	}
	for _, n := range p.Nodes {
		if n.Sub != nil {
			collectConversions(n.Sub, prefix+n.ID+"/", out)
		}
	}
}

func (r *run) snapshot() Snapshot {
	s := Snapshot{Elapsed: time.Since(r.start), Nodes: make([]NodeProgress, 0, len(r.order))}
	for _, id := range r.order {
		nr := r.nodes[id]
		st, _ := nr.state.Load().(State)
		np := NodeProgress{ID: id, State: st}
		for _, p := range nr.ins {
			np.RecordsIn += p.Records()
			np.BytesIn += p.Bytes()
		}
		for _, p := range nr.outs {
			np.RecordsOut += p.Records()
			np.BytesOut += p.Bytes()
		}
		s.Nodes = append(s.Nodes, np)
	}
	return s
}

func (r *run) fail(e *errs.Error) {
	r.mu.Lock()
	if r.firstErr == nil {
		r.firstErr = e
	}
	r.mu.Unlock()
	r.cancel()
}

func (r *run) failed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.firstErr != nil
}

func (r *run) diag(d adapter.Diagnostic) {
	if r.opts.Diagnostics == nil {
		return
	}
	r.diagMu.Lock()
	defer r.diagMu.Unlock()
	r.opts.Diagnostics(d)
}

// ---- stream plumbing -------------------------------------------------------

// readCloser is implemented by readers that can tell their producer that
// nobody will read again.
type readCloser interface{ CloseRead() }

type countingReader struct {
	r    stream.Reader
	stat *portStat
	pipe *stream.Pipe
	// batch mode: the slicer in front of the node
	slicer *stream.Slicer
}

func (c *countingReader) Read(ctx context.Context) (stream.Batch, error) {
	b, err := c.r.Read(ctx)
	if err == nil {
		c.stat.add(b)
	} else if err == io.EOF {
		c.stat.finish(true)
	}
	return b, err
}

func (c *countingReader) CloseRead() {
	if c.slicer != nil {
		c.slicer.CloseRead() // stops its helper and closes the source
		return
	}
	if c.pipe != nil {
		c.pipe.CloseRead()
	} else if rc, ok := c.r.(readCloser); ok {
		rc.CloseRead()
	}
}

type countingWriter struct {
	w    stream.Writer
	stat *portStat
}

func (c *countingWriter) Write(ctx context.Context, b stream.Batch) error {
	if err := c.w.Write(ctx, b); err != nil {
		return err
	}
	c.stat.add(b)
	return nil
}

// input builds the reader a node reads one input from: counted and, for a
// node in batch mode, re-sliced by the delivery rule of the specification
// (pipeline/v0.1 section 8.11). Items are counted when they are delivered to
// the implementation. The per-slice check of `cardinality: one-to-one` is
// the adapter's: only it knows which outputs answer which slice.
func (r *run) input(nr *nodeRun, stat *portStat, src stream.Reader, pipe *stream.Pipe) stream.Reader {
	b := nr.plan.Batch
	if b == nil {
		return &countingReader{r: src, stat: stat, pipe: pipe}
	}
	sl := stream.NewSlicer(src, b.MaxItems, b.MaxWait(), stream.SlicerOptions{Clock: r.opts.Clock, Spool: nr.spool.Call})
	nr.slicer = sl
	return &countingReader{r: sl, stat: stat, pipe: pipe, slicer: sl}
}

type consumer struct {
	w      stream.Writer
	pipe   *stream.Pipe
	closed bool
}

// group tracks how many consumers of a producer (a node, or one pipeline
// input) are still reading.
type group struct {
	open int32
	mu   sync.Mutex
}

// fanout is the writer of one producer port: it broadcasts each immutable
// batch to every consumer in turn (the slowest consumer bounds the producer).
type fanout struct {
	at    TapPoint
	cons  []*consumer
	stat  *portStat
	grp   *group
	tap   Tap
	node  *nodeRun
	drain bool // explicit discard: always "open"
}

func (f *fanout) Write(ctx context.Context, b stream.Batch) error {
	if b.Len() == 0 {
		return ctx.Err()
	}
	if f.stat != nil {
		f.stat.add(b)
	}
	if n := f.node; n != nil && n.oneOut == f.stat && n.oneOut.Records() > n.oneIn.Records() {
		return errs.New(errs.Runtime, "node %q declares cardinality one-to-one but emitted %d items for %d input items",
			n.id, n.oneOut.Records(), n.oneIn.Records()).WithNode(n.id)
	}
	if f.tap != nil {
		if !f.tap.Observe(f.at, b) {
			f.tap = nil
		}
	}
	if f.drain {
		return ctx.Err()
	}
	for _, c := range f.cons {
		if c.closed {
			continue
		}
		err := c.w.Write(ctx, b)
		if err == nil {
			continue
		}
		if errors.Is(err, stream.ErrClosed) {
			c.closed = true
			f.grp.mu.Lock()
			f.grp.open--
			f.grp.mu.Unlock()
			continue
		}
		return err
	}
	f.grp.mu.Lock()
	open := f.grp.open
	f.grp.mu.Unlock()
	if open <= 0 {
		return stream.ErrClosed
	}
	return nil
}

func (f *fanout) close() {
	for _, c := range f.cons {
		if c.pipe != nil {
			c.pipe.Close()
		}
	}
}

// level executes one plan (the top-level plan or a composite's nested plan)
// against external readers/writers and waits for all of its goroutines.
func (r *run) level(ctx context.Context, plan *pipeline.Plan, prefix string, extIn map[string]stream.Reader, extOut map[string]stream.Writer) error {
	capacity := r.opts.PipeCapacity
	type nodeIO struct {
		nr   *nodeRun
		ins  map[string][]stream.Reader
		outs map[string]stream.Writer
		fans []*fanout
		grp  *group
	}
	nios := map[string]*nodeIO{}
	for _, n := range plan.Nodes {
		nr := r.nodes[prefix+n.ID]
		nio := &nodeIO{nr: nr, ins: map[string][]stream.Reader{}, outs: map[string]stream.Writer{}, grp: &group{}}
		nios[n.ID] = nio
		for name, p := range n.Outputs {
			if !p.Enabled {
				continue
			}
			f := &fanout{at: TapPoint{Node: prefix + n.ID, Port: name}, stat: nr.outs[name], grp: nio.grp, tap: r.opts.Tap, node: nr, drain: p.Discard}
			if p.Discard {
				nio.grp.open++
			}
			nio.outs[name] = f
			nio.fans = append(nio.fans, f)
		}
	}
	// pipeline inputs
	type inputPump struct {
		name string
		rd   stream.Reader
		fan  *fanout
	}
	pumps := map[string]*inputPump{}
	edgesFrom := map[string][]*pipeline.Edge{}
	for _, e := range plan.Edges {
		edgesFrom[e.From.Key()] = append(edgesFrom[e.From.Key()], e)
	}
	for _, p := range plan.Inputs {
		key := pipeline.Endpoint{Dir: "inputs", Port: p.Name}.Key()
		rd := extIn[p.Name]
		if rd == nil {
			rd = stream.Empty()
		}
		es := edgesFrom[key]
		if len(es) == 0 {
			// declared but unused: tell the producer nobody reads it
			if rc, ok := rd.(readCloser); ok {
				rc.CloseRead()
			}
			continue
		}
		if len(es) == 1 && es[0].To.Node != "" && r.opts.Tap == nil {
			continue // read directly by the single consuming node (wired below)
		}
		pumps[p.Name] = &inputPump{name: p.Name, rd: rd, fan: &fanout{at: TapPoint{Node: "", Port: p.Name}, grp: &group{}, tap: r.opts.Tap}}
		if prefix != "" {
			pumps[p.Name].fan.tap = nil // taps see pipeline inputs at the top level only
		}
	}
	// wire edges
	for _, e := range plan.Edges {
		var fan *fanout
		var direct stream.Reader
		if e.From.Node == "" {
			if pm := pumps[e.From.Port]; pm != nil {
				fan = pm.fan
			} else {
				direct = extIn[e.From.Port]
				if direct == nil {
					direct = stream.Empty()
				}
			}
		} else {
			f, _ := nios[e.From.Node].outs[e.From.Port].(*fanout)
			fan = f
		}
		if e.To.Node == "" { // pipeline output
			w := extOut[e.To.Port]
			if w == nil {
				continue
			}
			if fan != nil {
				fan.cons = append(fan.cons, &consumer{w: w})
				fan.grp.open++
			}
			continue
		}
		dst := nios[e.To.Node]
		stat := dst.nr.ins[e.To.Port]
		if direct != nil {
			dst.ins[e.To.Port] = append(dst.ins[e.To.Port], r.input(dst.nr, stat, direct, nil))
			continue
		}
		if fan == nil {
			continue
		}
		p := stream.NewPipe(capacity)
		r.mu.Lock()
		if r.buffers == nil {
			r.buffers = map[string]*stream.Pipe{}
		}
		r.buffers[prefix+e.From.String()+" -> "+prefix+e.To.String()] = p
		r.mu.Unlock()
		fan.cons = append(fan.cons, &consumer{w: p, pipe: p})
		fan.grp.open++
		dst.ins[e.To.Port] = append(dst.ins[e.To.Port], r.input(dst.nr, stat, p, p))
	}

	var wg sync.WaitGroup
	for _, pm := range pumps {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer pm.fan.close()
			_, err := stream.Copy(ctx, pm.fan, pm.rd)
			if rc, ok := pm.rd.(readCloser); ok {
				rc.CloseRead()
			}
			if err != nil && !errors.Is(err, stream.ErrClosed) && ctx.Err() == nil {
				e := errs.As(err, errs.Runtime)
				r.fail(e.WithPort(pm.name))
			}
		}()
	}
	for _, n := range plan.Nodes {
		nio := nios[n.ID]
		wg.Add(1)
		go func() {
			defer wg.Done()
			nr := nio.nr
			aio := adapter.NewIO(nr.id, nio.ins, nio.outs)
			aio.Diag = r.diag
			aio.Usage = nr.addUsage
			aio.Host = r
			aio.Sliced = n.Batch != nil
			aio.Clock = r.opts.Clock
			aio.Spool = &nr.spool
			nr.started.Store(time.Now().UnixNano())
			nr.state.Store(Running)
			err := safeRun(ctx, n, aio)
			if err == nil && nr.oneIn != nil && nr.oneOut.state.Load() != psDisconnected &&
				nr.oneOut.Records() != nr.oneIn.Records() {
				err = errs.New(errs.Runtime, "node %q declares cardinality one-to-one but emitted %d items for %d input items",
					nr.id, nr.oneOut.Records(), nr.oneIn.Records())
			}
			nr.ended.Store(time.Now().UnixNano())
			ok := err == nil || errors.Is(err, stream.ErrClosed)
			for _, f := range nio.fans {
				f.close()
			}
			for _, rds := range nio.ins {
				for _, rd := range rds {
					if rc, ok := rd.(readCloser); ok {
						rc.CloseRead()
					}
				}
			}
			for _, st := range nr.ins {
				st.finish(ok)
			}
			for _, st := range nr.outs {
				st.finish(ok)
			}
			r.mu.Lock()
			first := r.firstErr
			r.mu.Unlock()
			switch {
			case ok:
				nr.state.Store(Completed)
			case first != nil && err == error(first):
				nr.state.Store(Failed) // a nested node failed; it recorded the cause
			case ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || r.failed() || isCancelErr(err)):
				nr.state.Store(Cancelled)
			default:
				nr.state.Store(Failed)
				e := errs.As(err, errs.Runtime)
				if e.Node == "" {
					e = e.WithNode(nr.id)
				}
				r.fail(e)
			}
		}()
	}
	wg.Wait()
	r.mu.Lock()
	first := r.firstErr
	r.mu.Unlock()
	if first != nil {
		return first
	}
	return ctx.Err()
}

func isCancelErr(err error) bool {
	return errs.CodeOf(err) == errs.Cancelled
}

// safeRun runs the node and converts panics into E_RUNTIME errors.
func safeRun(ctx context.Context, n *pipeline.Node, aio *adapter.IO) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = errs.New(errs.Runtime, "internal error in node %q (%s): %v", n.Spec.ID, n.PipeID, p)
		}
	}()
	return n.Impl.Run(ctx, n.Spec, aio)
}

// RunSub implements adapter.Host: it executes the nested plan of a composite
// node with the node's own streams.
func (r *run) RunSub(ctx context.Context, n *adapter.Node, aio *adapter.IO) error {
	sub, ok := n.Sub.(*pipeline.Plan)
	if !ok || sub == nil {
		return errs.New(errs.Runtime, "node %q has no compiled nested plan", n.ID)
	}
	extIn := map[string]stream.Reader{}
	for _, p := range sub.Inputs {
		if aio.Connected(p.Name) {
			extIn[p.Name] = aio.In(p.Name)
		}
	}
	extOut := map[string]stream.Writer{}
	for _, p := range sub.Outputs {
		if p.Enabled && aio.Enabled(p.Name) {
			extOut[p.Name] = aio.Out(p.Name)
		}
	}
	err := r.level(ctx, sub, n.ID+"/", extIn, extOut)
	return err
}
