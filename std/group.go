package std

import (
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/starlark"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/stream"
)

func init() {
	register("batch", &pipe{check: checkSize, run: runBatch})
	register("unbatch", &pipe{run: runUnbatch})
	register("window", &pipe{check: checkWindow, run: runWindow})
	register("window-processing-time", &pipe{check: checkProcWindow, run: runProcWindow})
}

// MaxGroupSize bounds `size` of std:batch and std:window (bounded state).
const MaxGroupSize = 1_000_000

func checkSize(ctx context.Context, n *adapter.Node) error {
	if s := n.Params.Int("size", 0); s < 1 || s > MaxGroupSize {
		return errs.New(errs.Param, "parameter \"size\" must be between 1 and %d", MaxGroupSize)
	}
	return nil
}

// std:batch — groups consecutive items into JSON arrays of `size` items; the
// last array may be shorter. State: at most size-1 pending items.
func runBatch(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	if err := checkSize(ctx, n); err != nil {
		return err
	}
	size := int(n.Params.Int("size", 1))
	out := nio.Out("out")
	pending := make([]stream.Item, 0, min(size, 1024))
	err := eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		var arrays []stream.Item
		for _, it := range b.All() {
			pending = append(pending, it)
			if len(pending) == size {
				arrays = append(arrays, stream.Array(pending))
				pending = pending[:0]
			}
		}
		if len(arrays) > 0 {
			return out.Write(ctx, stream.NewBatch(arrays))
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(pending) > 0 {
		return out.Write(ctx, stream.BatchOf(stream.Array(pending)))
	}
	return nil
}

// std:unbatch — flattens JSON arrays into their elements (raw, lossless).
func runUnbatch(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	out := nio.Out("out")
	var ordinal int64
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		var items []stream.Item
		flush := func() error {
			if len(items) == 0 {
				return nil
			}
			batch := stream.NewBatch(items)
			items = nil
			return out.Write(ctx, batch)
		}
		for _, it := range b.All() {
			ordinal++
			elems, isArr, err := it.Elements()
			if err != nil {
				return err
			}
			if !isArr {
				return errs.New(errs.Runtime, "item %d: std:unbatch needs JSON arrays, got %s", ordinal, clip(it))
			}
			items = append(items, elems...)
			if len(items) >= 4*stream.MaxBatchItems {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		return flush()
	})
}

// ---- std:window ---------------------------------------------------------------

type windowSpec struct {
	size, step    int
	emitPartial   bool
	maxPartitions int
	key           *exprState // nil = one global partition
}

func checkWindow(ctx context.Context, n *adapter.Node) error {
	if err := checkSize(ctx, n); err != nil {
		return err
	}
	ws := &windowSpec{size: int(n.Params.Int("size", 0)), emitPartial: n.Params.Bool("emitPartial", true),
		maxPartitions: int(n.Params.Int("maxPartitions", 10000))}
	ws.step = int(n.Params.Int("step", int64(ws.size)))
	if ws.step < 1 || ws.step > ws.size {
		return errs.New(errs.Param, "parameter \"step\" must be between 1 and size (%d): step == size is tumbling, step < size is sliding", ws.size).
			WithHint("hopping windows that skip items (step > size) are not part of std:window 0.1")
	}
	if ws.maxPartitions < 1 {
		return errs.New(errs.Param, "parameter \"maxPartitions\" must be >= 1")
	}
	if n.Params.Has("partitionBy") {
		st, err := compileExpr(n, "partitionBy")
		if err != nil {
			return err
		}
		ws.key = st
	}
	n.Prepared = ws
	return nil
}

type partState struct {
	key   json.RawMessage // the partition value as emitted in frames
	buf   []stream.Item   // items from ordinal next*step on (at most size)
	count int64           // items seen
	next  int64           // index of the next window to emit
}

// std:window — count-based tumbling/sliding windows, optionally per
// partition. Window k of a partition covers the partition's item ordinals
// [k*step, k*step+size-1]. State: at most `size` items per partition (those of
// windows not yet emitted) and at most `maxPartitions` partitions.
func runWindow(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	ws, err := prepared[*windowSpec](ctx, n, checkWindow)
	if err != nil {
		return err
	}
	out := nio.Out("out")
	var ev *evaluator
	if ws.key != nil {
		if ev, err = ws.key.start(ctx, nio, n.Inputs["in"].Kind); err != nil {
			return err
		}
		defer ev.close()
	}
	parts := map[string]*partState{}
	var order []*partState
	global := &partState{key: json.RawMessage("null")}
	if ev == nil {
		order = append(order, global)
	}
	var keyBuf, canon []byte
	size, step := int64(ws.size), int64(ws.step)
	err = eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		var frames []stream.Item
		for _, it := range b.All() {
			ps := global
			if ev != nil {
				v, err := ev.eval(ctx, it)
				if err != nil {
					return err
				}
				keyBuf, err = starlark.AppendJSON(keyBuf[:0], v)
				if err != nil {
					return errs.New(errs.Runtime, "item %d: partition key: %s", ev.n, errs.As(err, errs.Runtime).Message)
				}
				if canon, err = canonicalJSON(canon[:0], keyBuf); err != nil {
					return err
				}
				var ok bool
				if ps, ok = parts[string(canon)]; !ok {
					if len(parts) >= ws.maxPartitions {
						return errs.New(errs.Resource, "std:window saw more than maxPartitions=%d partitions", ws.maxPartitions).
							WithHint("raise `maxPartitions` or partition by a lower-cardinality key; state must stay bounded")
					}
					ps = &partState{key: append(json.RawMessage(nil), keyBuf...)}
					parts[string(canon)] = ps
					order = append(order, ps)
				}
			}
			ps.buf = append(ps.buf, it)
			ps.count++
			if int64(len(ps.buf)) == size { // window ps.next is full
				k := ps.next
				w := stream.Window{Meta: stream.WindowMeta{Index: k, Partition: ps.key, Start: k * step, End: k*step + size - 1}, Items: ps.buf}
				frames = append(frames, w.Frame())
				ps.next++
				// items before the next window's start are no longer needed
				if step == size {
					clear(ps.buf)
					ps.buf = ps.buf[:0]
				} else {
					ps.buf = ps.buf[step:]
				}
			}
		}
		if len(frames) > 0 {
			return out.Write(ctx, stream.NewBatch(frames))
		}
		return nil
	})
	if err != nil || !ws.emitPartial {
		return err
	}
	// end of stream: every started, unfilled window, partitions in first-seen
	// order and windows in increasing index
	var frames []stream.Item
	pending := 0
	for _, ps := range order {
		for k, items := ps.next, ps.buf; len(items) > 0; k++ {
			w := stream.Window{Meta: stream.WindowMeta{Index: k, Partition: ps.key, Start: k * step, End: ps.count - 1, Final: true, Partial: true}, Items: items}
			f := w.Frame()
			frames = append(frames, f)
			pending += f.Len()
			if len(frames) >= stream.MaxBatchItems || pending >= 1<<20 {
				if err := out.Write(ctx, stream.NewBatch(frames)); err != nil {
					return err
				}
				frames, pending = nil, 0
			}
			if int64(len(items)) <= step {
				break
			}
			items = items[step:]
		}
	}
	if len(frames) > 0 {
		return out.Write(ctx, stream.NewBatch(frames))
	}
	return nil
}

// ---- std:window-processing-time (draft) ---------------------------------------

func checkProcWindow(ctx context.Context, n *adapter.Node) error {
	if d := n.Params.Int("durationMs", 0); d < 1 || d > 365*24*3600*1000 {
		return errs.New(errs.Param, "parameter \"durationMs\" must be between 1 and 31536000000 (one year)")
	}
	if m := n.Params.Int("maxItems", 100000); m < 1 {
		return errs.New(errs.Param, "parameter \"maxItems\" must be >= 1")
	}
	return nil
}

// std:window-processing-time (draft) — a window closes `durationMs` after its
// first item arrived, when it holds `maxItems` items, or at end of stream.
// State: at most maxItems items.
func runProcWindow(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	if err := checkProcWindow(ctx, n); err != nil {
		return err
	}
	dur := time.Duration(n.Params.Int("durationMs", 0)) * time.Millisecond
	maxItems := int(n.Params.Int("maxItems", 100000))
	out := nio.Out("out")
	in := nio.In("in")

	rctx, cancel := context.WithCancel(ctx)
	type msg struct {
		b   stream.Batch
		err error
	}
	ch := make(chan msg)
	done := make(chan struct{})
	go func() { // reader: one channel send per batch
		defer close(done)
		for {
			b, err := in.Read(rctx)
			select {
			case ch <- msg{b, err}:
			case <-rctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer func() { cancel(); <-done }()

	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	var items []stream.Item
	var index, next int64
	emit := func(final bool) error {
		timer.Stop()
		if len(items) == 0 {
			return nil
		}
		w := stream.Window{Meta: stream.WindowMeta{Index: index, Partition: json.RawMessage("null"), Start: next - int64(len(items)), End: next - 1, Final: final, Partial: final}, Items: items}
		items = nil
		index++
		return out.Write(ctx, stream.BatchOf(w.Frame()))
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			if err := emit(false); err != nil {
				return err
			}
		case m := <-ch:
			if m.err == io.EOF {
				return emit(true)
			}
			if m.err != nil {
				return m.err
			}
			for rest := m.b.Items(); len(rest) > 0; {
				if len(items) == 0 {
					timer.Reset(dur) // the window opens with its first item
				}
				take := min(len(rest), maxItems-len(items))
				items = append(items, rest[:take]...)
				next += int64(take)
				rest = rest[take:]
				if len(items) >= maxItems { // bound reached: close early
					if err := emit(false); err != nil {
						return err
					}
				}
			}
		}
	}
}
