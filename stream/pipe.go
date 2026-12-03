package stream

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
)

// Reader is the consuming end of a stream. Read blocks until a batch is
// available, the stream ends (io.EOF), the stream fails, or ctx is done.
// Read never returns an empty batch together with a nil error.
type Reader interface {
	Read(ctx context.Context) (Batch, error)
}

// Writer is the producing end of a stream. Write blocks while the consumer
// is slow (backpressure) and returns ctx.Err() on cancellation, or ErrClosed
// when nobody will ever read the stream again.
type Writer interface {
	Write(ctx context.Context, b Batch) error
}

// ErrClosed is returned by Write when every consumer of the stream has
// finished reading. Producers should stop and return it (wrapped or not); a
// runner treats that as a normal early completion, like SIGPIPE for `head`.
var ErrClosed = errors.New("openflange/stream: all consumers closed")

// DefaultPipeCapacity is the default number of batches buffered between nodes.
const DefaultPipeCapacity = 64

// Pipe is a bounded, single-producer single-consumer queue of batches with
// blocking backpressure. It never drops data.
type Pipe struct {
	ch    chan Batch
	wdone chan struct{}
	rdone chan struct{}
	wonce sync.Once
	ronce sync.Once
	err   error
	high  atomic.Int64
}

// NewPipe creates a pipe buffering at most capacity batches (minimum 1;
// capacity <= 0 selects DefaultPipeCapacity).
func NewPipe(capacity int) *Pipe {
	if capacity <= 0 {
		capacity = DefaultPipeCapacity
	}
	return &Pipe{ch: make(chan Batch, capacity), wdone: make(chan struct{}), rdone: make(chan struct{})}
}

// Write enqueues a batch, blocking while the pipe is full. Empty batches are
// ignored.
func (p *Pipe) Write(ctx context.Context, b Batch) error {
	if b.Len() == 0 {
		return nil
	}
	select {
	case <-p.rdone:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	select {
	case p.ch <- b:
		if n := int64(len(p.ch)); n > p.high.Load() {
			p.high.Store(n)
		}
		return nil
	case <-p.rdone:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close marks the end of the stream (EOF for the reader). Idempotent.
func (p *Pipe) Close() { p.CloseWithError(nil) }

// CloseWithError ends the stream; the reader receives err after draining
// buffered batches (io.EOF when err is nil).
func (p *Pipe) CloseWithError(err error) {
	p.wonce.Do(func() {
		p.err = err
		close(p.wdone)
	})
}

// Read dequeues the next batch.
func (p *Pipe) Read(ctx context.Context) (Batch, error) {
	select {
	case b := <-p.ch:
		return b, nil
	default:
	}
	select {
	case b := <-p.ch:
		return b, nil
	case <-p.wdone:
		select {
		case b := <-p.ch:
			return b, nil
		default:
		}
		if p.err != nil {
			return Batch{}, p.err
		}
		return Batch{}, io.EOF
	case <-ctx.Done():
		return Batch{}, ctx.Err()
	}
}

// CloseRead declares that the reader will not read again. Pending and future
// writes return ErrClosed. Idempotent.
func (p *Pipe) CloseRead() { p.ronce.Do(func() { close(p.rdone) }) }

// ReadClosed reports whether CloseRead was called.
func (p *Pipe) ReadClosed() bool {
	select {
	case <-p.rdone:
		return true
	default:
		return false
	}
}

// Buffered returns the number of batches currently queued.
func (p *Pipe) Buffered() int { return len(p.ch) }

// Capacity returns the pipe capacity in batches.
func (p *Pipe) Capacity() int { return cap(p.ch) }

// HighWater returns the maximum number of batches that were ever queued.
func (p *Pipe) HighWater() int { return int(p.high.Load()) }

// Counter counts records and bytes; safe for concurrent use.
type Counter struct {
	records atomic.Int64
	bytes   atomic.Int64
}

// Add records a batch.
func (c *Counter) Add(b Batch) {
	c.records.Add(int64(b.Len()))
	c.bytes.Add(int64(b.Bytes()))
}

// Records returns the number of items counted.
func (c *Counter) Records() int64 { return c.records.Load() }

// Bytes returns the payload bytes counted.
func (c *Counter) Bytes() int64 { return c.bytes.Load() }

// ---- helpers -------------------------------------------------------------

type sliceReader struct {
	batches []Batch
	i       int
}

// FromItems returns a Reader yielding the items in batches of at most
// MaxBatchItems, then io.EOF.
func FromItems(items ...Item) Reader {
	var bs []Batch
	for len(items) > 0 {
		n := min(len(items), MaxBatchItems)
		bs = append(bs, NewBatch(items[:n:n]))
		items = items[n:]
	}
	return &sliceReader{batches: bs}
}

// FromBatches returns a Reader yielding the given batches, then io.EOF.
func FromBatches(batches ...Batch) Reader { return &sliceReader{batches: batches} }

func (r *sliceReader) Read(ctx context.Context) (Batch, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, err
	}
	for r.i < len(r.batches) {
		b := r.batches[r.i]
		r.i++
		if b.Len() > 0 {
			return b, nil
		}
	}
	return Batch{}, io.EOF
}

// Empty returns a Reader that is immediately at EOF.
func Empty() Reader { return &sliceReader{} }

// ReaderFunc adapts a function to Reader.
type ReaderFunc func(ctx context.Context) (Batch, error)

// Read implements Reader.
func (f ReaderFunc) Read(ctx context.Context) (Batch, error) { return f(ctx) }

// WriterFunc adapts a function to Writer.
type WriterFunc func(ctx context.Context, b Batch) error

// Write implements Writer.
func (f WriterFunc) Write(ctx context.Context, b Batch) error { return f(ctx, b) }

// Discard is a Writer that drops everything.
var Discard Writer = WriterFunc(func(ctx context.Context, b Batch) error { return ctx.Err() })

// Collector is a Writer that keeps every item in memory. It is meant for
// tests and small in-memory runs; it is unbounded unless Limit is set, in
// which case Write fails with E_RESOURCE beyond Limit items.
type Collector struct {
	Limit int
	mu    sync.Mutex
	items []Item
}

// Write implements Writer.
func (c *Collector) Write(ctx context.Context, b Batch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Limit > 0 && len(c.items)+b.Len() > c.Limit {
		return resourceErr("collector limit of %d items exceeded", c.Limit)
	}
	c.items = append(c.items, b.items...)
	return nil
}

// Items returns a copy of the collected items.
func (c *Collector) Items() []Item {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Item(nil), c.items...)
}

// Strings returns the collected items as strings (their JSON text).
func (c *Collector) Strings() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.items))
	for i, it := range c.items {
		out[i] = string(it.b)
	}
	return out
}

// ReadAll drains r and returns every item.
func ReadAll(ctx context.Context, r Reader) ([]Item, error) {
	var out []Item
	for {
		b, err := r.Read(ctx)
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out = append(out, b.items...)
	}
}

// Copy moves batches from r to w until EOF and returns the number of items.
func Copy(ctx context.Context, w Writer, r Reader) (int64, error) {
	var n int64
	for {
		b, err := r.Read(ctx)
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		if err := w.Write(ctx, b); err != nil {
			return n, err
		}
		n += int64(b.Len())
	}
}

// Batcher accumulates items and writes them to w in batches of at most Max
// items. Call Flush at natural boundaries (e.g. after each input batch) so
// that downstream latency stays bounded.
type Batcher struct {
	w     Writer
	max   int
	items []Item
}

// NewBatcher creates a Batcher (max <= 0 selects MaxBatchItems).
func NewBatcher(w Writer, max int) *Batcher {
	if max <= 0 {
		max = MaxBatchItems
	}
	return &Batcher{w: w, max: max}
}

// Add appends an item, writing a batch when full.
func (b *Batcher) Add(ctx context.Context, it Item) error {
	b.items = append(b.items, it)
	if len(b.items) >= b.max {
		return b.Flush(ctx)
	}
	return nil
}

// Flush writes any pending items.
func (b *Batcher) Flush(ctx context.Context) error {
	if len(b.items) == 0 {
		return nil
	}
	items := b.items
	b.items = nil
	return b.w.Write(ctx, NewBatch(items))
}
