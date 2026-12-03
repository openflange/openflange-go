package stream

import (
	"context"
	"io"
	"sync"
	"time"
)

// Clock abstracts time for the batch-mode wait so that tests can drive it.
// The zero configuration uses the real clock.
type Clock interface {
	Now() time.Time
	// NewTimer returns a timer that fires once after d.
	NewTimer(d time.Duration) Timer
}

// Timer is the part of time.Timer a Slicer needs.
type Timer interface {
	C() <-chan time.Time
	// Stop releases the timer; it is safe to call after it fired.
	Stop()
}

type realClock struct{}

func (realClock) Now() time.Time                 { return time.Now() }
func (realClock) NewTimer(d time.Duration) Timer { return realTimer{time.NewTimer(d)} }

type realTimer struct{ t *time.Timer }

func (t realTimer) C() <-chan time.Time { return t.t.C }
func (t realTimer) Stop()               { t.t.Stop() }

// RealClock is the Clock backed by package time.
var RealClock Clock = realClock{}

// SlicerOptions tunes a Slicer.
type SlicerOptions struct {
	// Clock drives the maxWait timer (default RealClock).
	Clock Clock
	// Spool, when set, is called with every group of items as it joins the
	// accumulating slice, in order, before that slice can be delivered; slice
	// is the zero-based index of the slice the items belong to. It lets a
	// consumer write a slice to a file while the previous one is still being
	// processed. It runs on the helper goroutine and must not call the Slicer.
	// An error fails the stream.
	//
	// If it returns kept == true it has stored the items durably (in the
	// slice's file) and the Slicer does not hold them in memory: Read then
	// returns a SpooledBatch that only carries the slice's item and byte
	// counts. A Spool must answer the same way for every call.
	Spool func(slice int, items []Item) (kept bool, err error)
}

// SlicerStats describes the slices a Slicer has delivered so far.
type SlicerStats struct {
	// Slices is the number of slices delivered and Items the items in them.
	Slices int
	Items  int64
	// Largest is the size of the largest slice.
	Largest int
	// Why the slices were delivered. Every slice counts once:
	// MaxFlushes — it held maxItems items;
	// EOFFlushes — it was the remainder at the end of the input;
	// WaitFlushes — it was smaller than maxItems and maxWait had elapsed
	// since its first item (with maxWait == 0 that is every slice that was
	// neither full nor the remainder).
	MaxFlushes, WaitFlushes, EOFFlushes int
	// HighWater is the largest number of items the two slots held together.
	HighWater int
}

// Slicer re-slices a stream for a pipe in batch mode (pipe/v0.1 section 5.7,
// pipeline/v0.1 section 8.11). It is a Reader whose every Read returns one
// slice of 1..maxItems consecutive items.
//
// It works with two slots. One slice is IN FLIGHT: the one the last Read
// returned, which the consumer is processing. One slice is ACCUMULATING: a
// helper goroutine keeps reading upstream into it the whole time, also while
// the consumer is busy. A Read (the consumer saying "I am done with the
// previous slice") returns the accumulating slice as soon as it is READY:
//
//  1. it holds maxItems items; or
//  2. maxWait has elapsed since its first item arrived — also when that item
//     arrived while the previous slice was still in flight; or
//  3. the upstream ended (the remainder is delivered; never an empty slice).
//
// A slice that became ready while the consumer was busy keeps growing, up to
// maxItems, until the consumer asks for it: under load slices fill up by
// themselves. With maxWait == 0 a non-empty slice is always ready: a lone
// item is never delayed.
//
// Order is preserved and nothing is dropped. When the accumulating slice is
// full and the consumer is still busy the helper stops reading upstream, so
// backpressure reaches the producer and the Slicer never holds more than
// 2 × maxItems items (one slice in flight, one accumulating); the unplaced
// rest of the one transport batch the helper has in hand is extra. With a
// Spool that keeps the items (file delivery) not even those are in memory:
// the Slicer holds counts, and the slices are files. The helper
// is bound to the context of the first Read; cancelling that context or
// calling CloseRead stops it. A Slicer is for a single consumer: Read must
// not be called concurrently.
type Slicer struct {
	r       Reader
	max     int
	maxWait time.Duration
	clock   Clock
	spool   func(int, []Item) (bool, error)

	mu       sync.Mutex
	acc      []Item    // the accumulating slice (empty when its items are spooled)
	accN     int       // number of items of the accumulating slice
	accBytes int       // their payload bytes (spooled items only)
	accAt    time.Time // arrival of the slice's first item
	stats    SlicerStats
	seq      int           // index of the accumulating slice
	inFlight int           // size of the slice delivered by the last Read
	final    error         // terminal upstream result (io.EOF or a failure)
	changed  chan struct{} // helper → reader: the accumulating slice or final changed
	room     chan struct{} // reader → helper: the accumulating slice was taken

	cancel   context.CancelFunc
	pumpDone chan struct{}
	closed   bool
}

// NewSlicer wraps r. maxItems < 1 is treated as 1 and a negative maxWait as 0.
func NewSlicer(r Reader, maxItems int, maxWait time.Duration, o ...SlicerOptions) *Slicer {
	if maxItems < 1 {
		maxItems = 1
	}
	if maxWait < 0 {
		maxWait = 0
	}
	s := &Slicer{r: r, max: maxItems, maxWait: maxWait, clock: RealClock,
		changed: make(chan struct{}, 1), room: make(chan struct{}, 1)}
	if len(o) > 0 {
		if o[0].Clock != nil {
			s.clock = o[0].Clock
		}
		s.spool = o[0].Spool
	}
	return s
}

// MaxItems returns the slice size limit.
func (s *Slicer) MaxItems() int { return s.max }

// MaxWait returns the wait limit.
func (s *Slicer) MaxWait() time.Duration { return s.maxWait }

// LargestSlice returns the size of the largest slice delivered so far.
func (s *Slicer) LargestSlice() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats.Largest
}

// Stats returns the delivery statistics so far.
func (s *Slicer) Stats() SlicerStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// HighWater returns the largest number of items the two slots held together
// (the slice in flight plus the accumulating slice): at most 2 × MaxItems.
func (s *Slicer) HighWater() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats.HighWater
}

// Pending returns the size of the accumulating slice right now.
func (s *Slicer) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accN
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// pump is the helper: it reads upstream into the accumulating slice and
// blocks, holding the rest of one transport batch, while that slice is full.
func (s *Slicer) pump(ctx context.Context) {
	defer close(s.pumpDone)
	finish := func(err error) {
		s.mu.Lock()
		if s.final == nil {
			s.final = err
		}
		s.mu.Unlock()
		signal(s.changed)
	}
	for {
		b, err := s.r.Read(ctx)
		if err != nil {
			finish(err)
			return
		}
		items, at := b.items, s.clock.Now()
		for len(items) > 0 {
			s.mu.Lock()
			if k := min(s.max-s.accN, len(items)); k > 0 {
				kept := false
				if s.spool != nil {
					var err error
					if kept, err = s.spool(s.seq, items[:k:k]); err != nil {
						s.mu.Unlock()
						finish(err)
						return
					}
				}
				if s.accN == 0 {
					s.accAt = at
				}
				if kept { // the items live in the slice's file: count them only
					for _, it := range items[:k] {
						s.accBytes += len(it.b)
					}
				} else {
					if s.acc == nil {
						s.acc = make([]Item, 0, min(s.max, 4096))
					}
					s.acc = append(s.acc, items[:k]...)
				}
				s.accN += k
				items = items[k:]
				if n := s.inFlight + s.accN; n > s.stats.HighWater {
					s.stats.HighWater = n
				}
				s.mu.Unlock()
				signal(s.changed)
				continue
			}
			s.mu.Unlock()
			select { // the accumulating slice is full: wait for the consumer
			case <-s.room:
			case <-ctx.Done():
				finish(ctx.Err())
				return
			}
		}
	}
}

// Read implements Reader: it returns the next slice once it is ready. Calling
// Read tells the Slicer that the previous slice is no longer in flight.
func (s *Slicer) Read(ctx context.Context) (Batch, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return Batch{}, ErrClosed
	}
	if s.pumpDone == nil {
		pctx, cancel := context.WithCancel(ctx)
		s.cancel, s.pumpDone = cancel, make(chan struct{})
		go s.pump(pctx)
	}
	s.inFlight = 0
	s.mu.Unlock()

	var timer Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return Batch{}, err
		}
		s.mu.Lock()
		if s.final != nil && s.final != io.EOF {
			err := s.final
			s.acc, s.accN, s.accBytes = nil, 0, 0 // an upstream failure discards the pending slice
			s.mu.Unlock()
			return Batch{}, err
		}
		var wait time.Duration
		if n := s.accN; n > 0 {
			ready := n >= s.max || s.final == io.EOF || s.maxWait == 0
			if !ready {
				wait = s.maxWait - s.clock.Now().Sub(s.accAt)
				ready = wait <= 0
			}
			if ready {
				var out Batch
				if len(s.acc) == n {
					out = NewBatch(s.acc)
				} else {
					out = SpooledBatch(n, s.accBytes)
				}
				s.acc, s.accN, s.accBytes, s.inFlight = nil, 0, 0, n
				s.seq++
				st := &s.stats
				st.Slices++
				st.Items += int64(n)
				st.Largest = max(st.Largest, n)
				switch {
				case n >= s.max:
					st.MaxFlushes++
				case s.final == io.EOF:
					st.EOFFlushes++
				default:
					st.WaitFlushes++
				}
				s.mu.Unlock()
				signal(s.room)
				return out, nil
			}
		} else if s.final == io.EOF {
			s.mu.Unlock()
			return Batch{}, io.EOF
		}
		s.mu.Unlock()
		var fire <-chan time.Time
		if wait > 0 {
			if timer == nil {
				// the slice's first item cannot change while we wait (only a
				// Read takes it), so one timer covers this whole Read
				timer = s.clock.NewTimer(wait)
			}
			fire = timer.C()
		}
		select {
		case <-s.changed:
		case <-fire:
			s.mu.Lock()
			// the wait is over, whatever a coarse clock says on the next look
			s.accAt = s.clock.Now().Add(-s.maxWait)
			s.mu.Unlock()
		case <-ctx.Done():
			return Batch{}, ctx.Err()
		}
	}
}

// CloseRead tells the upstream that nobody will read again, stops the helper
// and waits for it. A later Read returns ErrClosed. It is idempotent.
func (s *Slicer) CloseRead() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	cancel, done := s.cancel, s.pumpDone
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if rc, ok := s.r.(interface{ CloseRead() }); ok {
		rc.CloseRead()
	}
	if done != nil {
		<-done
	}
	s.mu.Lock()
	s.acc, s.accN, s.accBytes = nil, 0, 0
	s.mu.Unlock()
}
