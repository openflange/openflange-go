package stream_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/openflange/openflange-go/internal/fakeclock"
	"github.com/openflange/openflange-go/stream"
)

func nums(from, n int) []stream.Item {
	out := make([]stream.Item, n)
	for i := range out {
		out[i] = stream.Raw([]byte(fmt.Sprint(from + i)))
	}
	return out
}

type read struct {
	b   stream.Batch
	err error
}

// readAsync starts one Read on its own goroutine.
func readAsync(ctx context.Context, s *stream.Slicer) <-chan read {
	ch := make(chan read, 1)
	go func() {
		b, err := s.Read(ctx)
		ch <- read{b, err}
	}()
	return ch
}

func mustGet(t *testing.T, ch <-chan read) read {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("Read did not return")
		return read{}
	}
}

func mustBlock(t *testing.T, ch <-chan read) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("Read returned early: %d items, err %v", r.b.Len(), r.err)
	case <-time.After(3 * time.Millisecond):
	}
}

func texts(b stream.Batch) []string {
	var out []string
	for _, it := range b.All() {
		out = append(out, string(it.Bytes()))
	}
	return out
}

func write(t *testing.T, p *stream.Pipe, items ...stream.Item) {
	t.Helper()
	if err := p.Write(context.Background(), stream.NewBatch(items)); err != nil {
		t.Fatal(err)
	}
}

// Trigger 1: maxItems reached delivers immediately, without the clock moving.
func TestSlicerDeliversWhenFull(t *testing.T) {
	clock := fakeclock.New()
	p := stream.NewPipe(8)
	s := stream.NewSlicer(p, 3, time.Hour, stream.SlicerOptions{Clock: clock})
	defer s.CloseRead()
	ctx := context.Background()
	write(t, p, nums(0, 2)...)
	write(t, p, nums(2, 3)...)
	r := mustGet(t, readAsync(ctx, s))
	if r.err != nil || fmt.Sprint(texts(r.b)) != "[0 1 2]" {
		t.Fatalf("first slice: %v %v", texts(r.b), r.err)
	}
	// the remaining two items are not a full slice: the reader waits
	ch := readAsync(ctx, s)
	mustBlock(t, ch)
	write(t, p, nums(5, 4)...)
	r = mustGet(t, ch)
	if r.err != nil || fmt.Sprint(texts(r.b)) != "[3 4 5]" {
		t.Fatalf("second slice: %v %v", texts(r.b), r.err)
	}
	r = mustGet(t, readAsync(ctx, s))
	if fmt.Sprint(texts(r.b)) != "[6 7 8]" {
		t.Fatalf("third slice: %v", texts(r.b))
	}
	if s.LargestSlice() != 3 {
		t.Errorf("largest slice %d, want 3", s.LargestSlice())
	}
}

// Trigger 2: a slow source. The slice is delivered when maxWait has elapsed
// since the first pending item arrived — not before, and without real waiting.
func TestSlicerDeliversAfterMaxWait(t *testing.T) {
	clock := fakeclock.New()
	p := stream.NewPipe(8)
	s := stream.NewSlicer(p, 100, 500*time.Millisecond, stream.SlicerOptions{Clock: clock})
	defer s.CloseRead()
	ctx := context.Background()
	ch := readAsync(ctx, s)
	mustBlock(t, ch) // nothing pending: no timer, just waiting for input
	if clock.Created() != 0 {
		t.Fatalf("a timer was started with nothing pending")
	}
	write(t, p, nums(0, 1)...)
	if !clock.AwaitTimers(1, 5*time.Second) {
		t.Fatal("the reader never started its wait timer")
	}
	clock.Advance(200 * time.Millisecond)
	write(t, p, nums(1, 2)...) // more items arrive during the wait; the timer is not restarted
	clock.Advance(299 * time.Millisecond)
	mustBlock(t, ch)
	clock.Advance(time.Millisecond) // 500 ms since the first item
	r := mustGet(t, ch)
	if r.err != nil || r.b.Len() < 1 || r.b.Len() > 3 || texts(r.b)[0] != "0" {
		t.Fatalf("slice after the wait: %v %v", texts(r.b), r.err)
	}
	got := texts(r.b)
	// whatever was not in that slice comes next, in order
	p.Close()
	for {
		r = mustGet(t, readAsync(ctx, s))
		if r.err == io.EOF {
			break
		}
		if r.err != nil {
			t.Fatal(r.err)
		}
		got = append(got, texts(r.b)...)
	}
	if fmt.Sprint(got) != "[0 1 2]" {
		t.Fatalf("items: %v", got)
	}
	if clock.Active() != 0 {
		t.Errorf("%d timers were not stopped", clock.Active())
	}
}

// The wait runs from the arrival of the first pending item, also when that
// item was left over from an upstream batch while the consumer was busy.
func TestSlicerWaitCountsFromArrival(t *testing.T) {
	clock := fakeclock.New()
	p := stream.NewPipe(8)
	s := stream.NewSlicer(p, 3, 100*time.Millisecond, stream.SlicerOptions{Clock: clock})
	defer s.CloseRead()
	ctx := context.Background()
	write(t, p, nums(0, 5)...)
	r := mustGet(t, readAsync(ctx, s))
	if fmt.Sprint(texts(r.b)) != "[0 1 2]" {
		t.Fatalf("first slice: %v", texts(r.b))
	}
	clock.Advance(100 * time.Millisecond) // the consumer was busy for the whole wait
	r = mustGet(t, readAsync(ctx, s))     // must not wait again
	if fmt.Sprint(texts(r.b)) != "[3 4]" {
		t.Fatalf("second slice: %v", texts(r.b))
	}
	if clock.Created() != 0 {
		t.Errorf("a timer was created although the wait had already elapsed")
	}
}

// Trigger 3: end of input delivers the remainder at once; never an empty slice.
func TestSlicerDeliversRemainderAtEOF(t *testing.T) {
	clock := fakeclock.New()
	p := stream.NewPipe(8)
	s := stream.NewSlicer(p, 10, time.Hour, stream.SlicerOptions{Clock: clock})
	defer s.CloseRead()
	ctx := context.Background()
	write(t, p, nums(0, 4)...)
	p.Close()
	r := mustGet(t, readAsync(ctx, s))
	if r.err != nil || fmt.Sprint(texts(r.b)) != "[0 1 2 3]" {
		t.Fatalf("remainder: %v %v", texts(r.b), r.err)
	}
	for i := 0; i < 2; i++ {
		if r = mustGet(t, readAsync(ctx, s)); r.err != io.EOF || r.b.Len() != 0 {
			t.Fatalf("after the remainder: %d items, %v", r.b.Len(), r.err)
		}
	}
}

func TestSlicerEmptyInput(t *testing.T) {
	for _, wait := range []time.Duration{0, time.Hour} {
		s := stream.NewSlicer(stream.Empty(), 10, wait, stream.SlicerOptions{Clock: fakeclock.New()})
		b, err := s.Read(context.Background())
		if err != io.EOF || b.Len() != 0 {
			t.Fatalf("maxWait %v: %d items, %v", wait, b.Len(), err)
		}
		s.CloseRead()
	}
}

// maxWait 0: a lone record is never delayed, and no timer is ever created.
func TestSlicerZeroWaitNeverDelays(t *testing.T) {
	clock := fakeclock.New()
	p := stream.NewPipe(8)
	s := stream.NewSlicer(p, 100, 0, stream.SlicerOptions{Clock: clock})
	defer s.CloseRead()
	ctx := context.Background()
	ch := readAsync(ctx, s)
	write(t, p, nums(0, 1)...) // the producer stays open and sends nothing more
	r := mustGet(t, ch)
	if r.err != nil || fmt.Sprint(texts(r.b)) != "[0]" {
		t.Fatalf("lone record: %v %v", texts(r.b), r.err)
	}
	// several queued upstream batches are available immediately: they may be
	// combined, up to maxItems, but never delayed
	for i := 0; i < 4; i++ {
		write(t, p, nums(1+i*2, 2)...)
	}
	var got []string
	for len(got) < 8 {
		r = mustGet(t, readAsync(ctx, s))
		if r.err != nil || r.b.Len() == 0 {
			t.Fatalf("read: %d items, %v", r.b.Len(), r.err)
		}
		got = append(got, texts(r.b)...)
	}
	if fmt.Sprint(got) != "[1 2 3 4 5 6 7 8]" {
		t.Fatalf("items: %v", got)
	}
	if clock.Created() != 0 {
		t.Errorf("maxWait 0 created %d timers", clock.Created())
	}
}

// With maxWait 0 an upstream batch larger than maxItems is cut, never exceeded.
func TestSlicerCutsLargeUpstreamBatches(t *testing.T) {
	s := stream.NewSlicer(stream.FromItems(nums(0, 600)...), 100, 0)
	defer s.CloseRead()
	total := 0
	for {
		b, err := s.Read(context.Background())
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if b.Len() < 1 || b.Len() > 100 {
			t.Fatalf("slice of %d items", b.Len())
		}
		for _, it := range b.All() {
			if string(it.Bytes()) != fmt.Sprint(total) {
				t.Fatalf("item %d is %s", total, it.Bytes())
			}
			total++
		}
	}
	if total != 600 {
		t.Fatalf("%d items", total)
	}
}

// Property: for random upstream splits, sizes and waits the slicer preserves
// every item in order, and every slice has 1..maxItems items.
func TestSlicerPropertyOrderAndBounds(t *testing.T) {
	rng := rand.New(rand.NewSource(20261203))
	for round := 0; round < 300; round++ {
		n := rng.Intn(400)
		max := 1 + rng.Intn(40)
		wait := time.Duration(rng.Intn(2)) * time.Hour // 0, or "forever" on a clock that never moves
		var batches []stream.Batch
		for left, from := n, 0; left > 0; {
			k := 1 + rng.Intn(min(left, 70))
			batches = append(batches, stream.NewBatch(nums(from, k)))
			from, left = from+k, left-k
		}
		s := stream.NewSlicer(stream.FromBatches(batches...), max, wait, stream.SlicerOptions{Clock: fakeclock.New()})
		next := 0
		for {
			b, err := s.Read(context.Background())
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if b.Len() < 1 || b.Len() > max {
				t.Fatalf("round %d: slice of %d items with maxItems %d", round, b.Len(), max)
			}
			for _, it := range b.All() {
				if string(it.Bytes()) != fmt.Sprint(next) {
					t.Fatalf("round %d: item %d is %s", round, next, it.Bytes())
				}
				next++
			}
		}
		if next != n {
			t.Fatalf("round %d: %d of %d items", round, next, n)
		}
		if s.LargestSlice() > max {
			t.Fatalf("round %d: largest slice %d > %d", round, s.LargestSlice(), max)
		}
		if wait > 0 && n >= max && s.LargestSlice() != max {
			// with an unlimited wait every slice but the last is full
			t.Fatalf("round %d: largest slice %d, want %d", round, s.LargestSlice(), max)
		}
		s.CloseRead()
	}
}

// Two slots: while the consumer processes a slice, arrivals accumulate in the
// next one; its size reflects what arrived meanwhile.
func TestSlicerAccumulatesWhileConsumerBusy(t *testing.T) {
	clock := fakeclock.New()
	p := stream.NewPipe(64)
	s := stream.NewSlicer(p, 10, time.Second, stream.SlicerOptions{Clock: clock})
	defer s.CloseRead()
	ctx := context.Background()
	write(t, p, nums(0, 10)...)
	if r := mustGet(t, readAsync(ctx, s)); r.b.Len() != 10 {
		t.Fatalf("first slice: %d", r.b.Len())
	}
	// the consumer is now "processing"; seven items arrive in three writes
	write(t, p, nums(10, 3)...)
	write(t, p, nums(13, 2)...)
	write(t, p, nums(15, 2)...)
	awaitPending(t, s, 7)
	clock.Advance(time.Second) // the wait of the second slice expires during processing
	// ... and it keeps growing until the consumer asks
	write(t, p, nums(17, 1)...)
	awaitPending(t, s, 8)
	r := mustGet(t, readAsync(ctx, s)) // delivered at once: no timer needed
	if fmt.Sprint(texts(r.b)) != "[10 11 12 13 14 15 16 17]" {
		t.Fatalf("second slice: %v", texts(r.b))
	}
	if clock.Created() != 0 {
		t.Errorf("%d timers were created; both slices were ready when asked for", clock.Created())
	}
	if s.HighWater() != 18 {
		t.Errorf("high water %d, want 18 (10 in flight + 8 accumulating)", s.HighWater())
	}
}

func awaitPending(t *testing.T, s *stream.Slicer, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for s.Pending() != n {
		if time.Now().After(deadline) {
			t.Fatalf("accumulating slice has %d items, want %d", s.Pending(), n)
		}
		time.Sleep(200 * time.Microsecond)
	}
}

// The wait clock of a slice starts at its first item, also when that item
// arrives while the previous slice is in flight: the remaining wait is what
// is left of maxWait, not a fresh maxWait.
func TestSlicerWaitStartsAtFirstItemDuringProcessing(t *testing.T) {
	clock := fakeclock.New()
	p := stream.NewPipe(64)
	s := stream.NewSlicer(p, 10, time.Second, stream.SlicerOptions{Clock: clock})
	defer s.CloseRead()
	ctx := context.Background()
	write(t, p, nums(0, 10)...)
	mustGet(t, readAsync(ctx, s))
	write(t, p, nums(10, 1)...) // arrives during processing
	awaitPending(t, s, 1)
	clock.Advance(700 * time.Millisecond) // processing took 700 ms
	ch := readAsync(ctx, s)
	if !clock.AwaitTimers(1, 5*time.Second) {
		t.Fatal("no timer")
	}
	clock.Advance(299 * time.Millisecond)
	mustBlock(t, ch)
	clock.Advance(time.Millisecond)
	if r := mustGet(t, ch); fmt.Sprint(texts(r.b)) != "[10]" {
		t.Fatalf("slice: %v", texts(r.b))
	}
}

// When the accumulating slice is full and the consumer is still busy the
// helper stops reading: upstream blocks, and the two slots never hold more
// than 2 × maxItems items.
func TestSlicerBackpressureAndTwoSlotBound(t *testing.T) {
	const max = 5
	p := stream.NewPipe(2)
	s := stream.NewSlicer(p, max, time.Hour, stream.SlicerOptions{Clock: fakeclock.New()})
	defer s.CloseRead()
	ctx := context.Background()
	wrote := make(chan int, 100)
	wctx, stop := context.WithCancel(ctx)
	wdone := make(chan struct{})
	go func() { // a fast producer: 3 items per batch, as fast as it can
		defer close(wdone)
		for i := 0; ; i++ {
			if err := p.Write(wctx, stream.NewBatch(nums(i*3, 3))); err != nil {
				return
			}
			wrote <- i
		}
	}()
	if r := mustGet(t, readAsync(ctx, s)); r.b.Len() != max {
		t.Fatalf("first slice: %d", r.b.Len())
	}
	// consumer busy: the next slice fills to max, then everything stops
	awaitPending(t, s, max)
	time.Sleep(5 * time.Millisecond)
	n := len(wrote)
	time.Sleep(5 * time.Millisecond)
	if len(wrote) != n {
		t.Fatalf("the producer kept writing while both slots were full (%d → %d batches)", n, len(wrote))
	}
	// 2 slices (10 items) in the slots + ≤1 batch in the helper's hand + 2 queued + 1 blocked
	if n > 4+1+2 {
		t.Fatalf("%d batches were accepted with both slots full", n)
	}
	if s.Pending() != max || s.HighWater() != 2*max {
		t.Fatalf("pending %d, high water %d", s.Pending(), s.HighWater())
	}
	next := max
	for i := 0; i < 20; i++ { // drain a while: order holds, the bound holds
		r := mustGet(t, readAsync(ctx, s))
		for _, x := range texts(r.b) {
			if x != fmt.Sprint(next) {
				t.Fatalf("item %s, want %d", x, next)
			}
			next++
		}
	}
	if s.HighWater() > 2*max {
		t.Fatalf("high water %d > %d", s.HighWater(), 2*max)
	}
	stop()
	<-wdone
}

// EOF while the consumer is busy: the remainder is delivered on the next
// Read without waiting.
func TestSlicerEOFDuringProcessing(t *testing.T) {
	clock := fakeclock.New()
	p := stream.NewPipe(8)
	s := stream.NewSlicer(p, 4, time.Hour, stream.SlicerOptions{Clock: clock})
	defer s.CloseRead()
	ctx := context.Background()
	write(t, p, nums(0, 4)...)
	mustGet(t, readAsync(ctx, s))
	write(t, p, nums(4, 2)...)
	p.Close()
	awaitPending(t, s, 2)
	if r := mustGet(t, readAsync(ctx, s)); fmt.Sprint(texts(r.b)) != "[4 5]" {
		t.Fatalf("remainder: %v", texts(r.b))
	}
	if r := mustGet(t, readAsync(ctx, s)); r.err != io.EOF {
		t.Fatalf("err %v", r.err)
	}
	if clock.Created() != 0 {
		t.Error("a timer was created")
	}
}

// Spool sees every item of every slice, in order, before the slice is
// delivered.
func TestSlicerSpool(t *testing.T) {
	var mu sync.Mutex
	spooled := map[int][]string{}
	s := stream.NewSlicer(stream.FromItems(nums(0, 25)...), 10, 0, stream.SlicerOptions{Spool: func(k int, items []stream.Item) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		for _, it := range items {
			spooled[k] = append(spooled[k], string(it.Bytes()))
		}
		return false, nil
	}})
	defer s.CloseRead()
	for k := 0; ; k++ {
		b, err := s.Read(context.Background())
		if err == io.EOF {
			break
		}
		mu.Lock()
		got := fmt.Sprint(spooled[k])
		mu.Unlock()
		if got != fmt.Sprint(texts(b)) {
			t.Fatalf("slice %d: spooled %s, delivered %v", k, got, texts(b))
		}
	}
	boom := errors.New("disk full")
	f := stream.NewSlicer(stream.FromItems(nums(0, 3)...), 10, 0, stream.SlicerOptions{Spool: func(int, []stream.Item) (bool, error) { return false, boom }})
	defer f.CloseRead()
	if _, err := f.Read(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("err %v", err)
	}
}

// Cancellation unblocks a reader that is waiting on its timer.
func TestSlicerCancelDuringWait(t *testing.T) {
	clock := fakeclock.New()
	p := stream.NewPipe(8)
	s := stream.NewSlicer(p, 100, time.Hour, stream.SlicerOptions{Clock: clock})
	ctx, cancel := context.WithCancel(context.Background())
	write(t, p, nums(0, 1)...)
	ch := readAsync(ctx, s)
	if !clock.AwaitTimers(1, 5*time.Second) {
		t.Fatal("the reader never started its wait timer")
	}
	cancel()
	if r := mustGet(t, ch); !errors.Is(r.err, context.Canceled) {
		t.Fatalf("err %v", r.err)
	}
	s.CloseRead()
	s.CloseRead() // idempotent
	if clock.Active() != 0 {
		t.Errorf("%d timers were not stopped", clock.Active())
	}
	if _, err := s.Read(context.Background()); !errors.Is(err, stream.ErrClosed) {
		t.Errorf("Read after CloseRead: %v", err)
	}
	if !p.ReadClosed() {
		t.Error("CloseRead was not passed on to the source")
	}
}

// CloseRead while the helper is blocked on an idle source must not leak it
// (goleak runs in TestMain).
func TestSlicerCloseWhileIdle(t *testing.T) {
	p := stream.NewPipe(1)
	s := stream.NewSlicer(p, 10, 0)
	ctx, cancel := context.WithCancel(context.Background())
	ch := readAsync(ctx, s)
	mustBlock(t, ch)
	cancel()
	mustGet(t, ch)
	s.CloseRead()
	// never read at all
	stream.NewSlicer(stream.NewPipe(1), 10, 0).CloseRead()
}

func TestSlicerUpstreamFailure(t *testing.T) {
	p := stream.NewPipe(8)
	s := stream.NewSlicer(p, 10, time.Hour, stream.SlicerOptions{Clock: fakeclock.New()})
	defer s.CloseRead()
	boom := errors.New("boom")
	write(t, p, nums(0, 2)...)
	p.CloseWithError(boom)
	if r := mustGet(t, readAsync(context.Background(), s)); !errors.Is(r.err, boom) {
		t.Fatalf("err %v (%d items)", r.err, r.b.Len())
	}
}

func TestSlicerArgumentClamping(t *testing.T) {
	s := stream.NewSlicer(stream.FromItems(nums(0, 3)...), 0, -time.Second)
	defer s.CloseRead()
	if s.MaxItems() != 1 || s.MaxWait() != 0 {
		t.Fatalf("clamped to %d, %v", s.MaxItems(), s.MaxWait())
	}
	b, err := s.Read(context.Background())
	if err != nil || b.Len() != 1 {
		t.Fatalf("%d items, %v", b.Len(), err)
	}
}

// A Spool that keeps the items takes them out of memory: Read returns
// batches that carry counts only, and the statistics still count items.
func TestSlicerSpoolKeepsItems(t *testing.T) {
	var mu sync.Mutex
	files := map[int][]string{}
	s := stream.NewSlicer(stream.FromItems(nums(100, 25)...), 10, 0, stream.SlicerOptions{Spool: func(k int, items []stream.Item) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		for _, it := range items {
			files[k] = append(files[k], string(it.Bytes()))
		}
		return true, nil
	}})
	defer s.CloseRead()
	var sizes []int
	total := 0
	for k := 0; ; k++ {
		b, err := s.Read(context.Background())
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		n := len(files[k])
		mu.Unlock()
		if !b.Spooled() || b.Len() != n || b.Bytes() != 3*n || len(b.Items()) != 0 {
			t.Fatalf("slice %d: %v spooled=%v, file has %d items", k, b, b.Spooled(), n)
		}
		for range b.All() {
			t.Fatal("a spooled batch has no items in memory")
		}
		sizes = append(sizes, b.Len())
		total += b.Len()
	}
	if total != 25 || sizes[0] != 10 {
		t.Fatalf("sizes %v", sizes)
	}
	st := s.Stats()
	if st.Items != 25 || st.Slices != len(sizes) || st.Largest != 10 || st.MaxFlushes+st.WaitFlushes+st.EOFFlushes != st.Slices {
		t.Fatalf("stats %+v for %v", st, sizes)
	}
}

// Stats names why every slice was delivered: full, waited, or end of input.
func TestSlicerStats(t *testing.T) {
	clock := fakeclock.New()
	p := stream.NewPipe(8)
	s := stream.NewSlicer(p, 3, time.Second, stream.SlicerOptions{Clock: clock})
	defer s.CloseRead()
	ctx := context.Background()
	write(t, p, nums(0, 3)...) // full
	if r := mustGet(t, readAsync(ctx, s)); r.b.Len() != 3 {
		t.Fatalf("full: %v", r.b)
	}
	write(t, p, nums(3, 2)...) // waited
	ch := readAsync(ctx, s)
	if !clock.AwaitTimers(1, 5*time.Second) {
		t.Fatal("no timer")
	}
	clock.Advance(time.Second)
	if r := mustGet(t, ch); r.b.Len() != 2 {
		t.Fatalf("waited: %v", r.b)
	}
	write(t, p, nums(5, 1)...) // remainder
	p.Close()
	if r := mustGet(t, readAsync(ctx, s)); r.b.Len() != 1 {
		t.Fatalf("remainder: %v", r.b)
	}
	if r := mustGet(t, readAsync(ctx, s)); r.err != io.EOF {
		t.Fatalf("err %v", r.err)
	}
	got := s.Stats()
	if got.HighWater < 3 || got.HighWater > 6 { // 3, or more when an item arrived while the previous slice was in flight
		t.Fatalf("high water %d", got.HighWater)
	}
	got.HighWater = 0
	if want := (stream.SlicerStats{Slices: 3, Items: 6, Largest: 3, MaxFlushes: 1, WaitFlushes: 1, EOFFlushes: 1}); got != want {
		t.Fatalf("stats %+v, want %+v", got, want)
	}
}
