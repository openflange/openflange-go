package stream

import (
	"context"
	"errors"
	"io"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/openflange/openflange-go/errs"
)

var bg = context.Background()

func num(i int) Item { return Raw([]byte(strconv.Itoa(i))) }

func TestPipeOrderAndEOF(t *testing.T) {
	p := NewPipe(4)
	if p.Capacity() != 4 {
		t.Fatalf("capacity %d", p.Capacity())
	}
	go func() {
		for i := 0; i < 100; i++ {
			if err := p.Write(bg, BatchOf(num(i))); err != nil {
				t.Errorf("write: %v", err)
			}
		}
		p.Close()
		p.Close() // idempotent
	}()
	items, err := ReadAll(bg, p)
	if err != nil || len(items) != 100 {
		t.Fatalf("ReadAll: %d %v", len(items), err)
	}
	for i, it := range items {
		if it.String() != strconv.Itoa(i) {
			t.Fatalf("item %d = %s", i, it)
		}
	}
	if _, err := p.Read(bg); err != io.EOF {
		t.Errorf("read after EOF: %v", err)
	}
	if hw := p.HighWater(); hw < 1 || hw > 4 {
		t.Errorf("high water %d outside 1..4", hw)
	}
}

func TestPipeDefaults(t *testing.T) {
	if NewPipe(0).Capacity() != DefaultPipeCapacity || NewPipe(-3).Capacity() != DefaultPipeCapacity {
		t.Error("capacity <= 0 must select the default")
	}
	p := NewPipe(1)
	if err := p.Write(bg, Batch{}); err != nil || p.Buffered() != 0 {
		t.Errorf("empty batches are ignored: %v %d", err, p.Buffered())
	}
}

func TestPipeBackpressure(t *testing.T) {
	p := NewPipe(2)
	for i := 0; i < 2; i++ {
		if err := p.Write(bg, BatchOf(num(i))); err != nil {
			t.Fatal(err)
		}
	}
	if p.Buffered() != 2 || p.HighWater() != 2 {
		t.Fatalf("buffered %d high %d", p.Buffered(), p.HighWater())
	}
	wrote := make(chan error, 1)
	go func() { wrote <- p.Write(bg, BatchOf(num(2))) }()
	select {
	case err := <-wrote:
		t.Fatalf("write into a full pipe must block, returned %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if b, err := p.Read(bg); err != nil || b.At(0).String() != "0" {
		t.Fatalf("read: %v", err)
	}
	select {
	case err := <-wrote:
		if err != nil {
			t.Fatalf("unblocked write: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("write did not unblock after a read")
	}
	if p.HighWater() > p.Capacity() {
		t.Errorf("high water %d exceeds capacity %d: the pipe must never buffer more", p.HighWater(), p.Capacity())
	}
}

func TestPipeWriteCancel(t *testing.T) {
	p := NewPipe(1)
	p.Write(bg, BatchOf(num(0)))
	ctx, cancel := context.WithCancel(bg)
	done := make(chan error, 1)
	go func() { done <- p.Write(ctx, BatchOf(num(1))) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked write ignored cancellation")
	}
}

func TestPipeReadCancel(t *testing.T) {
	p := NewPipe(1)
	ctx, cancel := context.WithTimeout(bg, 30*time.Millisecond)
	defer cancel()
	if _, err := p.Read(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v", err)
	}
}

func TestPipeCloseRead(t *testing.T) {
	p := NewPipe(1)
	p.Write(bg, BatchOf(num(0)))
	done := make(chan error, 1)
	go func() { done <- p.Write(bg, BatchOf(num(1))) }()
	time.Sleep(20 * time.Millisecond)
	if p.ReadClosed() {
		t.Error("ReadClosed before CloseRead")
	}
	p.CloseRead()
	p.CloseRead() // idempotent
	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Errorf("pending write: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pending write not released by CloseRead")
	}
	if err := p.Write(bg, BatchOf(num(2))); !errors.Is(err, ErrClosed) {
		t.Errorf("later write: %v", err)
	}
	if !p.ReadClosed() {
		t.Error("ReadClosed after CloseRead")
	}
}

func TestPipeCloseWithError(t *testing.T) {
	p := NewPipe(4)
	p.Write(bg, BatchOf(num(1)))
	boom := errs.New(errs.Runtime, "boom")
	p.CloseWithError(boom)
	p.CloseWithError(errors.New("ignored"))
	if b, err := p.Read(bg); err != nil || b.Len() != 1 {
		t.Fatalf("buffered data must be delivered before the error: %v", err)
	}
	if _, err := p.Read(bg); err != boom {
		t.Errorf("got %v", err)
	}
	if _, err := p.Read(bg); err != boom {
		t.Errorf("error must be sticky, got %v", err)
	}
}

func TestPipeConcurrentStress(t *testing.T) {
	p := NewPipe(3)
	const n = 5000
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < n; i++ {
			if err := p.Write(bg, BatchOf(num(i), num(i))); err != nil {
				t.Errorf("write %d: %v", i, err)
				return
			}
		}
		p.Close()
	}()
	var c Counter
	next := 0
	for {
		b, err := p.Read(bg)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		c.Add(b)
		if b.At(0).String() != strconv.Itoa(next) {
			t.Fatalf("out of order: got %s want %d", b.At(0), next)
		}
		next++
	}
	wg.Wait()
	if c.Records() != 2*n || c.Bytes() == 0 || p.HighWater() > 3 {
		t.Errorf("records %d bytes %d high %d", c.Records(), c.Bytes(), p.HighWater())
	}
}

func TestSliceReaders(t *testing.T) {
	if _, err := Empty().Read(bg); err != io.EOF {
		t.Errorf("Empty: %v", err)
	}
	items := make([]Item, 600)
	for i := range items {
		items[i] = num(i)
	}
	r := FromItems(items...)
	var sizes []int
	total := 0
	for {
		b, err := r.Read(bg)
		if err == io.EOF {
			break
		}
		if b.Len() == 0 {
			t.Fatal("empty batch with nil error")
		}
		sizes = append(sizes, b.Len())
		total += b.Len()
	}
	if total != 600 || sizes[0] != MaxBatchItems || len(sizes) != 3 {
		t.Errorf("sizes %v", sizes)
	}
	got, err := ReadAll(bg, FromBatches(BatchOf(num(1)), Batch{}, BatchOf(num(2), num(3))))
	if err != nil || len(got) != 3 {
		t.Errorf("FromBatches: %v %v", got, err)
	}
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if _, err := FromItems(num(1)).Read(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled read: %v", err)
	}
	if _, err := ReadAll(bg, ReaderFunc(func(context.Context) (Batch, error) { return Batch{}, errs.New(errs.Format, "bad") })); errs.CodeOf(err) != errs.Format {
		t.Errorf("ReadAll error: %v", err)
	}
}

func TestCollectorCopyDiscard(t *testing.T) {
	var c Collector
	n, err := Copy(bg, &c, FromItems(num(1), num(2), num(3)))
	if err != nil || n != 3 {
		t.Fatalf("Copy: %d %v", n, err)
	}
	if got := c.Strings(); len(got) != 3 || got[2] != "3" {
		t.Errorf("Strings: %v", got)
	}
	cp := c.Items()
	cp[0] = num(99)
	if c.Items()[0].String() != "1" {
		t.Error("Items must return a copy")
	}
	lim := &Collector{Limit: 2}
	if _, err := Copy(bg, lim, FromItems(num(1), num(2), num(3))); errs.CodeOf(err) != errs.Resource {
		t.Errorf("limit: %v", err)
	}
	if n, err := Copy(bg, Discard, FromItems(num(1), num(2))); err != nil || n != 2 {
		t.Errorf("Discard: %d %v", n, err)
	}
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if err := Discard.Write(ctx, BatchOf(num(1))); !errors.Is(err, context.Canceled) {
		t.Errorf("Discard on a cancelled context: %v", err)
	}
	closed := WriterFunc(func(context.Context, Batch) error { return ErrClosed })
	if _, err := Copy(bg, closed, FromItems(num(1))); !errors.Is(err, ErrClosed) {
		t.Errorf("Copy must surface ErrClosed: %v", err)
	}
	fail := ReaderFunc(func(context.Context) (Batch, error) { return Batch{}, errors.New("src") })
	if _, err := Copy(bg, &c, fail); err == nil {
		t.Error("Copy must surface reader errors")
	}
}

func TestBatcher(t *testing.T) {
	var sizes []int
	w := WriterFunc(func(_ context.Context, b Batch) error { sizes = append(sizes, b.Len()); return nil })
	b := NewBatcher(w, 3)
	for i := 0; i < 7; i++ {
		if err := b.Add(bg, num(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Flush(bg); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(bg); err != nil { // nothing pending
		t.Fatal(err)
	}
	if len(sizes) != 3 || sizes[0] != 3 || sizes[1] != 3 || sizes[2] != 1 {
		t.Errorf("sizes %v", sizes)
	}
	sizes = nil
	d := NewBatcher(w, 0)
	for i := 0; i < MaxBatchItems+1; i++ {
		d.Add(bg, num(i))
	}
	d.Flush(bg)
	if len(sizes) != 2 || sizes[0] != MaxBatchItems {
		t.Errorf("default max: %v", sizes)
	}
	// a batch handed downstream must not be overwritten by later Adds
	var kept []Batch
	k := NewBatcher(WriterFunc(func(_ context.Context, b Batch) error { kept = append(kept, b); return nil }), 2)
	for i := 0; i < 6; i++ {
		k.Add(bg, num(i))
	}
	for i, kb := range kept {
		if kb.At(0).String() != strconv.Itoa(2*i) || kb.At(1).String() != strconv.Itoa(2*i+1) {
			t.Errorf("batch %d was mutated after delivery: %v", i, kb)
		}
	}
	bad := NewBatcher(WriterFunc(func(context.Context, Batch) error { return ErrClosed }), 1)
	if err := bad.Add(bg, num(1)); !errors.Is(err, ErrClosed) {
		t.Errorf("Add must surface write errors: %v", err)
	}
}
