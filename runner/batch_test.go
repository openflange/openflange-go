package runner_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/fakeclock"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

// slicesPipe is a Starlark batch pipe that emits one value per slice: the
// list of the slice's items. So the output shows exactly how the input was
// sliced.
func slicesPipe(t testing.TB, batch string) string {
	return project(t, map[string]string{
		"OPENFLANGE.md": "---\nspec: openflange.org/pipe/v0.1\nid: slices\nversion: 0.1.0\nbatch: " + batch +
			"\ninputs: {in: {kind: values}}\noutputs: {out: {kind: values}}\n" +
			"implementation: {type: script, language: starlark, path: s.star}\n---\n# Slices\n" + attribution,
		"s.star": "def process_batch(items, params):\n    return [items]\n"})
}

func seq(from, n int) []stream.Item {
	out := make([]stream.Item, n)
	for i := range out {
		out[i] = stream.Raw([]byte(fmt.Sprint(from + i)))
	}
	return out
}

// feed is a source the test pushes batches into.
type feed struct{ ch chan stream.Batch }

func newFeed() *feed { return &feed{ch: make(chan stream.Batch)} }

func (f *feed) Read(ctx context.Context) (stream.Batch, error) {
	select {
	case b, ok := <-f.ch:
		if !ok {
			return stream.Batch{}, io.EOF
		}
		return b, nil
	case <-ctx.Done():
		return stream.Batch{}, ctx.Err()
	}
}

func (f *feed) push(items ...stream.Item) { f.ch <- stream.NewBatch(items) }

// tryPush reports whether the node accepted the batch within a short time.
func (f *feed) tryPush(items ...stream.Item) bool {
	select {
	case f.ch <- stream.NewBatch(items):
		return true
	case <-time.After(10 * time.Millisecond):
		return false
	}
}

// gate is the pipe's consumer. Every slice the pipe finished shows up on
// seen; with hold set, the pipe then stays busy (its output write blocks)
// until release is called — a deliberately slow pipe.
type gate struct {
	seen    chan string
	hold    atomic.Bool
	release chan struct{}
}

func newGate() *gate { return &gate{seen: make(chan string, 1024), release: make(chan struct{})} }

func (g *gate) Write(ctx context.Context, b stream.Batch) error {
	for _, it := range b.All() {
		g.seen <- string(it.Bytes())
		if g.hold.Load() {
			select {
			case <-g.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

func (g *gate) await(t *testing.T) string {
	t.Helper()
	select {
	case s := <-g.seen:
		return s
	case <-time.After(5 * time.Second):
		t.Fatal("no slice was delivered")
		return ""
	}
}

func (g *gate) none(t *testing.T) {
	t.Helper()
	select {
	case s := <-g.seen:
		t.Fatalf("a slice was delivered early: %s", s)
	case <-time.After(3 * time.Millisecond):
	}
}

type runResult struct {
	rep *runner.Report
	err error
}

func start(ctx context.Context, eng *openflange.Engine, plan *planT, clock stream.Clock, src stream.Reader, out stream.Writer) chan runResult {
	done := make(chan runResult, 1)
	go func() {
		rep, err := eng.Run(ctx, plan, runner.Options{Clock: clock,
			Inputs: map[string]stream.Reader{"in": src}, Outputs: map[string]stream.Writer{"out": out}})
		done <- runResult{rep, err}
	}()
	return done
}

// The three triggers through a real run, with a slow source and an injected
// clock: full → immediately; wait elapsed → what accumulated; EOF → remainder.
func TestBatchModeDeliveryRule(t *testing.T) {
	eng := openflange.New()
	plan := compile(t, eng, slicesPipe(t, "{maxItems: 4, maxWaitMs: 1000}"), openflange.CompileOptions{})
	if b := plan.Nodes[0].Batch; b == nil || *b != (manifest.Batch{MaxItems: 4, MaxWaitMs: 1000}) {
		t.Fatalf("plan batch settings: %+v", b)
	}
	clock, src, out := fakeclock.New(), newFeed(), newGate()
	done := start(context.Background(), eng, plan, clock, src, out)

	// 1. maxItems reached: delivered at once, the clock has not moved
	src.push(seq(0, 4)...)
	if s := out.await(t); s != "[0,1,2,3]" {
		t.Fatalf("full slice: %s", s)
	}
	// 2. a slow source: two items, then nothing; delivered when maxWaitMs elapsed
	src.push(seq(4, 2)...)
	if !clock.AwaitTimers(1, 5*time.Second) {
		t.Fatal("no wait timer was started")
	}
	clock.Advance(999 * time.Millisecond)
	out.none(t)
	clock.Advance(time.Millisecond)
	if s := out.await(t); s != "[4,5]" {
		t.Fatalf("slice after maxWaitMs: %s", s)
	}
	// 3. end of input: the remainder, without waiting
	src.push(seq(6, 3)...)
	close(src.ch)
	if s := out.await(t); s != "[6,7,8]" {
		t.Fatalf("remainder: %s", s)
	}
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	// counters count items, not slices
	nr := r.rep.Nodes["slices"]
	if in, o := nr.Ports.Inputs["in"], nr.Ports.Outputs["out"]; in.Records != 9 || o.Records != 3 {
		t.Fatalf("counters: in %v out %v", in.Records, o.Records)
	}
	if clock.Active() != 0 {
		t.Errorf("%d timers left running", clock.Active())
	}
}

// maxWaitMs 0 (the default): a lone record is delivered without any timer.
func TestBatchModeZeroWaitNeverDelays(t *testing.T) {
	eng := openflange.New()
	plan := compile(t, eng, slicesPipe(t, "{maxItems: 100}"), openflange.CompileOptions{})
	clock, src, out := fakeclock.New(), newFeed(), newGate()
	done := start(context.Background(), eng, plan, clock, src, out)
	src.push(seq(0, 1)...)
	if s := out.await(t); s != "[0]" {
		t.Fatalf("lone record: %s", s)
	}
	src.push(seq(1, 1)...)
	if s := out.await(t); s != "[1]" {
		t.Fatalf("second lone record: %s", s)
	}
	close(src.ch)
	if r := <-done; r.err != nil {
		t.Fatal(r.err)
	}
	if clock.Created() != 0 {
		t.Errorf("maxWaitMs 0 created %d timers", clock.Created())
	}
}

// The two-slot model with a deliberately slow pipe: while it is busy with one
// slice the runner accumulates the next; a slice whose wait expired during
// processing is delivered the moment the pipe is free, with everything that
// arrived meanwhile; a full slice stops upstream; EOF delivers the remainder.
func TestBatchModeAccumulatesWhilePipeIsBusy(t *testing.T) {
	eng := openflange.New()
	plan := compile(t, eng, slicesPipe(t, "{maxItems: 6, maxWaitMs: 1000}"), openflange.CompileOptions{})
	clock, src, out := fakeclock.New(), newFeed(), newGate()
	done := start(context.Background(), eng, plan, clock, src, out)

	out.hold.Store(true)
	src.push(seq(0, 6)...)
	if s := out.await(t); s != "[0,1,2,3,4,5]" {
		t.Fatalf("first slice: %s", s)
	}
	// the pipe is busy with slice 1; items keep arriving
	src.push(seq(6, 2)...)
	src.push(seq(8, 1)...)
	clock.Advance(1500 * time.Millisecond) // slice 2's wait expires during processing
	src.push(seq(9, 1)...)                 // ... and it keeps growing
	time.Sleep(20 * time.Millisecond)      // let the helper place the last item (a push returns when it is taken)
	created := clock.Created()
	out.release <- struct{}{}
	if s := out.await(t); s != "[6,7,8,9]" { // delivered at once: four arrivals during processing
		t.Fatalf("second slice: %s", s)
	}
	if clock.Created() != created {
		t.Errorf("a timer was started for a slice that was ready when the pipe became free")
	}
	// the pipe is busy with slice 2: slice 3 fills to maxItems, then upstream blocks
	src.push(seq(10, 6)...)
	if !src.tryPush(seq(16, 3)...) { // the helper may hold one transport batch
		t.Fatal("the helper did not take one batch in hand")
	}
	if src.tryPush(seq(19, 1)...) {
		t.Fatal("upstream was not blocked although the accumulating slice is full and the pipe is busy")
	}
	out.release <- struct{}{}
	if s := out.await(t); s != "[10,11,12,13,14,15]" {
		t.Fatalf("third slice: %s", s)
	}
	// EOF while the pipe is busy with slice 3: the remainder follows without a wait
	close(src.ch)
	time.Sleep(20 * time.Millisecond)
	out.release <- struct{}{}
	if s := out.await(t); s != "[16,17,18]" {
		t.Fatalf("remainder: %s", s)
	}
	out.hold.Store(false)
	out.release <- struct{}{}
	if r := <-done; r.err != nil {
		t.Fatal(r.err)
	}
	if clock.Active() != 0 {
		t.Errorf("%d timers left running", clock.Active())
	}
}

// Cancelling the run while a node waits for more items, or while the pipe is
// busy and a slice accumulates, ends the run as cancelled; goleak (TestMain)
// checks that no goroutine or timer survives.
func TestBatchModeCancel(t *testing.T) {
	for _, busy := range []bool{false, true} {
		eng := openflange.New()
		plan := compile(t, eng, slicesPipe(t, "{maxItems: 3, maxWaitMs: 60000}"), openflange.CompileOptions{})
		clock, src, out := fakeclock.New(), newFeed(), newGate()
		ctx, cancel := context.WithCancel(context.Background())
		done := start(ctx, eng, plan, clock, src, out)
		if busy {
			out.hold.Store(true)
			src.push(seq(0, 3)...)
			out.await(t)
			src.push(seq(3, 2)...) // accumulating while the pipe is busy
		} else {
			src.push(seq(0, 2)...)
			if !clock.AwaitTimers(1, 5*time.Second) {
				t.Fatal("no wait timer was started")
			}
		}
		cancel()
		select {
		case r := <-done:
			if errs.CodeOf(r.err) != errs.Cancelled || r.rep.State != runner.Cancelled {
				t.Fatalf("busy=%v: err %v", busy, r.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("busy=%v: cancellation did not end the run", busy)
		}
		if clock.Active() != 0 {
			t.Errorf("busy=%v: %d timers left running", busy, clock.Active())
		}
	}
}

// Inside a pipeline: slices never exceed maxItems and bounded edges stay
// bounded with a fast source in front of a batch-mode node.
func TestBatchModeInPipelineBounded(t *testing.T) {
	eng := openflange.New()
	pipe := slicesPipe(t, "{maxItems: 7, maxWaitMs: 5}")
	dir := project(t, map[string]string{"pipeline.yaml": `spec: openflange.org/pipeline/v0.1
nodes:
  pass:
    pipe: std:skip
    inputs: {in: inputs.in}
    parameters: {count: 0}
  slices:
    pipe: ` + pipe + `
    inputs: {in: pass.outputs.out}
outputs:
  out: slices.outputs.out
`})
	plan := compile(t, eng, dir+"/pipeline.yaml", openflange.CompileOptions{})
	const n = 20000
	total := 0
	sink := stream.WriterFunc(func(ctx context.Context, b stream.Batch) error {
		for _, it := range b.All() {
			elems, _, _ := it.Elements()
			if len(elems) < 1 || len(elems) > 7 {
				return fmt.Errorf("slice of %d items with maxItems 7", len(elems))
			}
			total += len(elems)
		}
		return nil
	})
	rep, err := eng.Run(context.Background(), plan, runner.Options{PipeCapacity: 2,
		Inputs: map[string]stream.Reader{"in": generator(n, 16)}, Outputs: map[string]stream.Writer{"out": sink}})
	if err != nil {
		t.Fatal(err)
	}
	if total != n {
		t.Fatalf("%d of %d items were delivered", total, n)
	}
	for name, b := range rep.Buffers {
		if b.HighWater > b.Capacity {
			t.Errorf("edge %s: high water %d above capacity %d", name, b.HighWater, b.Capacity)
		}
	}
	// per-node batch statistics: only the node in batch mode has them, every
	// batch has exactly one flush reason and the two-slot bound holds
	if rep.Nodes["pass"].Batch != nil {
		t.Errorf("a node that is not in batch mode reports batch statistics")
	}
	b := rep.Nodes["slices"].Batch
	if b == nil || b.Batches < n/7 || b.MaxBatchItems != 7 || b.HighWaterItems > 14 || b.HighWaterItems < 7 ||
		b.WaitFlushes+b.MaxFlushes+b.EOFFlushes != b.Batches || b.EOFFlushes > 1 || b.MaxFlushes == 0 {
		t.Errorf("batch statistics: %+v", b)
	}
	if b != nil && math.Abs(b.AvgBatchItems*float64(b.Batches)-n) > float64(b.Batches)*0.01 {
		t.Errorf("avgBatchItems %v × %d batches is not %d items", b.AvgBatchItems, b.Batches, n)
	}
	js, _ := json.Marshal(rep.Nodes["slices"])
	for _, key := range []string{`"batch":{"batches":`, `"maxBatchItems":7`, `"avgBatchItems":`, `"waitFlushes":`, `"maxFlushes":`, `"eofFlushes":`, `"highWaterItems":`} {
		if !strings.Contains(string(js), key) {
			t.Errorf("node report lacks %s: %s", key, js)
		}
	}
}

// Property: a Starlark process_batch pipe gives the same output, in the same
// order, for every slice size and every split of its input.
func TestBatchModeOutputIndependentOfSlicing(t *testing.T) {
	dir := project(t, map[string]string{
		"OPENFLANGE.md": "---\nspec: openflange.org/pipe/v0.1\nid: expand\nversion: 0.1.0\nbatch: {maxItems: 64, maxWaitMs: 20}\n" +
			"inputs: {in: {kind: records}}\noutputs:\n  out: {kind: records}\n  odd: {kind: records, required: false}\n" +
			"implementation: {type: script, language: starlark, path: expand.star}\n---\n# Expand\n" + attribution,
		"expand.star": `
def process_batch(items, params):
    out = []
    for r in items:
        if r["id"] % 2 == 1:
            emit("odd", r["id"])
        for k in range(r["id"] % 3):          # 0, 1 or 2 outputs per item
            out.append({"id": r["id"], "k": k})
    return out
`})
	eng := openflange.New()
	rng := rand.New(rand.NewSource(7))
	const n = 700
	var ref, refOdd string
	for round := 0; round < 40; round++ {
		size := 1 + rng.Intn(64)
		wait := rng.Intn(2) * 20
		if round == 0 {
			size, wait = 1, 0
		}
		plan := compile(t, eng, dir, openflange.CompileOptions{Batch: &manifest.BatchOverride{MaxItems: &size, MaxWaitMs: &wait}})
		// a random split of the input into upstream batches
		var batches []stream.Batch
		for id := 0; id < n; {
			k := 1 + rng.Intn(90)
			var items []stream.Item
			for ; k > 0 && id < n; k, id = k-1, id+1 {
				items = append(items, stream.Raw([]byte(fmt.Sprintf(`{"id":%d}`, id))))
			}
			batches = append(batches, stream.NewBatch(items))
		}
		out, odd := &stream.Collector{}, &stream.Collector{}
		rep, err := eng.Run(context.Background(), plan, runner.Options{Clock: fakeclock.New(), // waits end at EOF or when full, never by time
			Inputs:  map[string]stream.Reader{"in": stream.FromBatches(batches...)},
			Outputs: map[string]stream.Writer{"out": out, "odd": odd}})
		if err != nil {
			t.Fatalf("round %d (maxItems %d): %v", round, size, err)
		}
		got, gotOdd := strings.Join(out.Strings(), "\n"), strings.Join(odd.Strings(), "\n")
		if round == 0 {
			ref, refOdd = got, gotOdd
			if len(out.Items()) != 699 || len(odd.Items()) != 350 {
				t.Fatalf("reference run: %d outputs, %d odd", len(out.Items()), len(odd.Items()))
			}
			continue
		}
		if got != ref || gotOdd != refOdd {
			t.Fatalf("round %d: output differs with maxItems %d, maxWaitMs %d", round, size, wait)
		}
		if r := rep.Nodes["expand"].Ports.Inputs["in"].Records; r != n {
			t.Fatalf("round %d: input counter %d", round, r)
		}
	}
}

// A function-like batch-mode pipe can still be called as a scalar function,
// and a call is never held back for maxWaitMs.
func TestBatchModeFuncCall(t *testing.T) {
	dir := project(t, map[string]string{
		"OPENFLANGE.md": "---\nspec: openflange.org/pipe/v0.1\nid: up\nversion: 0.1.0\ncardinality: one-to-one\ndeterministic: true\n" +
			"batch: {maxItems: 50, maxWaitMs: 3600000}\ninputs: {in: {schema: {format: json-schema, definition: {type: string}}}}\n" +
			"outputs: {out: {schema: {format: json-schema, definition: {type: string}}}}\n" +
			"implementation: {type: script, language: starlark, path: up.star}\n---\n# Up\n" + attribution,
		"up.star": "def process_batch(items, params):\n    return [s.upper() for s in items]\n"})
	eng := openflange.New()
	m, err := manifest.Load(dir, manifest.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f, err := eng.NewFunc(context.Background(), m, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"a", "b", "c"} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		out, err := f.Call(ctx, stream.String(s))
		cancel()
		if err != nil || string(out.Bytes()) != `"`+strings.ToUpper(s)+`"` {
			t.Fatalf("Call(%s) = %s, %v", s, out.Bytes(), err)
		}
	}
	if err := f.Close(); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
