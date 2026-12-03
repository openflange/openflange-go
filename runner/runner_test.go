package runner_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.uber.org/goleak"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

const attribution = "\nImplements the [OpenFlange](https://openflange.org/) specification.\n"

// project writes files into a temp dir and returns it.
func project(t testing.TB, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func compile(t testing.TB, eng *openflange.Engine, target string, o openflange.CompileOptions) *planT {
	t.Helper()
	plan, err := eng.Compile(context.Background(), target, o)
	if err != nil {
		t.Fatalf("compile %s: %v", target, err)
	}
	return plan
}

// generator emits n records of roughly size bytes each, in full batches
// that share one arena per batch.
func generator(n, size int) stream.Reader {
	pad := strings.Repeat("x", size)
	i := 0
	return stream.ReaderFunc(func(ctx context.Context) (stream.Batch, error) {
		if i >= n {
			return stream.Batch{}, io.EOF
		}
		arena := make([]byte, 0, stream.MaxBatchItems*(size+48))
		items := make([]stream.Item, 0, stream.MaxBatchItems)
		for len(items) < stream.MaxBatchItems && i < n {
			start := len(arena)
			arena = append(arena, `{"id":`...)
			arena = strconv.AppendInt(arena, int64(i), 10)
			arena = append(arena, `,"g":`...)
			arena = strconv.AppendInt(arena, int64(i%7), 10)
			arena = append(arena, `,"pad":"`...)
			arena = append(arena, pad...)
			arena = append(arena, `"}`...)
			items = append(items, stream.Raw(arena[start:len(arena):len(arena)]))
			i++
		}
		return stream.BatchOf(items...), nil
	})
}

// counter is a writer that counts records, optionally slowly, and samples
// the heap.
type counter struct {
	n        atomic.Int64
	delay    time.Duration
	maxHeap  atomic.Uint64
	sampleAt int64
}

func (c *counter) Write(ctx context.Context, b stream.Batch) error {
	n := c.n.Add(int64(b.Len()))
	if c.delay > 0 {
		time.Sleep(c.delay)
	}
	if c.sampleAt > 0 && n/c.sampleAt != (n-int64(b.Len()))/c.sampleAt {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		for {
			old := c.maxHeap.Load()
			if ms.HeapAlloc <= old || c.maxHeap.CompareAndSwap(old, ms.HeapAlloc) {
				break
			}
		}
	}
	return nil
}

const chainPipeline = `spec: openflange.org/pipeline/v0.1
nodes:
  a:
    pipe: std:skip
    inputs: {in: {from: inputs.in}}
    parameters: {count: 0}
  b:
    pipe: std:filter
    inputs: {in: {from: a.outputs.out}}
    parameters: {expr: "True"}
  c:
    pipe: std:select
    inputs: {in: {from: b.outputs.out}}
    parameters: {fields: [id, g]}
outputs:
  fast: {from: a.outputs.out}
  slow: {from: c.outputs.out}
`

// Invariant: a fast source with one slow branch never buffers more than the
// bounded edge capacity, and the heap stays far below the stream size.
func TestBoundedMemoryFastSourceSlowBranch(t *testing.T) {
	dir := project(t, map[string]string{"pipeline.yaml": chainPipeline})
	eng := openflange.New()
	plan := compile(t, eng, filepath.Join(dir, "pipeline.yaml"), openflange.CompileOptions{})
	const n, size = 150_000, 400 // ≈ 65 MB through the pipeline
	fast := &counter{}
	slow := &counter{delay: 3 * time.Millisecond, sampleAt: 20_000}
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	rep, err := eng.Run(context.Background(), plan, runner.Options{PipeCapacity: 8,
		Inputs:  map[string]stream.Reader{"in": generator(n, size)},
		Outputs: map[string]stream.Writer{"fast": fast, "slow": slow}})
	if err != nil {
		t.Fatal(err)
	}
	if fast.n.Load() != n || slow.n.Load() != n {
		t.Fatalf("fast=%d slow=%d, want %d each", fast.n.Load(), slow.n.Load(), n)
	}
	if len(rep.Buffers) == 0 {
		t.Fatal("no edge buffers reported")
	}
	full := false
	for edge, b := range rep.Buffers {
		if b.Capacity != 8 || b.HighWater > b.Capacity {
			t.Errorf("edge %s: high water %d exceeds capacity %d", edge, b.HighWater, b.Capacity)
		}
		full = full || b.HighWater == b.Capacity
	}
	if !full {
		t.Errorf("expected backpressure to fill at least one buffer: %+v", rep.Buffers)
	}
	grown := int64(slow.maxHeap.Load()) - int64(base.HeapAlloc)
	if grown > 48<<20 {
		t.Errorf("heap grew by %d MiB while streaming ≈%d MiB; buffering is not bounded", grown>>20, n*size>>20)
	}
	t.Logf("heap growth %d KiB for ≈%d MiB of data; buffers %+v", grown>>10, n*(size+30)>>20, rep.Buffers)
}

// Invariant: ≥ 1M records through a 3-node pipeline with bounded memory.
func TestLargeStreamThreeNodes(t *testing.T) {
	if testing.Short() {
		t.Skip("large stream")
	}
	dir := project(t, map[string]string{"pipeline.yaml": `spec: openflange.org/pipeline/v0.1
nodes:
  keep:
    pipe: std:filter
    inputs: {in: {from: inputs.in}}
    parameters: {expr: 'item["g"] != 3'}
  shape:
    pipe: std:select
    inputs: {in: {from: keep.outputs.out}}
    parameters: {fields: [id, g]}
  double:
    pipe: std:map
    inputs: {in: {from: shape.outputs.out}}
    parameters: {expr: '{"id": item["id"], "twice": item["id"] * 2}'}
outputs:
  out: {from: double.outputs.out}
`})
	eng := openflange.New()
	plan := compile(t, eng, filepath.Join(dir, "pipeline.yaml"), openflange.CompileOptions{})
	const n = 1_050_000
	out := &counter{sampleAt: 100_000}
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	start := time.Now()
	rep, err := eng.Run(context.Background(), plan, runner.Options{
		Inputs: map[string]stream.Reader{"in": generator(n, 60)}, Outputs: map[string]stream.Writer{"out": out}})
	if err != nil {
		t.Fatal(err)
	}
	want := int64(n - n/7)
	if out.n.Load() != want {
		t.Fatalf("got %d records, want %d", out.n.Load(), want)
	}
	if got := rep.Nodes["keep"].Ports.Inputs["in"].Records; got != n {
		t.Errorf("keep read %d records, want %d", got, n)
	}
	for edge, b := range rep.Buffers {
		if b.HighWater > b.Capacity {
			t.Errorf("edge %s: high water %d > capacity %d", edge, b.HighWater, b.Capacity)
		}
	}
	grown := int64(out.maxHeap.Load()) - int64(base.HeapAlloc)
	if grown > 64<<20 {
		t.Errorf("heap grew by %d MiB for a 1M-record stream", grown>>20)
	}
	t.Logf("%d records in %s (%.0f records/s), heap growth %d KiB", n, time.Since(start).Round(time.Millisecond), float64(n)/time.Since(start).Seconds(), grown>>10)
}

const twoOut = `---
spec: openflange.org/pipe/v0.1
id: two-out
version: 0.1.0
inputs:
  in: {kind: records}
outputs:
  even: {kind: records}
  odd: {kind: records}
  audit: {kind: records, required: false}
implementation: {type: script, language: starlark, path: two.star}
---
# Two out
` + attribution

const twoStar = `def process(item, params):
    if item % 2 == 0:
        emit("even", item)
    else:
        emit("odd", item)
    if enabled("audit"):
        emit("audit", {"seen": item})
`

func ints(n int) stream.Reader {
	items := make([]stream.Item, n)
	for i := range items {
		items[i] = stream.MustMarshal(i)
	}
	return stream.FromItems(items...)
}

// Invariant: an optional output without a consumer is not connected; the
// pipe sees it as disabled and the report says disconnected.
func TestOptionalOutputNotConnected(t *testing.T) {
	dir := project(t, map[string]string{"two/OPENFLANGE.md": twoOut, "two/two.star": twoStar, "pipeline.yaml": `spec: openflange.org/pipeline/v0.1
nodes:
  split:
    pipe: ./two
    inputs: {in: {from: inputs.n}}
outputs:
  even: {from: split.outputs.even}
  odd: {from: split.outputs.odd}
`})
	eng := openflange.New()
	plan := compile(t, eng, filepath.Join(dir, "pipeline.yaml"), openflange.CompileOptions{})
	if p := plan.Node("split").Outputs["audit"]; p.Enabled {
		t.Fatalf("audit should be disabled in the plan: %+v", p)
	}
	even, odd := &stream.Collector{}, &stream.Collector{}
	rep, err := eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"n": ints(10)},
		Outputs: map[string]stream.Writer{"even": even, "odd": odd}})
	if err != nil {
		t.Fatal(err)
	}
	if len(even.Items()) != 5 || len(odd.Items()) != 5 {
		t.Errorf("even=%v odd=%v", even.Strings(), odd.Strings())
	}
	ports := rep.Nodes["split"].Ports.Outputs
	if ports["audit"].State != runner.PortDisconnected || ports["audit"].Records != 0 {
		t.Errorf("audit port: %+v", ports["audit"])
	}
	if ports["even"].State != runner.PortCompleted || ports["even"].Records != 5 {
		t.Errorf("even port: %+v", ports["even"])
	}
}

// Invariant: a required output needs a consumer or an explicit discard.
func TestRequiredOutputDiscardedOrInvalid(t *testing.T) {
	files := map[string]string{"two/OPENFLANGE.md": twoOut, "two/two.star": twoStar, "bad.yaml": `spec: openflange.org/pipeline/v0.1
nodes:
  split:
    pipe: ./two
    inputs: {in: {from: inputs.n}}
outputs:
  even: {from: split.outputs.even}
`, "good.yaml": `spec: openflange.org/pipeline/v0.1
nodes:
  split:
    pipe: ./two
    inputs: {in: {from: inputs.n}}
    outputs:
      odd: {discard: true}
outputs:
  even: {from: split.outputs.even}
`}
	dir := project(t, files)
	eng := openflange.New()
	_, err := eng.Compile(context.Background(), filepath.Join(dir, "bad.yaml"), openflange.CompileOptions{})
	if errs.CodeOf(err) != errs.Unconnected {
		t.Fatalf("missing consumer: want E_UNCONNECTED, got %v", err)
	}
	if e := errs.Flatten(err, errs.Runtime)[0]; !strings.Contains(e.Hint, "discard") {
		t.Errorf("hint should mention discard: %q", e.Hint)
	}
	plan := compile(t, eng, filepath.Join(dir, "good.yaml"), openflange.CompileOptions{})
	even := &stream.Collector{}
	rep, err := eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"n": ints(100)}, Outputs: map[string]stream.Writer{"even": even}})
	if err != nil {
		t.Fatal(err)
	}
	odd := rep.Nodes["split"].Ports.Outputs["odd"]
	if odd.Records != 50 || odd.State != runner.PortCompleted {
		t.Errorf("discarded output should be produced and drained: %+v", odd)
	}
	if len(even.Items()) != 50 {
		t.Errorf("even: %d", len(even.Items()))
	}
}

// Invariant: std:merge preserves the relative order of each source.
func TestTwoSourceMergeOrdering(t *testing.T) {
	for _, mode := range []string{"interleave", "concat"} {
		t.Run(mode, func(t *testing.T) {
			dir := project(t, map[string]string{"pipeline.yaml": fmt.Sprintf(`spec: openflange.org/pipeline/v0.1
nodes:
  all:
    pipe: std:merge
    inputs:
      in: {from: [inputs.left, inputs.right]}
    parameters: {mode: %s}
outputs:
  out: {from: all.outputs.out}
`, mode)})
			eng := openflange.New()
			plan := compile(t, eng, filepath.Join(dir, "pipeline.yaml"), openflange.CompileOptions{})
			mk := func(src string, n int) stream.Reader {
				items := make([]stream.Item, n)
				for i := range items {
					items[i] = stream.Raw([]byte(fmt.Sprintf(`{"src":"%s","seq":%d}`, src, i)))
				}
				return stream.FromItems(items...)
			}
			out := &stream.Collector{}
			if _, err := eng.Run(context.Background(), plan, runner.Options{
				Inputs:  map[string]stream.Reader{"left": mk("l", 3000), "right": mk("r", 2000)},
				Outputs: map[string]stream.Writer{"out": out}}); err != nil {
				t.Fatal(err)
			}
			next := map[string]int{}
			var order []string
			for _, it := range out.Items() {
				var v struct {
					Src string
					Seq int
				}
				if err := json.Unmarshal(it.Bytes(), &v); err != nil {
					t.Fatal(err)
				}
				if v.Seq != next[v.Src] {
					t.Fatalf("source %s out of order: got seq %d, want %d", v.Src, v.Seq, next[v.Src])
				}
				next[v.Src]++
				if len(order) == 0 || order[len(order)-1] != v.Src {
					order = append(order, v.Src)
				}
			}
			if next["l"] != 3000 || next["r"] != 2000 {
				t.Fatalf("lost items: %v", next)
			}
			if mode == "concat" && strings.Join(order, "") != "lr" {
				t.Errorf("concat must emit left entirely before right, got runs %v", order)
			}
		})
	}
}

// Invariant: sliding partitioned windows are correct, and partition state is
// bounded (E_RESOURCE beyond maxPartitions).
func TestSlidingPartitionedWindowBoundedState(t *testing.T) {
	eng := openflange.New()
	ctx := context.Background()
	plan := compile(t, eng, "std:window", openflange.CompileOptions{Params: map[string]any{
		"size": int64(3), "step": int64(1), "partitionBy": `item["k"]`, "emitPartial": false}})
	var in []stream.Item
	for i := 0; i < 5; i++ {
		for _, k := range []string{"a", "b"} {
			in = append(in, stream.Raw([]byte(fmt.Sprintf(`{"k":"%s","v":%d}`, k, i))))
		}
	}
	out := &stream.Collector{}
	if _, err := eng.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": stream.FromItems(in...)}, Outputs: map[string]stream.Writer{"out": out}}); err != nil {
		t.Fatal(err)
	}
	seen := map[string][]string{}
	for _, it := range out.Items() {
		w, err := stream.ParseWindow(it)
		if err != nil {
			t.Fatalf("not a window frame: %s: %v", it, err)
		}
		var vs []string
		for _, e := range w.Items {
			var r struct {
				K string
				V int
			}
			_ = json.Unmarshal(e.Bytes(), &r)
			vs = append(vs, fmt.Sprint(r.V))
			if fmt.Sprintf("%q", r.K) != string(w.Meta.Partition) && r.K != strings.Trim(string(w.Meta.Partition), `"`) {
				t.Errorf("item of partition %s in window of partition %s", r.K, w.Meta.Partition)
			}
		}
		key := strings.Trim(string(w.Meta.Partition), `"`)
		seen[key] = append(seen[key], strings.Join(vs, ""))
	}
	for _, k := range []string{"a", "b"} {
		if got := strings.Join(seen[k], " "); got != "012 123 234" {
			t.Errorf("partition %s windows = %q, want sliding 012 123 234", k, got)
		}
	}

	// unbounded key cardinality must hit the configured bound, not the heap
	plan = compile(t, eng, "std:window", openflange.CompileOptions{Params: map[string]any{
		"size": int64(1000), "partitionBy": `item["id"]`, "maxPartitions": int64(100)}})
	rep, err := eng.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": generator(50_000, 10)}, Outputs: map[string]stream.Writer{"out": stream.Discard}})
	if errs.CodeOf(err) != errs.Resource {
		t.Fatalf("want E_RESOURCE, got %v", err)
	}
	if rep.State != runner.Failed {
		t.Errorf("state = %s", rep.State)
	}
}

const failAfter = `---
spec: openflange.org/pipe/v0.1
id: fail-after
version: 0.1.0
inputs:
  in: {kind: records}
outputs:
  out: {kind: records}
implementation: {type: script, language: starlark, path: f.star}
---
# Fail after
` + attribution

// Invariant: a failure after output was produced ends the run as failed with
// partialOutput set; committed output is not retracted.
func TestFailureAfterOutput(t *testing.T) {
	dir := project(t, map[string]string{"OPENFLANGE.md": failAfter, "f.star": `def process(item, params):
    if item == 700:
        fail("boom at 700")
    return item
`})
	eng := openflange.New()
	plan := compile(t, eng, dir, openflange.CompileOptions{})
	out := &stream.Collector{}
	rep, err := eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"in": ints(2000)}, Outputs: map[string]stream.Writer{"out": out}})
	e := errs.As(err, "")
	if err == nil || e.Code != errs.Runtime || e.Node != "fail-after" {
		t.Fatalf("want E_RUNTIME naming the node, got %v", err)
	}
	if rep.State != runner.Failed || !rep.PartialOutput || rep.Error == nil {
		t.Errorf("state=%s partialOutput=%v error=%v", rep.State, rep.PartialOutput, rep.Error)
	}
	if n := len(out.Items()); n == 0 || n >= 2000 {
		t.Errorf("expected some but not all output before the failure, got %d", n)
	}
	if rep.Nodes["fail-after"].State != runner.Failed {
		t.Errorf("node state %s", rep.Nodes["fail-after"].State)
	}
	// a failure before any output is not partial
	rep, _ = eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"in": stream.FromItems(stream.MustMarshal(700))}, Outputs: map[string]stream.Writer{"out": &stream.Collector{}}})
	if rep.State != runner.Failed || rep.PartialOutput {
		t.Errorf("no output was produced: state=%s partialOutput=%v", rep.State, rep.PartialOutput)
	}
}

func endless() stream.Reader {
	i := 0
	return stream.ReaderFunc(func(ctx context.Context) (stream.Batch, error) {
		if err := ctx.Err(); err != nil {
			return stream.Batch{}, err
		}
		items := make([]stream.Item, 64)
		for j := range items {
			items[j] = stream.Raw([]byte(fmt.Sprintf(`{"id":%d,"g":0}`, i)))
			i++
		}
		return stream.BatchOf(items...), nil
	})
}

func TestCancellationUnblocksEverything(t *testing.T) {
	dir := project(t, map[string]string{"pipeline.yaml": chainPipeline})
	eng := openflange.New()
	plan := compile(t, eng, filepath.Join(dir, "pipeline.yaml"), openflange.CompileOptions{})
	ctx, cancel := context.WithCancel(context.Background())
	blocked := stream.WriterFunc(func(ctx context.Context, b stream.Batch) error {
		<-ctx.Done() // a consumer that never makes progress
		return ctx.Err()
	})
	done := make(chan struct{})
	var rep *runner.Report
	var err error
	go func() {
		defer close(done)
		rep, err = eng.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": endless()},
			Outputs: map[string]stream.Writer{"fast": stream.Discard, "slow": blocked}})
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("run did not stop after cancellation")
	}
	if rep.State != runner.Cancelled || errs.CodeOf(err) != errs.Cancelled {
		t.Errorf("state=%s err=%v", rep.State, err)
	}
}

func TestTimeoutIsReported(t *testing.T) {
	eng := openflange.New()
	plan := compile(t, eng, "std:map", openflange.CompileOptions{Params: map[string]any{"expr": "item"}})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	rep, err := eng.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": endless()}, Outputs: map[string]stream.Writer{"out": stream.Discard}})
	if errs.CodeOf(err) != errs.Timeout || rep.State == runner.Completed {
		t.Errorf("state=%s err=%v", rep.State, err)
	}
}

// A downstream that stops reading (limit) ends an endless upstream cleanly.
func TestEarlyCompletionStopsUpstream(t *testing.T) {
	dir := project(t, map[string]string{"pipeline.yaml": `spec: openflange.org/pipeline/v0.1
nodes:
  m:
    pipe: std:map
    inputs: {in: {from: inputs.in}}
    parameters: {expr: 'item["id"] + 1'}
  head:
    pipe: std:limit
    inputs: {in: {from: m.outputs.out}}
    parameters: {count: 5}
outputs:
  out: {from: head.outputs.out}
`})
	eng := openflange.New()
	plan := compile(t, eng, filepath.Join(dir, "pipeline.yaml"), openflange.CompileOptions{})
	out := &stream.Collector{}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rep, err := eng.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": endless()}, Outputs: map[string]stream.Writer{"out": out}})
	if err != nil {
		t.Fatalf("early completion must not be an error: %v", err)
	}
	if got := strings.Join(out.Strings(), ","); got != "1,2,3,4,5" {
		t.Errorf("got %s", got)
	}
	if rep.State != runner.Completed || rep.PartialOutput {
		t.Errorf("state=%s partial=%v", rep.State, rep.PartialOutput)
	}
}

func TestUnboundPortsAreRefused(t *testing.T) {
	eng := openflange.New()
	plan := compile(t, eng, "std:map", openflange.CompileOptions{Params: map[string]any{"expr": "item"}})
	_, err := eng.Run(context.Background(), plan, runner.Options{Outputs: map[string]stream.Writer{"out": stream.Discard}})
	if errs.CodeOf(err) != errs.Unconnected {
		t.Errorf("missing required input: %v", err)
	}
	_, err = eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"in": ints(3)}})
	if errs.CodeOf(err) != errs.Unconnected {
		t.Errorf("missing output binding: %v", err)
	}
	rep, err := eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"in": ints(3)}, DiscardUnbound: true})
	if err != nil || rep.Outputs["out"].Records != 3 {
		t.Errorf("DiscardUnbound: %v %+v", err, rep.Outputs["out"])
	}
}

func TestPreviewTapAndProgress(t *testing.T) {
	eng := openflange.New()
	plan := compile(t, eng, "./../examples/email/normalize-and-mask-email", openflange.CompileOptions{})
	prev := runner.NewPreview(2)
	var final atomic.Bool
	out := &stream.Collector{}
	_, err := eng.Run(context.Background(), plan, runner.Options{Tap: prev,
		Progress: func(s runner.Snapshot) {
			if s.Final {
				final.Store(true)
			}
		},
		Inputs:  map[string]stream.Reader{"email": stream.FromItems(stream.String("A@x.io"), stream.String("B@x.io"), stream.String("C@x.io"))},
		Outputs: map[string]stream.Writer{"email": out}})
	if err != nil {
		t.Fatal(err)
	}
	if !final.Load() {
		t.Error("no final progress snapshot")
	}
	var at runner.TapPoint
	for _, p := range prev.Points() {
		if strings.HasSuffix(p.Node, "lowercase") && p.Port == "text" {
			at = p
		}
	}
	items := prev.Items(at)
	if len(items) != 2 || items[0].String() != `"a@x.io"` || !prev.Truncated(at) {
		t.Errorf("preview at %+v: %v truncated=%v (points %v)", at, items, prev.Truncated(at), prev.Points())
	}
	if len(out.Items()) != 3 {
		t.Errorf("a preview tap must not limit the stream: %d", len(out.Items()))
	}
}

// A node that panics fails the run with E_RUNTIME instead of crashing, and a
// declared one-to-one cardinality is enforced for non-expression pipes.
func TestPanicAndCardinalityEnforcement(t *testing.T) {
	eng := openflange.New()
	mk := func(id, extra string) *manifest.Manifest {
		m, err := manifest.Parse([]byte("---\nspec: openflange.org/pipe/v0.1\nid: "+id+"\nversion: 0.1.0\n"+extra+
			"inputs:\n  in: {kind: records}\noutputs:\n  out: {kind: records}\nimplementation: {type: builtin, name: \"builtin:test/"+id+"\"}\n---\n# T\n"+attribution), manifest.ParseOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	boom := mk("boom", "")
	dup := mk("dup", "cardinality: one-to-one\n")
	must := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	must(eng.Registry.RegisterBuiltin(&adapter.Builtin{Name: "builtin:test/boom", Manifest: boom, Run: func(ctx context.Context, n *adapter.Node, io *adapter.IO) error {
		panic("kaboom")
	}}))
	must(eng.Registry.RegisterBuiltin(&adapter.Builtin{Name: "builtin:test/dup", Manifest: dup, Run: func(ctx context.Context, n *adapter.Node, aio *adapter.IO) error {
		for {
			b, err := aio.In("in").Read(ctx)
			if err != nil {
				if errors.Is(err, io.EOF) {
					return nil
				}
				return err
			}
			for i := 0; i < 2; i++ {
				if err := aio.Out("out").Write(ctx, b); err != nil {
					return err
				}
			}
		}
	}}))
	for _, c := range []struct {
		m    *manifest.Manifest
		want string
	}{{boom, "kaboom"}, {dup, "one-to-one"}} {
		plan, err := eng.CompileManifest(context.Background(), c.m, openflange.CompileOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_, err = eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"in": ints(4)}, Outputs: map[string]stream.Writer{"out": stream.Discard}})
		e := errs.As(err, "")
		if err == nil || e.Code != errs.Runtime || !strings.Contains(e.Message, c.want) || e.Node != c.m.ID {
			t.Errorf("%s: want E_RUNTIME mentioning %q and naming the node, got %v (node %q)", c.m.ID, c.want, err, e.Node)
		}
	}
}

// The run report matches the published JSON Schema.
func TestReportMatchesSpecSchema(t *testing.T) {
	schemaDir := filepath.Join("..", "..", "spec", "schemas")
	if _, err := os.Stat(filepath.Join(schemaDir, "run-report-v0.1.schema.json")); err != nil {
		t.Skipf("spec schemas not found in %s", schemaDir)
	}
	c := jsonschema.NewCompiler()
	for _, name := range []string{"error-v0.1.schema.json", "run-report-v0.1.schema.json"} {
		f, err := os.Open(filepath.Join(schemaDir, name))
		if err != nil {
			t.Fatal(err)
		}
		doc, err := jsonschema.UnmarshalJSON(f)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		if err := c.AddResource("https://openflange.org/schemas/"+name, doc); err != nil {
			t.Fatal(err)
		}
	}
	sch, err := c.Compile("https://openflange.org/schemas/run-report-v0.1.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	eng := openflange.New()
	plan := compile(t, eng, "./../examples/email/normalize-and-mask-email", openflange.CompileOptions{})
	for _, in := range []string{"Alice@Example.COM", "not-an-address"} {
		rep, _ := eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"email": stream.FromItems(stream.String(in))}, Outputs: map[string]stream.Writer{"email": stream.Discard}})
		raw, err := json.Marshal(rep)
		if err != nil {
			t.Fatal(err)
		}
		inst, _ := jsonschema.UnmarshalJSON(strings.NewReader(string(raw)))
		if err := sch.Validate(inst); err != nil {
			t.Errorf("report for %q (%s) violates the schema: %v\n%s", in, rep.State, err, raw)
		}
	}
}
