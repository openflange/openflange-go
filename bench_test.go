package openflange_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/std"
	"github.com/openflange/openflange-go/stream"
)

// Benchmarks process benchRecords records per iteration and report
// records/s; allocations are reported per record (allocs/record).
const benchRecords = 100_000

func benchData() ([]byte, []stream.Batch) {
	var buf bytes.Buffer
	for i := 0; i < benchRecords; i++ {
		fmt.Fprintf(&buf, `{"id":%d,"name":"user %d","email":"User%d@Example.COM","age":%d,"score":%d.5,"tags":["a","b"],"active":%t}`+"\n",
			i, i, i, 18+i%60, i%100, i%2 == 0)
	}
	data := buf.Bytes()
	var batches []stream.Batch
	dec := stream.NewDecoder(stream.MediaNDJSON, bytes.NewReader(data))
	for {
		b, err := dec.Read(context.Background())
		if err != nil {
			break
		}
		batches = append(batches, b)
	}
	return data, batches
}

func report(b *testing.B, bytesPerIter int) {
	b.Helper()
	b.ReportMetric(float64(benchRecords)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
	if bytesPerIter > 0 {
		b.SetBytes(int64(bytesPerIter))
	}
}

func BenchmarkNDJSONDecode(b *testing.B) {
	data, _ := benchData()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dec := stream.NewDecoder(stream.MediaNDJSON, bytes.NewReader(data))
		n := 0
		for {
			batch, err := dec.Read(context.Background())
			if err != nil {
				break
			}
			n += batch.Len()
		}
		if n != benchRecords {
			b.Fatalf("decoded %d", n)
		}
	}
	report(b, len(data))
}

func BenchmarkNDJSONEncode(b *testing.B) {
	data, batches := benchData()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		enc := stream.NewEncoder(stream.MediaNDJSON, io.Discard)
		for _, batch := range batches {
			if err := enc.Write(context.Background(), batch); err != nil {
				b.Fatal(err)
			}
		}
	}
	report(b, len(data))
}

func benchPipeline(b *testing.B, yaml string, outputs ...string) {
	b.Helper()
	dir := b.TempDir()
	path := filepath.Join(dir, "pipeline.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o644); err != nil {
		b.Fatal(err)
	}
	eng := openflange.New()
	plan, err := eng.Compile(context.Background(), path, openflange.CompileOptions{})
	if err != nil {
		b.Fatal(err)
	}
	benchPlan(b, eng, plan, outputs...)
}

func benchPlan(b *testing.B, eng *openflange.Engine, plan *pipeline.Plan, outputs ...string) {
	data, batches := benchData()
	if len(outputs) == 0 {
		outputs = []string{"out"}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		outs := map[string]stream.Writer{}
		for _, o := range outputs {
			outs[o] = stream.Discard
		}
		rep, err := eng.Run(context.Background(), plan, runner.Options{
			Inputs: map[string]stream.Reader{plan.Inputs[0].Name: stream.FromBatches(batches...)}, Outputs: outs})
		if err != nil {
			b.Fatal(err)
		}
		if rep.Inputs[plan.Inputs[0].Name].Records != benchRecords {
			b.Fatalf("read %d records", rep.Inputs[plan.Inputs[0].Name].Records)
		}
	}
	report(b, len(data))
}

// Three Starlark expression nodes in a chain.
func BenchmarkPipelineStarlark3(b *testing.B) {
	benchPipeline(b, `spec: openflange.org/pipeline/v0.1
nodes:
  pick:
    pipe: std:map
    inputs: {in: {from: inputs.in}}
    parameters: {expr: 'item["email"]'}
  lower:
    pipe: std:map
    inputs: {in: {from: pick.outputs.out}}
    parameters: {expr: 'item.lower()'}
  wrap:
    pipe: std:map
    inputs: {in: {from: lower.outputs.out}}
    parameters: {expr: '{"email": item, "length": len(item)}'}
outputs:
  out: {from: wrap.outputs.out}
`)
}

// filter → select → passthrough (skip 0).
func BenchmarkPipelineStd3(b *testing.B) {
	benchPipeline(b, `spec: openflange.org/pipeline/v0.1
nodes:
  adults:
    pipe: std:filter
    inputs: {in: {from: inputs.in}}
    parameters: {expr: 'item["age"] >= 21'}
  shape:
    pipe: std:select
    inputs: {in: {from: adults.outputs.out}}
    parameters: {fields: [id, email, age]}
  pass:
    pipe: std:skip
    inputs: {in: {from: shape.outputs.out}}
    parameters: {count: 0}
outputs:
  out: {from: pass.outputs.out}
`)
}

// Passthrough only: no item body is decoded.
func BenchmarkPipelinePassthrough3(b *testing.B) {
	benchPipeline(b, `spec: openflange.org/pipeline/v0.1
nodes:
  a:
    pipe: std:skip
    inputs: {in: {from: inputs.in}}
    parameters: {count: 0}
  b:
    pipe: std:limit
    inputs: {in: {from: a.outputs.out}}
    parameters: {count: 1000000000}
  c:
    pipe: std:merge
    inputs: {in: {from: [b.outputs.out]}}
outputs:
  out: {from: c.outputs.out}
`)
}

// One producer broadcast to two consuming nodes.
func BenchmarkBroadcast2(b *testing.B) {
	benchPipeline(b, `spec: openflange.org/pipeline/v0.1
nodes:
  src:
    pipe: std:skip
    inputs: {in: {from: inputs.in}}
    parameters: {count: 0}
  left:
    pipe: std:select
    inputs: {in: {from: src.outputs.out}}
    parameters: {fields: [id]}
  right:
    pipe: std:filter
    inputs: {in: {from: src.outputs.out}}
    parameters: {expr: 'item["active"]'}
outputs:
  left: {from: left.outputs.out}
  right: {from: right.outputs.out}
`, "left", "right")
}

func BenchmarkWindowTumbling(b *testing.B) {
	eng := openflange.New()
	plan, err := eng.Compile(context.Background(), "std:window", openflange.CompileOptions{Params: map[string]any{"size": int64(100)}})
	if err != nil {
		b.Fatal(err)
	}
	benchPlan(b, eng, plan)
}

func BenchmarkWindowSlidingPartitioned(b *testing.B) {
	eng := openflange.New()
	plan, err := eng.Compile(context.Background(), "std:window", openflange.CompileOptions{Params: map[string]any{
		"size": int64(10), "step": int64(5), "partitionBy": `item["age"]`}})
	if err != nil {
		b.Fatal(err)
	}
	benchPlan(b, eng, plan)
}

// Per-call cost of a function-like pipe used as a scalar function.
func BenchmarkFuncCall(b *testing.B) {
	eng := openflange.New()
	m, err := manifest.Load("examples/email/pipes/lowercase/OPENFLANGE.md", manifest.LoadOptions{})
	if err != nil {
		b.Fatal(err)
	}
	f, err := eng.NewFunc(context.Background(), m, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	in := stream.String("Alice@Example.COM")
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := f.Call(ctx, in); err != nil {
			b.Fatal(err)
		}
	}
}

// End-to-end email fixture (composite of two Starlark pipes).
func BenchmarkEmailFixture(b *testing.B) {
	eng := openflange.New()
	plan, err := eng.Compile(context.Background(), "./examples/email/normalize-and-mask-email", openflange.CompileOptions{})
	if err != nil {
		b.Fatal(err)
	}
	items := make([]stream.Item, benchRecords)
	for i := range items {
		items[i] = stream.String(fmt.Sprintf("User%d@Example.COM", i))
	}
	var batches []stream.Batch
	for i := 0; i < len(items); i += stream.MaxBatchItems {
		batches = append(batches, stream.BatchOf(items[i:min(i+stream.MaxBatchItems, len(items))]...))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := eng.Run(context.Background(), plan, runner.Options{
			Inputs: map[string]stream.Reader{"email": stream.FromBatches(batches...)}, Outputs: map[string]stream.Writer{"email": stream.Discard}}); err != nil {
			b.Fatal(err)
		}
	}
	report(b, 0)
}

// The same call through the general streaming path (a builtin pipe has no
// direct scalar implementation): two goroutine hand-offs per call.
func BenchmarkFuncCallStreaming(b *testing.B) {
	eng := openflange.New()
	m, err := std.Manifest("select")
	if err != nil {
		b.Fatal(err)
	}
	f, err := eng.NewFunc(context.Background(), m, map[string]any{"fields": []string{"id"}})
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	in := stream.Raw([]byte(`{"id":1,"name":"x"}`))
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := f.Call(ctx, in); err != nil {
			b.Fatal(err)
		}
	}
}
