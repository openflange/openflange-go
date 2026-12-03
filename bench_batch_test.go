// SPDX-License-Identifier: Apache-2.0

package openflange_test

// Batch-mode benchmarks (docs/performance.md, "Batch mode").
//
//	go test -run '^$' -bench 'Batch' -benchtime 1x .
//
// Subprocess benchmarks are skipped when their interpreter is missing. Every
// benchmark processes a fixed number of records per iteration and reports
// records/s.

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

func batchesOf(items []stream.Item) []stream.Batch {
	var out []stream.Batch
	for i := 0; i < len(items); i += stream.MaxBatchItems {
		out = append(out, stream.BatchOf(items[i:min(i+stream.MaxBatchItems, len(items))]...))
	}
	return out
}

// runBatchBench compiles target (optionally with tightened batch settings)
// and pushes items through it b.N times.
func runBatchBench(b *testing.B, target, in, out string, items []stream.Item, maxItems int, trusted bool) {
	b.Helper()
	eng := openflange.New()
	o := openflange.CompileOptions{Trusted: trusted}
	if maxItems > 0 {
		o.Batch = &manifest.BatchOverride{MaxItems: &maxItems}
	}
	plan, err := eng.Compile(context.Background(), target, o)
	if err != nil {
		b.Fatal(err)
	}
	batches := batchesOf(items)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rep, err := eng.Run(context.Background(), plan, runner.Options{
			Inputs: map[string]stream.Reader{in: stream.FromBatches(batches...)}, Outputs: map[string]stream.Writer{out: stream.Discard}, DiscardUnbound: true})
		if err != nil {
			b.Fatal(err)
		}
		if got := rep.Inputs[in].Records; got != int64(len(items)) {
			b.Fatalf("read %d of %d records", got, len(items))
		}
	}
	b.ReportMetric(float64(len(items))*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}

func emails(n int) []stream.Item {
	items := make([]stream.Item, n)
	for i := range items {
		items[i] = stream.String(fmt.Sprintf("user%d@example.com", i))
	}
	return items
}

// Starlark: the mask-email script called per item vs process_batch.
func BenchmarkBatchStarlarkMask(b *testing.B) {
	items := emails(benchRecords)
	b.Run("per-item", func(b *testing.B) {
		runBatchBench(b, "./examples/email/pipes/mask-email", "email", "email", items, 0, false)
	})
	for _, n := range []int{1, 16, 256} {
		b.Run(fmt.Sprintf("process_batch-%d", n), func(b *testing.B) {
			runBatchBench(b, "./examples/batch-starlark", "email", "email", items, n, false)
		})
	}
}

func need(b *testing.B, prog string) {
	b.Helper()
	if _, err := exec.LookPath(prog); err != nil {
		b.Skipf("%s is not on PATH", prog)
	}
}

// benchPipe writes a throw-away pipe directory.
func benchPipe(b *testing.B, front string, files map[string]string) string {
	b.Helper()
	dir := b.TempDir()
	files["OPENFLANGE.md"] = "---\nspec: openflange.org/pipe/v0.1\nversion: 0.1.0\n" + front +
		"---\n# Bench\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n"
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o755); err != nil {
			b.Fatal(err)
		}
	}
	return dir
}

func people(n int) []stream.Item {
	items := make([]stream.Item, n)
	for i := range items {
		items[i] = stream.Raw([]byte(fmt.Sprintf(`{"id":%d,"email":"User%d@Example.COM","name":" user %d ","score":%d.5}`, i, i, i, i%100)))
	}
	return items
}

const pyPerLine = `#!/usr/bin/env python3
import json, sys
def domain(r):
    e = r.get("email")
    return e.rsplit("@", 1)[1].lower() if isinstance(e, str) and e.count("@") == 1 else None
for line in sys.stdin:
    r = json.loads(line)
    r["domain"] = domain(r)
    sys.stdout.write(json.dumps(r, separators=(",", ":")) + "\n")
`

const pyFileMode = `#!/usr/bin/env python3
import json, sys
def domain(r):
    e = r.get("email")
    return e.rsplit("@", 1)[1].lower() if isinstance(e, str) and e.count("@") == 1 else None
for line in sys.stdin:
    req = json.loads(line)
    with open(req["input"]) as f, open(req["output"], "w") as g:
        for l in f:
            r = json.loads(l)
            r["domain"] = domain(r)
            g.write(json.dumps(r, separators=(",", ":")) + "\n")
    sys.stdout.write('{"ok":true}\n')
    sys.stdout.flush()
`

const pyFront = "id: d\ncardinality: one-to-one\n%sinputs: {records: {}}\noutputs: {records: {}}\nimplementation: {type: script, language: python, path: p.py}\npermissions: {subprocess: true}\n"

// Python subprocess: the same per-record work without batch mode (one
// record per line), with array lines at several sizes, and with batch files.
func BenchmarkBatchPython(b *testing.B) {
	need(b, "python3")
	items := people(benchRecords)
	b.Run("per-line", func(b *testing.B) {
		runBatchBench(b, benchPipe(b, fmt.Sprintf(pyFront, ""), map[string]string{"p.py": pyPerLine}), "records", "records", items, 0, true)
	})
	for _, n := range []int{1, 10, 100, 500} {
		b.Run(fmt.Sprintf("lines-%d", n), func(b *testing.B) {
			runBatchBench(b, "./examples/batch-python", "records", "records", items, n, true)
		})
	}
	b.Run("file-10000", func(b *testing.B) {
		runBatchBench(b, benchPipe(b, fmt.Sprintf(pyFront, "batch: {maxItems: 10000, delivery: file}\n"), map[string]string{"p.py": pyFileMode}), "records", "records", items, 0, true)
	})
}

const rPerLine = `library(jsonlite)
con <- file("stdin", open = "r")
while (length(line <- readLines(con, n = 1, warn = FALSE)) > 0) {
  r <- fromJSON(line)
  r$name <- toupper(trimws(r$name))
  r$nameLength <- nchar(r$name)
  r$grade <- as.character(cut(r$score, c(-Inf, 75, 90, Inf), labels = c("C", "B", "A"), right = FALSE))
  cat(toJSON(r, auto_unbox = TRUE, digits = NA), "\n", sep = "")
}
`

// R subprocess: one fromJSON/toJSON per record vs one per batch (vectorised)
// vs batch files read with stream_in.
func BenchmarkBatchR(b *testing.B) {
	need(b, "Rscript")
	items := people(20_000)
	front := "id: r\ncardinality: one-to-one\ninputs: {records: {}}\noutputs: {records: {}}\nimplementation: {type: script, language: r, path: p.R}\npermissions: {subprocess: true}\n"
	b.Run("per-line", func(b *testing.B) {
		runBatchBench(b, benchPipe(b, front, map[string]string{"p.R": rPerLine}), "records", "records", items, 0, true)
	})
	for _, n := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("lines-%d", n), func(b *testing.B) {
			runBatchBench(b, "./examples/batch-r/lines", "records", "records", items, n, true)
		})
	}
	b.Run("file-20000", func(b *testing.B) {
		runBatchBench(b, "./examples/batch-r/file", "records", "records", items, 0, true)
	})
	big := people(200_000)
	b.Run("lines-1000-200k", func(b *testing.B) {
		runBatchBench(b, "./examples/batch-r/lines", "records", "records", big, 0, true)
	})
	b.Run("file-50000-200k", func(b *testing.B) {
		runBatchBench(b, "./examples/batch-r/file", "records", "records", big, 0, true)
	})
}

// DuckDB started once per batch file (examples/batch-file-duckdb).
func BenchmarkBatchFileDuckDB(b *testing.B) {
	need(b, "duckdb")
	items := make([]stream.Item, 200_000)
	for i := range items {
		items[i] = stream.Raw([]byte(fmt.Sprintf(`{"id":%d,"qty":%d,"unitCents":%d,"taxRate":0.2}`, i, 1+i%9, 100+i%900)))
	}
	for _, n := range []int{100, 5000, 50000} {
		b.Run(fmt.Sprintf("per-batch-%d", n), func(b *testing.B) {
			sub := items
			if n == 100 {
				sub = items[:5000] // 50 process starts are enough to see the cost
			}
			runBatchBench(b, "./examples/batch-file-duckdb", "lines", "lines", sub, n, true)
		})
	}
}

const pySlow = `#!/usr/bin/env python3
import json, sys, time
for line in sys.stdin:
    items = json.loads(line)
    time.sleep(0.005)   # an "expensive call": 5 ms per call, however many items
    sys.stdout.write(json.dumps([len(items)] * len(items)) + "\n")
    sys.stdout.flush()
`

// paced yields n items at a fixed rate, one per read.
func paced(n int, every time.Duration) stream.Reader {
	i, start := 0, time.Time{}
	return stream.ReaderFunc(func(ctx context.Context) (stream.Batch, error) {
		if i >= n {
			return stream.Batch{}, io.EOF
		}
		if start.IsZero() {
			start = time.Now()
		}
		if d := time.Until(start.Add(time.Duration(i) * every)); d > 0 {
			time.Sleep(d)
		}
		i++
		return stream.BatchOf(stream.MustMarshal(i)), nil
	})
}

// A slow pipe (5 ms per call). With a source that is faster than the pipe,
// throughput is maxItems per call. With a source at a fixed rate and
// maxWaitMs 0 the batches adapt: they are as large as what arrived while the
// previous call ran (reported as items/call).
func BenchmarkBatchSlowPipe(b *testing.B) {
	need(b, "python3")
	front := "id: slow\nbatch: {maxItems: 1000}\ninputs: {in: {}}\noutputs: {out: {}}\nimplementation: {type: script, language: python, path: p.py}\npermissions: {subprocess: true}\n"
	dir := benchPipe(b, front, map[string]string{"p.py": pySlow})
	run := func(b *testing.B, maxItems, n int, src func() stream.Reader) {
		eng := openflange.New()
		plan, err := eng.Compile(context.Background(), dir, openflange.CompileOptions{Trusted: true, Batch: &manifest.BatchOverride{MaxItems: &maxItems}})
		if err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		calls := 0
		for i := 0; i < b.N; i++ {
			last := ""
			sink := stream.WriterFunc(func(ctx context.Context, bt stream.Batch) error { // one stream batch per answer line
				calls++
				last = bt.At(0).String()
				return nil
			})
			if _, err := eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"in": src()}, Outputs: map[string]stream.Writer{"out": sink}}); err != nil {
				b.Fatal(err)
			}
			_ = last
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
		b.ReportMetric(float64(n)*float64(b.N)/float64(calls), "items/call")
	}
	fast := func(n int) func() stream.Reader {
		items := make([]stream.Item, n)
		for i := range items {
			items[i] = stream.MustMarshal(i)
		}
		return func() stream.Reader { return stream.FromBatches(batchesOf(items)...) }
	}
	b.Run("fast-source/maxItems-1", func(b *testing.B) { run(b, 1, 400, fast(400)) })
	b.Run("fast-source/maxItems-10", func(b *testing.B) { run(b, 10, 4000, fast(4000)) })
	b.Run("fast-source/maxItems-1000", func(b *testing.B) { run(b, 1000, 200_000, fast(200_000)) })
	for _, rate := range []int{100, 2000, 20000} {
		n := rate * 2 // two seconds of input
		b.Run(fmt.Sprintf("source-%d-per-s/maxItems-1000", rate), func(b *testing.B) {
			run(b, 1000, n, func() stream.Reader { return paced(n, time.Second/time.Duration(rate)) })
		})
	}
	b.Run("source-2000-per-s/maxItems-1", func(b *testing.B) {
		run(b, 1, 800, func() stream.Reader { return paced(800, time.Second/2000) })
	})
}
