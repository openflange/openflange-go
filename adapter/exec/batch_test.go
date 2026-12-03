package exec_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	osexec "os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/exec"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

// batchHelper is the Go helper process: a batch-mode executable in the array
// framing that doubles every number, one output line per input line.
func batchHelper(mode string) int {
	in := bufio.NewReaderSize(os.Stdin, 1<<20)
	out := bufio.NewWriter(os.Stdout)
	switch mode {
	case "batch-echo": // the cheapest possible batch pipe: every array line comes straight back
		for {
			line, err := in.ReadBytes('\n')
			if len(line) > 0 {
				out.Write(line)
				out.Flush()
			}
			if err != nil {
				return 0
			}
		}
	case "batch-copy": // file delivery: the output file is a copy of the input file
		for {
			line, err := in.ReadBytes('\n')
			if len(line) > 0 {
				var req struct{ Input, Output string }
				if json.Unmarshal(line, &req) != nil {
					return 3
				}
				data, rerr := os.ReadFile(req.Input)
				if rerr != nil || os.WriteFile(req.Output, data, 0o600) != nil {
					return 4
				}
				out.WriteString("{\"ok\":true}\n")
				out.Flush()
			}
			if err != nil {
				return 0
			}
		}
	}
	for {
		line, err := in.ReadBytes('\n')
		if len(line) > 0 {
			var xs []int
			if jerr := json.Unmarshal(line, &xs); jerr != nil {
				fmt.Fprintln(os.Stderr, "helper: not an array line:", jerr)
				return 3
			}
			for i := range xs {
				xs[i] *= 2
			}
			b, _ := json.Marshal(xs)
			out.Write(append(b, '\n'))
			out.Flush()
		}
		if err != nil {
			return 0
		}
	}
}

func batchFront(id, batch, command, extra string) string {
	return fmt.Sprintf("id: %s\nbatch: %s\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation: {type: executable, command: %s}\npermissions: {subprocess: true}\n%s", id, batch, command, extra)
}

func numbers(n int) []stream.Item {
	out := make([]stream.Item, n)
	for i := range out {
		out[i] = stream.MustMarshal(i)
	}
	return out
}

// privateTmp points TMPDIR at an empty directory and returns a check that
// nothing is left in it.
func privateTmp(t *testing.T) (dir string, empty func()) {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", dir)
	return dir, func() {
		t.Helper()
		left, _ := os.ReadDir(dir)
		var names []string
		for _, e := range left {
			names = append(names, e.Name())
		}
		if len(names) > 0 {
			t.Errorf("left in the temporary directory: %v", names)
		}
	}
}

const pyLines = `#!/usr/bin/env python3
import json, os, sys
cfg = json.load(open(os.environ["OPENFLANGE_CONFIG"]))
for line in sys.stdin:
    items = json.loads(line)
    print(json.dumps([{"v": x, "n": len(items), "max": cfg["batch"]["maxItems"], "delivery": cfg["batch"]["delivery"]} for x in items]), flush=True)
`

// Array framing with python3: slices arrive as array lines, output arrays are
// flattened one level, counters count items, the config says batch mode.
func TestBatchLinesPython(t *testing.T) {
	needPython(t)
	dir := pipeDir(t, batchFront("sizes", "{maxItems: 4, maxWaitMs: 60000}", `["./p.py"]`, "cardinality: one-to-one\n"), map[string]string{"p.py": pyLines})
	res := run(t, exec.New(), dir, trusted, stream.FromItems(numbers(10)...))
	if res.err != nil {
		t.Fatal(res.err)
	}
	if len(res.out) != 10 {
		t.Fatalf("%d outputs: %v", len(res.out), res.out)
	}
	var sizes []int
	for i, s := range res.out {
		var o struct {
			V, N, Max int
			Delivery  string
		}
		if err := json.Unmarshal([]byte(s), &o); err != nil || o.V != i || o.Max != 4 || o.Delivery != "lines" {
			t.Fatalf("item %d: %s", i, s)
		}
		sizes = append(sizes, o.N)
	}
	if fmt.Sprint(sizes) != "[4 4 4 4 4 4 4 4 2 2]" {
		t.Errorf("slice sizes seen by the program: %v", sizes)
	}
	n := res.rep.Nodes["sizes"]
	if n.Ports.Inputs["in"].Records != 10 || n.Ports.Outputs["out"].Records != 10 {
		t.Errorf("counters count items: %+v", n.Ports)
	}
	// the run report says how the input was cut: 4 + 4 (full) + 2 (end of input)
	want := runner.BatchReport{Batches: 3, MaxBatchItems: 4, AvgBatchItems: 3.33, MaxFlushes: 2, EOFFlushes: 1, HighWaterItems: n.Batch.HighWaterItems}
	if n.Batch == nil || *n.Batch != want || n.Batch.HighWaterItems < 4 || n.Batch.HighWaterItems > 8 {
		t.Errorf("batch statistics: %+v", n.Batch)
	}
}

// The same framing with POSIX sh (identity: every array line is echoed) and
// with a Go helper process.
func TestBatchLinesShAndGoHelper(t *testing.T) {
	dir := pipeDir(t, batchFront("ident", "{maxItems: 7}", `["./id.sh"]`, ""), map[string]string{
		"id.sh": "#!/bin/sh\nwhile IFS= read -r line; do printf '%s\\n' \"$line\"; done\n"})
	res := run(t, exec.New(), dir, trusted, stream.FromItems(numbers(1000)...))
	if res.err != nil || len(res.out) != 1000 || res.out[0] != "0" || res.out[999] != "999" {
		t.Fatalf("sh: %d items, %v", len(res.out), res.err)
	}
	for i, s := range res.out {
		if s != strconv.Itoa(i) {
			t.Fatalf("sh: item %d is %s", i, s)
		}
	}
	self, _ := os.Executable()
	dir = pipeDir(t, batchFront("double", "{maxItems: 100, maxWaitMs: 5}", fmt.Sprintf("[%q]", self), "cardinality: one-to-one\n")+"", map[string]string{})
	// the helper mode travels in the manifest's env
	m := filepath.Join(dir, "OPENFLANGE.md")
	raw, _ := os.ReadFile(m)
	os.WriteFile(m, []byte(strings.Replace(string(raw), "command: [", "env: {HELPER_MODE: batch-double}, command: [", 1)), 0o644)
	res = run(t, exec.New(), dir, trusted, stream.FromItems(numbers(5000)...))
	if res.err != nil || len(res.out) != 5000 {
		t.Fatalf("go helper: %d items, %v", len(res.out), res.err)
	}
	for i, s := range res.out {
		if s != strconv.Itoa(2*i) {
			t.Fatalf("go helper: item %d is %s", i, s)
		}
	}
}

func pyPipe(t *testing.T, batch, extra, body string) string {
	t.Helper()
	needPython(t)
	return pipeDir(t, batchFront("p", batch, `["./p.py"]`, extra), map[string]string{"p.py": "#!/usr/bin/env python3\nimport json, os, sys, time\n" + body})
}

// Exactly one level is flattened: an item that is itself an array travels
// inside the batch array; `[]` is a batch without output items.
func TestBatchLinesFlattenOneLevel(t *testing.T) {
	dir := pyPipe(t, "{maxItems: 2}", "", `
for line in sys.stdin:
    items = json.loads(line)
    if items == [3]:
        print("[]", flush=True)
    else:
        print(json.dumps([items, [items]]), flush=True)
`)
	res := run(t, exec.New(), dir, trusted, stream.FromItems(stream.MustMarshal(1), stream.MustMarshal([]int{9, 8}), stream.MustMarshal(3)))
	if res.err != nil {
		t.Fatal(res.err)
	}
	if got := strings.Join(res.out, " "); got != "[1,[9,8]] [[1,[9,8]]]" && got != "[1, [9, 8]] [[1, [9, 8]]]" {
		t.Errorf("out = %s", got)
	}
}

func TestBatchLinesProtocolErrors(t *testing.T) {
	loop := "for line in sys.stdin:\n    items = json.loads(line)\n"
	cases := []struct {
		name, extra, body string
		code              errs.Code
		msg               string
	}{
		{"not an array", "", loop + "    print(json.dumps({'n': len(items)}), flush=True)\n", errs.Format, "is not a JSON array"},
		{"bare items", "", loop + "    for x in items: print(json.dumps(x), flush=True)\n", errs.Format, "is not a JSON array"},
		{"extra line", "", loop + "    print('[]', flush=True)\n    print('[]', flush=True)\n", errs.Runtime, "answers no batch"},
		{"missing answer", "", "sys.stdin.readline()\n", errs.Runtime, "exited without answering batch 1"},
		{"one-to-one short", "cardinality: one-to-one\n", loop + "    print(json.dumps(items[:-1]), flush=True)\n", errs.Runtime, "cardinality one-to-one: batch 1 has 2 output items for 3 input items"},
		{"one-to-one long", "cardinality: one-to-one\n", loop + "    print(json.dumps(items + [0]), flush=True)\n", errs.Runtime, "cardinality one-to-one"},
		{"exit status wins", "", "sys.stdin.readline()\nsys.stderr.write('kaputt\\n')\nsys.exit(4)\n", errs.Runtime, "exited with status 4: kaputt"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := pyPipe(t, "{maxItems: 3}", c.extra, c.body)
			res := run(t, exec.New(), dir, trusted, stream.FromItems(numbers(7)...))
			if errs.CodeOf(res.err) != c.code || !strings.Contains(res.err.Error(), c.msg) {
				t.Fatalf("want %s %q, got %v", c.code, c.msg, res.err)
			}
		})
	}
}

// A sink (no outputs) in batch mode acknowledges every batch with `[]`.
func TestBatchLinesSink(t *testing.T) {
	needPython(t)
	dir := pipeDir(t, "id: sink\nbatch: {maxItems: 3}\ninputs:\n  in: {}\nimplementation: {type: executable, command: [\"./p.py\"]}\npermissions: {subprocess: true}\n",
		map[string]string{"p.py": "#!/usr/bin/env python3\nimport json, sys\nf = open('got.txt', 'w')\nfor line in sys.stdin:\n    f.write(str(len(json.loads(line))) + ' ')\n    f.flush()\n    print('[]', flush=True)\n"})
	target := filepath.Join(dir, "got.txt")
	plan, err := compile(t, exec.New(), dir, trusted)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"in": stream.FromItems(numbers(8)...)}}); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(target); string(got) != "3 3 2 " {
		t.Errorf("batches seen by the sink: %q", got)
	}
}

// Two slots: while the program works on a batch the runner keeps
// accumulating the next one, so under load batches grow toward maxItems
// although maxWaitMs is 0.
func TestBatchLinesAdaptiveUnderLoad(t *testing.T) {
	dir := pyPipe(t, "{maxItems: 50}", "", `
for line in sys.stdin:
    items = json.loads(line)
    time.sleep(0.03)
    print(json.dumps([len(items)]), flush=True)
`)
	j := 0
	slow := stream.ReaderFunc(func(ctx context.Context) (stream.Batch, error) {
		if j >= 300 {
			return stream.Batch{}, io.EOF
		}
		j++
		time.Sleep(time.Millisecond)
		return stream.BatchOf(stream.MustMarshal(j)), nil
	})
	res := run(t, exec.New(), dir, trusted, slow)
	if res.err != nil {
		t.Fatal(res.err)
	}
	total, largest := 0, 0
	for _, s := range res.out {
		n, _ := strconv.Atoi(s)
		total += n
		largest = max(largest, n)
		if n < 1 || n > 50 {
			t.Fatalf("batch of %d", n)
		}
	}
	if total != 300 {
		t.Fatalf("%d items in %v", total, res.out)
	}
	if first, _ := strconv.Atoi(res.out[0]); first > 5 {
		t.Errorf("maxWaitMs 0 delayed the first batch: it has %d items", first)
	}
	if largest < 10 {
		t.Errorf("batches did not grow while the program was busy: %v", res.out)
	}
}

const pyFile = `
cfg = json.load(open(os.environ["OPENFLANGE_CONFIG"]))
assert cfg["batch"]["delivery"] == "file"
for line in sys.stdin:
    req = json.loads(line)
    rows = [json.loads(l) for l in open(req["input"])]
    assert len(rows) == req["items"]
    assert os.path.dirname(req["input"]) == cfg["batch"]["dir"]
    with open(req["output"], "w") as f:
        for r in rows:
            f.write(json.dumps({"v": r, "n": len(rows), "files": len(os.listdir(cfg["batch"]["dir"]))}) + "\n")
    print(json.dumps({"ok": True, "usage": {"batches": 1}}), flush=True)
`

// File delivery, long-running process: one request line per batch, the
// output file is read back, at most three files exist, nothing is left.
func TestBatchFileLongRunning(t *testing.T) {
	tmp, empty := privateTmp(t)
	dir := pyPipe(t, "{maxItems: 4, delivery: file}", "cardinality: one-to-one\n", pyFile)
	res := run(t, exec.New(), dir, trusted, stream.FromItems(numbers(10)...))
	if res.err != nil {
		t.Fatal(res.err)
	}
	if len(res.out) != 10 {
		t.Fatalf("%d outputs", len(res.out))
	}
	for i, s := range res.out {
		var o struct{ V, N, Files int }
		json.Unmarshal([]byte(s), &o)
		if o.V != i || o.N < 1 || o.N > 4 || o.Files > 3 {
			t.Fatalf("item %d: %s", i, s)
		}
	}
	empty()
	rep, _ := json.Marshal(res.rep)
	if strings.Contains(string(rep), tmp) {
		t.Errorf("the run report mentions the batch directory")
	}
	if n := res.rep.Nodes["p"]; n.Ports.Inputs["in"].Records != 10 || n.Ports.Outputs["out"].Records != 10 {
		t.Errorf("counters: %+v", n.Ports)
	}
}

// File delivery never holds a batch in memory as well as in its file: 200,000
// records in ONE batch pass through the runner with a heap that stays far
// below the size of the batch, and the counters still count every item.
func TestBatchFileDoesNotHoldTheBatchInMemory(t *testing.T) {
	const n, maxItems = 200_000, 200_000
	_, empty := privateTmp(t)
	dir := pipeDir(t, batchFront("copy", fmt.Sprintf("{maxItems: %d, maxWaitMs: 60000, delivery: file}", maxItems),
		`["cp", "{batch.input}", "{batch.output}"]`, "cardinality: one-to-one\n"), map[string]string{})
	plan, err := compile(t, exec.New(), dir, trusted)
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("x", 100)
	next, payload := 0, int64(0)
	src := stream.ReaderFunc(func(ctx context.Context) (stream.Batch, error) {
		if next >= n {
			return stream.Batch{}, io.EOF
		}
		items := make([]stream.Item, 0, 256)
		for ; len(items) < 256 && next < n; next++ {
			it := stream.Raw([]byte(fmt.Sprintf(`{"id":%d,"pad":"%s"}`, next, pad)))
			payload += int64(it.Len())
			items = append(items, it)
		}
		return stream.NewBatch(items), nil
	})
	got, last := 0, ""
	sink := stream.WriterFunc(func(ctx context.Context, b stream.Batch) error {
		got += b.Len()
		last = b.At(b.Len() - 1).String()
		return nil
	})

	defer debug.SetGCPercent(debug.SetGCPercent(10)) // collect eagerly: the heap then tracks what is really held
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	base := ms.HeapAlloc
	var peak atomic.Uint64
	stop, sampled := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(sampled)
		var m runtime.MemStats
		for {
			runtime.ReadMemStats(&m)
			if m.HeapAlloc > peak.Load() {
				peak.Store(m.HeapAlloc)
			}
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	rep, err := runner.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": src}, Outputs: map[string]stream.Writer{"out": sink}})
	close(stop)
	<-sampled
	if err != nil {
		t.Fatal(err)
	}
	if got != n || !strings.HasPrefix(last, fmt.Sprintf(`{"id":%d,`, n-1)) {
		t.Fatalf("%d of %d items came back; last %s", got, n, clipText(last))
	}
	node := rep.Nodes["copy"]
	if in, out := node.Ports.Inputs["in"], node.Ports.Outputs["out"]; in.Records != n || in.Bytes != payload || out.Records != n || out.Bytes != payload {
		t.Errorf("counters: in %+v out %+v, want %d records and %d bytes", in, out, n, payload)
	}
	if b := node.Batch; b == nil || b.Batches != 1 || b.MaxBatchItems != n || b.HighWaterItems != n || b.MaxFlushes != 1 {
		t.Errorf("batch statistics: %+v", node.Batch)
	}
	grown := int64(peak.Load()) - int64(base)
	t.Logf("batch payload %.1f MiB; heap grew by at most %.1f MiB", float64(payload)/(1<<20), float64(grown)/(1<<20))
	if grown > payload/3 {
		t.Errorf("the heap grew by %.1f MiB while a %.1f MiB batch was delivered as a file: the batch was held in memory",
			float64(grown)/(1<<20), float64(payload)/(1<<20))
	}
	empty()
}

func clipText(s string) string {
	if len(s) > 40 {
		return s[:40] + "…"
	}
	return s
}

func TestBatchFileLongRunningErrors(t *testing.T) {
	read := "for line in sys.stdin:\n    req = json.loads(line)\n    rows = open(req['input']).read()\n"
	cases := []struct {
		name, extra, body string
		code              errs.Code
		msg               string
	}{
		{"no output file", "", read + "    print('{\"ok\": true}', flush=True)\n", errs.Runtime, "did not write its output file"},
		{"not an acknowledgement", "", read + "    open(req['output'], 'w').write(rows)\n    print('[]', flush=True)\n", errs.Protocol, "is not a batch acknowledgement"},
		{"reported failure", "", read + "    print(json.dumps({'ok': False, 'error': 'quota exceeded'}), flush=True)\n", errs.Runtime, "batch 1 failed: quota exceeded"},
		{"blank line in output", "", read + "    open(req['output'], 'w').write('1\\n\\n2\\n')\n    print('{\"ok\": true}', flush=True)\n", errs.Format, "blank lines"},
		{"not json", "", read + "    open(req['output'], 'w').write('nope\\n')\n    print('{\"ok\": true}', flush=True)\n", errs.Format, "batch 1 output file"},
		{"one-to-one mismatch", "cardinality: one-to-one\n", read + "    open(req['output'], 'w').write('1\\n')\n    print('{\"ok\": true}', flush=True)\n", errs.Runtime, "cardinality one-to-one: batch 1 has 1 output items for 3 input items"},
		{"too large", "", read + "    open(req['output'], 'w').write('1234567890\\n' * 20)\n    print('{\"ok\": true}', flush=True)\n", errs.Resource, "more than 64 bytes"},
		{"exit", "", "sys.stdin.readline()\nsys.exit(7)\n", errs.Runtime, "exited with status 7"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, empty := privateTmp(t)
			dir := pyPipe(t, "{maxItems: 3, delivery: file}", c.extra, c.body)
			res := run(t, &exec.Adapter{MaxBatchFileBytes: 64}, dir, trusted, stream.FromItems(numbers(7)...))
			if errs.CodeOf(res.err) != c.code || !strings.Contains(res.err.Error(), c.msg) {
				t.Fatalf("want %s %q, got %v", c.code, c.msg, res.err)
			}
			if strings.Contains(res.err.Error(), os.Getenv("TMPDIR")) {
				t.Errorf("the error mentions a batch path: %v", res.err)
			}
			empty() // failure removes the directory too
		})
	}
}

// File delivery, one process per batch, with POSIX sh: {batch.input} and
// {batch.output} are substituted inside argv elements, without a shell of
// the runner's own.
func TestBatchFilePerBatchInvocation(t *testing.T) {
	_, empty := privateTmp(t)
	// output through {batch.output}
	dir := pipeDir(t, batchFront("up", "{maxItems: 3, delivery: file}", `["sh", "-c", "tr a-z A-Z < {batch.input} > {batch.output}"]`, "cardinality: one-to-one\n"), map[string]string{})
	in := []stream.Item{stream.String("a"), stream.String("b"), stream.String("c"), stream.String("d")}
	res := run(t, exec.New(), dir, trusted, stream.FromItems(in...))
	if res.err != nil || strings.Join(res.out, ",") != `"A","B","C","D"` {
		t.Fatalf("out %v, err %v", res.out, res.err)
	}
	// output on stdout; `{{` is a literal brace
	dir = pipeDir(t, batchFront("awk", "{maxItems: 2, delivery: file}", `["awk", "{{ print $0 * 2 }", "{batch.input}"]`, ""), map[string]string{})
	res = run(t, exec.New(), dir, trusted, stream.FromItems(numbers(5)...))
	if res.err != nil || strings.Join(res.out, ",") != "0,2,4,6,8" {
		t.Fatalf("awk: out %v, err %v", res.out, res.err)
	}
	if n := res.rep.Nodes["awk"]; n.Ports.Inputs["in"].Records != 5 || n.Ports.Outputs["out"].Records != 5 {
		t.Errorf("counters: %+v", n.Ports)
	}
	empty()
}

func TestBatchFilePerBatchErrors(t *testing.T) {
	cases := []struct {
		name, extra, cmd string
		code             errs.Code
		msg              string
	}{
		{"stdout with batch.output", "", `["sh", "-c", "cp {batch.input} {batch.output}; echo done"]`, errs.Protocol, "wrote to standard output"},
		{"non-zero exit", "", `["sh", "-c", "echo broken >&2; cat {batch.input}; exit 3"]`, errs.Runtime, "exited with status 3 (batch 1): broken"},
		{"no output file", "", `["sh", "-c", ": {batch.input} {batch.output}"]`, errs.Runtime, "did not write its output file"},
		{"one-to-one mismatch", "cardinality: one-to-one\n", `["sh", "-c", "head -n 1 {batch.input}"]`, errs.Runtime, "cardinality one-to-one: batch 1 has 1 output items for 3 input items"},
		{"blank line", "", `["sh", "-c", "cat {batch.input}; echo"]`, errs.Format, "blank lines"},
		{"too large", "", `["sh", "-c", "cat {batch.input} {batch.input} {batch.input} {batch.input} > {batch.output}; cat {batch.output} {batch.output} {batch.output} {batch.output} > {batch.output}.2; mv {batch.output}.2 {batch.output}"]`, errs.Resource, "more than 64 bytes"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, empty := privateTmp(t)
			dir := pipeDir(t, batchFront("x", "{maxItems: 3, delivery: file}", c.cmd, c.extra), map[string]string{})
			res := run(t, &exec.Adapter{MaxBatchFileBytes: 64}, dir, trusted, stream.FromItems(numbers(7)...))
			if errs.CodeOf(res.err) != c.code || !strings.Contains(res.err.Error(), c.msg) {
				t.Fatalf("want %s %q, got %v", c.code, c.msg, res.err)
			}
			empty()
		})
	}
}

// Cancellation in every delivery mode: the process is stopped and nothing is
// left in the temporary directory.
func TestBatchCancellationCleansUp(t *testing.T) {
	needPython(t)
	hang := "#!/usr/bin/env python3\nimport sys, time\nsys.stdin.readline()\ntime.sleep(600)\n"
	cases := map[string]string{
		"lines":          batchFront("x", "{maxItems: 3}", `["./p.py"]`, ""),
		"file":           batchFront("x", "{maxItems: 3, delivery: file}", `["./p.py"]`, ""),
		"file per batch": batchFront("x", "{maxItems: 3, delivery: file}", `["sh", "-c", "sleep 600 # {batch.input}"]`, ""),
		"waiting":        batchFront("x", "{maxItems: 1000, maxWaitMs: 600000}", `["./p.py"]`, ""),
	}
	for name, fm := range cases {
		t.Run(name, func(t *testing.T) {
			_, empty := privateTmp(t)
			dir := pipeDir(t, fm, map[string]string{"p.py": hang})
			plan, err := compile(t, &exec.Adapter{Grace: 200 * time.Millisecond}, dir, trusted)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			src := stream.NewPipe(4)
			src.Write(ctx, stream.NewBatch(numbers(7))) // the source stays open
			done := make(chan error, 1)
			go func() {
				_, err := runner.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": src}, DiscardUnbound: true})
				done <- err
			}()
			time.Sleep(150 * time.Millisecond)
			cancel()
			select {
			case err := <-done:
				if errs.CodeOf(err) != errs.Cancelled {
					t.Fatalf("err %v", err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("cancellation did not end the run")
			}
			empty()
		})
	}
}

func TestBatchCheckAndCapabilities(t *testing.T) {
	// a text output on stdout cannot carry array lines
	dir := pipeDir(t, "id: x\nbatch: {maxItems: 3}\ninputs:\n  in: {}\noutputs:\n  out: {kind: text}\nimplementation: {type: executable, command: [\"cat\"]}\npermissions: {subprocess: true}\n", map[string]string{})
	if _, err := compile(t, exec.New(), dir, trusted); errs.CodeOf(err) != errs.Manifest || !strings.Contains(err.Error(), "must be of kind records, values or windows") {
		t.Errorf("text output: %v", err)
	}
	for _, c := range exec.New().Capabilities() {
		if !c.Batch {
			t.Errorf("capability %s/%s does not report batch", c.Type, c.Language)
		}
	}
	if !exec.New().SupportsBatch(&manifest.Implementation{Type: manifest.ImplExecutable}) {
		t.Error("SupportsBatch")
	}
}

// Batch mode coexists with the multi-port endpoints: the batched input and
// its answers use stdin/stdout, an additional output streams ordinarily
// (one item per line) over its loopback endpoint.
func TestBatchWithAdditionalOutputPort(t *testing.T) {
	needPython(t)
	for _, delivery := range []string{"lines", "file"} {
		t.Run(delivery, func(t *testing.T) {
			_, empty := privateTmp(t)
			body := `#!/usr/bin/env python3
import json, os, sys, urllib.request
cfg = json.load(open(os.environ["OPENFLANGE_CONFIG"]))
odd = []
for line in sys.stdin:
    if cfg["batch"]["delivery"] == "file":
        req = json.loads(line)
        items = [json.loads(l) for l in open(req["input"])]
    else:
        items = json.loads(line)
    even = [x for x in items if x % 2 == 0]
    odd += [x for x in items if x % 2]
    if cfg["batch"]["delivery"] == "file":
        open(req["output"], "w").write("".join(json.dumps(x) + "\n" for x in even))
        print('{"ok": true}', flush=True)
    else:
        print(json.dumps(even), flush=True)
port = cfg["outputs"]["odd"]
if port["enabled"]:
    r = urllib.request.Request(port["url"], data="".join(json.dumps(x) + "\n" for x in odd).encode(), method="POST",
        headers={"Authorization": "Bearer " + cfg["token"], "Content-Type": port["mediaType"]})
    urllib.request.urlopen(r).read()
`
			dir := pipeDir(t, "id: split\nbatch: {maxItems: 4, delivery: "+delivery+"}\ninputs:\n  in: {}\noutputs:\n  even: {}\n  odd: {required: false}\nimplementation: {type: executable, command: [\"./p.py\"], stdout: even}\npermissions: {subprocess: true}\n",
				map[string]string{"p.py": body})
			plan, err := compile(t, exec.New(), dir, trusted)
			if err != nil {
				t.Fatal(err)
			}
			even, odd := &stream.Collector{}, &stream.Collector{}
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if _, err := runner.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": stream.FromItems(numbers(10)...)},
				Outputs: map[string]stream.Writer{"even": even, "odd": odd}}); err != nil {
				t.Fatal(err)
			}
			if e, o := strings.Join(even.Strings(), ","), strings.Join(odd.Strings(), ","); e != "0,2,4,6,8" || o != "1,3,5,7,9" {
				t.Errorf("even %s, odd %s", e, o)
			}
			empty()
		})
	}
}

// Batch files live under TMPDIR and their paths are substituted into command
// arguments, so a temporary directory that is unusable or whose path would
// need quoting is refused before anything runs, with E_UNSUPPORTED and a
// message that says what to do. Delivery `lines` does not care.
func TestBatchFileRefusesUnsuitableTmpdir(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mk := func(name string, mode os.FileMode) string {
		p := filepath.Join(base, name)
		if err := os.Mkdir(p, mode); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(p, 0o700) })
		return p
	}
	file := filepath.Join(base, "a-file")
	os.WriteFile(file, nil, 0o600)
	cases := []struct{ name, tmp, want string }{
		{"space", mk("with space", 0o700), "spaces or special characters"},
		{"single quote", mk("it's", 0o700), "spaces or special characters"},
		{"double quote", mk(`say"hi"`, 0o700), "spaces or special characters"},
		{"dollar", mk("$HOME", 0o700), "spaces or special characters"},
		{"semicolon", mk("a;b", 0o700), "spaces or special characters"},
		{"brace", mk("{batch.input}", 0o700), "spaces or special characters"},
		{"non-ASCII", mk("zürich", 0o700), "spaces or special characters"},
		{"newline", mk("two\nlines", 0o700), "spaces or special characters"},
		{"missing", filepath.Join(base, "does-not-exist"), "does not exist or is not a directory"},
		{"a file", file, "does not exist or is not a directory"},
		{"relative", "relative/tmp", "not an absolute path"},
	}
	if os.Geteuid() != 0 { // root may write anywhere
		cases = append(cases, struct{ name, tmp, want string }{"read-only", mk("read-only", 0o500), "is not writable"})
	}
	perBatch := pipeDir(t, batchFront("copy", "{maxItems: 3, delivery: file}", `["cp", "{batch.input}", "{batch.output}"]`, ""), map[string]string{})
	longRunning := pipeDir(t, batchFront("x", "{maxItems: 3, delivery: file}", `["./p.sh"]`, ""), map[string]string{"p.sh": "#!/bin/sh\ncat >/dev/null\n"})
	lines := pipeDir(t, batchFront("ident", "{maxItems: 3}", `["./id.sh"]`, ""), map[string]string{
		"id.sh": "#!/bin/sh\nwhile IFS= read -r line; do printf '%s\\n' \"$line\"; done\n"})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("TMPDIR", c.tmp)
			for kind, dir := range map[string]string{"per batch": perBatch, "long-running": longRunning} {
				plan, err := compile(t, exec.New(), dir, trusted)
				e := errs.As(err, errs.Runtime)
				if plan != nil || errs.CodeOf(err) != errs.Unsupported {
					t.Fatalf("%s: plan %v, err %v", kind, plan != nil, err)
				}
				if !strings.Contains(e.Message, "batch file delivery cannot use the temporary directory") || !strings.Contains(e.Message, c.want) ||
					!strings.Contains(e.Hint, "set TMPDIR to an existing, writable directory") || !strings.Contains(e.Hint, "TMPDIR=/tmp") {
					t.Errorf("%s: message %q, hint %q", kind, e.Message, e.Hint)
				}
			}
			if left, _ := os.ReadDir(c.tmp); len(left) > 0 {
				t.Errorf("something was left in the refused directory: %v", left)
			}
		})
	}
	// delivery lines has no paths to substitute: an odd TMPDIR is fine
	t.Run("lines delivery with a space", func(t *testing.T) {
		t.Setenv("TMPDIR", cases[0].tmp)
		res := run(t, exec.New(), lines, trusted, stream.FromItems(numbers(7)...))
		if res.err != nil || strings.Join(res.out, ",") != "0,1,2,3,4,5,6" {
			t.Fatalf("out %v, err %v", res.out, res.err)
		}
	})
	// and a missing TMPDIR fails any subprocess pipe at run time with a pointer to TMPDIR
	t.Run("lines delivery without a temporary directory", func(t *testing.T) {
		t.Setenv("TMPDIR", filepath.Join(base, "does-not-exist"))
		res := run(t, exec.New(), lines, trusted, stream.FromItems(numbers(2)...))
		e := errs.As(res.err, errs.Runtime)
		if res.err == nil || e.Code != errs.Runtime || !strings.Contains(e.Message, "cannot create a temporary directory") || !strings.Contains(e.Hint, "TMPDIR") {
			t.Fatalf("err %v (hint %q)", res.err, e.Hint)
		}
	})
}

// A `windows` input in batch mode: one window frame is one item, so a batch
// is an array of whole frames (delivery lines) or a file with one frame per
// line (delivery file). Frames are never split or merged by batching.
func TestBatchWindowsInput(t *testing.T) {
	needPython(t)
	frame := func(i int, items string) stream.Item {
		return stream.Raw([]byte(fmt.Sprintf(`{"window":{"index":%d,"partition":null,"start":%d,"end":%d,"final":true,"partial":false},"items":%s}`, i, i*2, i*2+2, items)))
	}
	frames := []stream.Item{frame(0, "[1,2]"), frame(1, "[3,4]"), frame(2, "[5,6]"), frame(3, "[7,8]"), frame(4, "[9]")}
	body := `
cfg = json.load(open(os.environ["OPENFLANGE_CONFIG"]))
assert cfg["inputs"]["in"]["mediaType"].startswith("application/x-ndjson"), cfg["inputs"]
def summarise(frames):
    for f in frames:
        assert set(f) == {"window", "items"}, f
    return [{"index": f["window"]["index"], "sum": sum(f["items"]), "framesInBatch": len(frames)} for f in frames]
for line in sys.stdin:
    if cfg["batch"]["delivery"] == "file":
        req = json.loads(line)
        out = summarise([json.loads(l) for l in open(req["input"])])
        open(req["output"], "w").write("".join(json.dumps(o) + "\n" for o in out))
        print('{"ok": true}', flush=True)
    else:
        print(json.dumps(summarise(json.loads(line))), flush=True)
`
	for _, delivery := range []string{"lines", "file"} {
		t.Run(delivery, func(t *testing.T) {
			_, empty := privateTmp(t)
			dir := pipeDir(t, "id: p\nrequires: [windows]\nscope: window\ncardinality: one-to-one\nbatch: {maxItems: 2, maxWaitMs: 60000, delivery: "+delivery+"}\n"+
				"inputs:\n  in: {kind: windows}\noutputs:\n  out: {}\nimplementation: {type: executable, command: [\"./p.py\"]}\npermissions: {subprocess: true}\n",
				map[string]string{"p.py": "#!/usr/bin/env python3\nimport json, os, sys, time\n" + body})
			reg := adapter.NewRegistry()
			reg.Register(exec.New())
			reg.SetFeature("windows", true)
			reg.SetFeature(manifest.FeatureBatch, true)
			plan, err := pipeline.Compile(context.Background(), dir, pipeline.Options{Registry: reg, Trusted: true})
			if err != nil {
				t.Fatal(err)
			}
			out := &stream.Collector{}
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			rep, err := runner.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": stream.FromItems(frames...)}, Outputs: map[string]stream.Writer{"out": out}})
			if err != nil {
				t.Fatal(err)
			}
			want := `{"index": 0, "sum": 3, "framesInBatch": 2},{"index": 1, "sum": 7, "framesInBatch": 2},{"index": 2, "sum": 11, "framesInBatch": 2},` +
				`{"index": 3, "sum": 15, "framesInBatch": 2},{"index": 4, "sum": 9, "framesInBatch": 1}`
			if got := strings.Join(out.Strings(), ","); got != want {
				t.Errorf("out %s", got)
			}
			// counters and batch statistics count frames
			n := rep.Nodes["p"]
			if n.Ports.Inputs["in"].Records != 5 || n.Batch == nil || n.Batch.Batches != 3 || n.Batch.MaxBatchItems != 2 {
				t.Errorf("in %+v, batch %+v", n.Ports.Inputs["in"], n.Batch)
			}
			empty()
		})
	}
}

// Node.js as a batch script (`type: script, language: node`), in both
// delivery modes: order, counts and one-to-one hold over many small batches.
func TestBatchNodeScript(t *testing.T) {
	if _, err := osexec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	scripts := map[string]string{
		"lines": `const rl = require('node:readline').createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', (line) => { const xs = JSON.parse(line); process.stdout.write(JSON.stringify(xs.map((x) => ({ x, n: xs.length }))) + '\n'); });
`,
		"file": `const fs = require('node:fs');
const cfg = JSON.parse(fs.readFileSync(process.env.OPENFLANGE_CONFIG, 'utf8'));
if (cfg.batch.delivery !== 'file') process.exit(3);
const rl = require('node:readline').createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', (line) => {
  const req = JSON.parse(line);
  const xs = fs.readFileSync(req.input, 'utf8').split('\n').filter((l) => l !== '').map((l) => JSON.parse(l));
  if (xs.length !== req.items) process.exit(4);
  fs.writeFileSync(req.output, xs.map((x) => JSON.stringify({ x, n: xs.length }) + '\n').join(''));
  process.stdout.write('{"ok":true}\n');
});
`,
	}
	for delivery, script := range scripts {
		t.Run(delivery, func(t *testing.T) {
			_, empty := privateTmp(t)
			dir := pipeDir(t, "id: p\ncardinality: one-to-one\nbatch: {maxItems: 7, maxWaitMs: 60000, delivery: "+delivery+"}\ninputs:\n  in: {}\noutputs:\n  out: {}\n"+
				"implementation: {type: script, language: node, path: p.js}\npermissions: {subprocess: true}\n", map[string]string{"p.js": script})
			const n = 5000
			res := run(t, exec.New(), dir, trusted, stream.FromItems(numbers(n)...))
			if res.err != nil || len(res.out) != n {
				t.Fatalf("%d items, err %v", len(res.out), res.err)
			}
			for i, s := range res.out {
				var o struct{ X, N int }
				if err := json.Unmarshal([]byte(s), &o); err != nil || o.X != i || o.N < 1 || o.N > 7 {
					t.Fatalf("item %d: %s", i, s)
				}
			}
			b := res.rep.Nodes["p"].Batch
			if b == nil || b.MaxBatchItems != 7 || b.Batches != (n+6)/7 {
				t.Errorf("batch statistics: %+v", b)
			}
			empty()
		})
	}
}

// BenchmarkBatchRunnerOverhead measures the runner's own cost of batch
// delivery: the process on the other side does nothing but echo (lines) or
// copy a file (file), so encoding array lines, splitting the answers and
// spooling and reading batch files are what is timed.
//
//	go test ./adapter/exec -run '^$' -bench BatchRunnerOverhead -benchtime 3x
func BenchmarkBatchRunnerOverhead(b *testing.B) {
	const n = 200_000
	items := make([]stream.Item, n)
	for i := range items {
		items[i] = stream.Raw([]byte(fmt.Sprintf(`{"id":%d,"name":" Grace Hopper ","qty":%d,"unitCents":%d}`, i, i%20+1, 100+i%9000)))
	}
	var batches []stream.Batch
	for i := 0; i < n; i += stream.MaxBatchItems {
		batches = append(batches, stream.NewBatch(items[i:min(i+stream.MaxBatchItems, n):min(i+stream.MaxBatchItems, n)]))
	}
	self, _ := os.Executable()
	for _, c := range []struct {
		name, mode, delivery string
		maxItems             int
	}{
		{"lines-100", "batch-echo", "lines", 100},
		{"lines-1000", "batch-echo", "lines", 1000},
		{"lines-10000", "batch-echo", "lines", 10000},
		{"file-1000", "batch-copy", "file", 1000},
		{"file-10000", "batch-copy", "file", 10000},
	} {
		b.Run(c.name, func(b *testing.B) {
			tmp := b.TempDir()
			b.Setenv("TMPDIR", tmp)
			dir := b.TempDir()
			front := fmt.Sprintf("id: echo\ncardinality: one-to-one\nbatch: {maxItems: %d, maxWaitMs: 1000, delivery: %s}\ninputs:\n  in: {}\noutputs:\n  out: {}\n"+
				"implementation: {type: executable, env: {HELPER_MODE: %s}, command: [%q]}\npermissions: {subprocess: true}\n", c.maxItems, c.delivery, c.mode, self)
			if err := os.WriteFile(filepath.Join(dir, "OPENFLANGE.md"), []byte("---\nspec: openflange.org/pipe/v0.1\nversion: 0.1.0\n"+front+tail), 0o644); err != nil {
				b.Fatal(err)
			}
			reg := adapter.NewRegistry()
			reg.Register(exec.New())
			plan, err := pipeline.Compile(context.Background(), dir, pipeline.Options{Registry: reg, Trusted: true})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(n) * int64(items[0].Len()))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got := 0
				sink := stream.WriterFunc(func(ctx context.Context, bt stream.Batch) error { got += bt.Len(); return nil })
				if _, err := runner.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"in": stream.FromBatches(batches...)},
					Outputs: map[string]stream.Writer{"out": sink}}); err != nil {
					b.Fatal(err)
				}
				if got != n {
					b.Fatalf("%d of %d items", got, n)
				}
			}
			b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
		})
	}
}
