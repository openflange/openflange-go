// SPDX-License-Identifier: Apache-2.0

// Command batch measures what batch mode buys, end to end: the same row-wise
// transformation written in R, Python, Node.js, DuckDB SQL and Starlark, run
// by the real `openflange` binary with no batch mode and with batches of 1 to
// 100,000 records, as array lines and as batch files — plus a pipe whose
// every call costs 5 ms.
//
//	benchmarks/batch/run.sh                    # measure everything, write results.json, charts and the README table
//	go run ./benchmarks/batch -render          # only redraw charts and table from results.json
//	go run ./benchmarks/batch -only 'r/|slow'  # measure some cells (results go to a scratch file unless -out is given)
//
// Every run's output is hashed and compared with a reference implementation
// before its time is accepted. See README.md in this directory.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// ---- results document --------------------------------------------------------

const resultsSchema = "openflange-batch-benchmark/v1"

// Results is benchmarks/batch/results.json.
type Results struct {
	Schema      string      `json:"schema"`
	Environment Environment `json:"environment"`
	Dataset     Dataset     `json:"dataset"`
	Method      Method      `json:"method"`
	Cells       []Cell      `json:"cells"`
}

// Environment says where and with what the numbers were measured.
type Environment struct {
	Date        string  `json:"date"` // UTC, RFC 3339
	Commit      string  `json:"commit"`
	CommitDirty bool    `json:"commitDirty"`
	CPUModel    string  `json:"cpuModel"`
	Cores       int     `json:"cores"`
	RAMGiB      float64 `json:"ramGiB"`
	OS          string  `json:"os"`
	Kernel      string  `json:"kernel"`
	Virtualised string  `json:"virtualised,omitempty"`
	TmpDir      string  `json:"tmpDir"`
	TmpFS       string  `json:"tmpFilesystem"`
	Go          string  `json:"go"`
	OpenFlange  string  `json:"openflange"`
	R           string  `json:"r,omitempty"`
	Jsonlite    string  `json:"jsonlite,omitempty"`
	Python      string  `json:"python,omitempty"`
	Node        string  `json:"node,omitempty"`
	DuckDB      string  `json:"duckdb,omitempty"`
	// Load averages (1 minute) of the machine when the run started and
	// ended: other work on a shared machine shows here.
	LoadAverageStart float64 `json:"loadAverageStart"`
	LoadAverageEnd   float64 `json:"loadAverageEnd"`
	DurationSeconds  float64 `json:"durationSeconds"`
}

// Dataset describes the synthetic input.
type Dataset struct {
	Generator      string `json:"generator"`
	Seed           []int  `json:"seed"`
	RecordExample  string `json:"recordExample"`
	OutputExample  string `json:"outputExample"`
	Transformation string `json:"transformation"`
	MaxRecords     int    `json:"maxRecords"`
	BytesPerRecord int    `json:"avgInputBytesPerRecord"`
}

// Method records how cells were measured.
type Method struct {
	RunsPerCell      int     `json:"runsPerCell"`
	MinSecondsTarget float64 `json:"minSecondsTarget"`
	Timing           string  `json:"timing"`
	Verification     string  `json:"verification"`
	RSS              string  `json:"rss"`
}

// Run is one timed execution.
type Run struct {
	WallSeconds      float64  `json:"wallSeconds"`
	RecordsPerSec    float64  `json:"recordsPerSec"`
	RunnerPeakRssMiB float64  `json:"runnerPeakRssMiB"`
	ChildPeakRssMiB  *float64 `json:"childPeakRssMiB"`
}

// Cell is one measured configuration.
type Cell struct {
	Scenario string `json:"scenario"` // tidy | slow-call
	Runtime  string `json:"runtime"`  // r | python | node | duckdb | starlark
	// Mode: none (no batch mode) | lines | file | list (Starlark: a list per call)
	Mode string `json:"mode"`
	// MaxItems is the batch size limit (null without batch mode).
	MaxItems *int   `json:"maxItems"`
	Pipe     string `json:"pipe"`
	Note     string `json:"note,omitempty"`
	Skipped  string `json:"skipped,omitempty"`

	N                   int      `json:"n"`
	Runs                []Run    `json:"runs"`
	MedianRecordsPerSec float64  `json:"medianRecordsPerSec"`
	Min                 float64  `json:"min"`
	Max                 float64  `json:"max"`
	MedianWallSeconds   float64  `json:"medianWallSeconds"`
	PeakRssMiB          float64  `json:"peakRssMiB"` // the larger of the two below
	RunnerPeakRssMiB    float64  `json:"runnerPeakRssMiB"`
	ChildPeakRssMiB     *float64 `json:"childPeakRssMiB"`
	// Batches and AvgBatchItems come from the run report of the last run.
	Batches       *int     `json:"batches"`
	AvgBatchItems *float64 `json:"avgBatchItems"`
	OutputSHA256  string   `json:"outputSha256"`
	Verified      bool     `json:"verified"`
}

func (c *Cell) key() string {
	s := c.Scenario + "/" + c.Runtime + "/" + c.Mode
	if c.MaxItems != nil {
		s += "/" + strconv.Itoa(*c.MaxItems)
	}
	return s
}

// ---- the cells ----------------------------------------------------------------

func cells() []Cell {
	var out []Cell
	add := func(scenario, rt, mode, pipe, note string, sizes ...int) {
		if len(sizes) == 0 {
			out = append(out, Cell{Scenario: scenario, Runtime: rt, Mode: mode, Pipe: pipe, Note: note})
		}
		for _, n := range sizes {
			out = append(out, Cell{Scenario: scenario, Runtime: rt, Mode: mode, MaxItems: &n, Pipe: pipe, Note: note})
		}
	}
	for _, rt := range []string{"r", "python", "node"} {
		add("tidy", rt, "none", rt+"/none", "one record per line on stdin and stdout")
		add("tidy", rt, "lines", rt+"/lines", "", 1, 10, 100, 1_000, 10_000)
		add("tidy", rt, "file", rt+"/file", "long-running process, one NDJSON file per batch", 100, 1_000, 10_000)
	}
	add("tidy", "duckdb", "none", "duckdb/none", "not a streaming mode: one duckdb process reads the whole input (scope: dataset)")
	add("tidy", "duckdb", "file", "duckdb/file", "one duckdb process per batch file", 100, 1_000, 10_000, 100_000)
	add("tidy", "starlark", "none", "starlark/none", "in-process: process(item, params) per record")
	add("tidy", "starlark", "list", "starlark/list", "in-process: process_batch(items, params) per batch", 1, 10, 100, 1_000, 10_000)
	add("slow-call", "python", "none", "slow/none", "5 ms per record (one call per record)")
	add("slow-call", "python", "lines", "slow/lines", "5 ms per batch (one call per batch)", 1, 10, 100, 1_000, 10_000)
	return out
}

var needs = map[string]string{"r": "Rscript", "python": "python3", "node": "node", "duckdb": "duckdb"}

// ladder is the set of dataset sizes a cell may be measured with.
var ladder = []int{1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000, 200_000, 500_000, 1_000_000}

// ---- measuring ------------------------------------------------------------------

type bench struct {
	openflange string
	pipes      string
	work       string
	runs       int
	minSeconds float64
	maxN       int
	fixedN     int
	data       map[int]dataFile
	logf       func(string, ...any)
}

type dataFile struct {
	path, expected string
	bytes          int64
}

func (b *bench) dataset(n int) (dataFile, error) {
	if d, ok := b.data[n]; ok {
		return d, nil
	}
	path := filepath.Join(b.work, fmt.Sprintf("records-%d.ndjson", n))
	expected, size, err := writeDataset(path, n)
	if err != nil {
		return dataFile{}, err
	}
	d := dataFile{path, expected, size}
	b.data[n] = d
	return d, nil
}

type runInfo struct {
	Run
	batches *int
	avg     *float64
	sha     string
}

// once runs the cell's pipe over the first n records, verifies the output
// against the reference and returns the measurements.
func (b *bench) once(c *Cell, n int) (runInfo, error) {
	var info runInfo
	d, err := b.dataset(n)
	if err != nil {
		return info, err
	}
	out := filepath.Join(b.work, "out.ndjson")
	rep := filepath.Join(b.work, "report.json")
	os.Remove(out)
	os.Remove(rep)
	args := []string{"run", filepath.Join(b.pipes, filepath.FromSlash(c.Pipe)), "--grant", "subprocess",
		"--input", "records=" + d.path, "--output", "records=" + out, "--report", rep, "--quiet"}
	if c.MaxItems != nil {
		args = append(args, "--batch", strconv.Itoa(*c.MaxItems))
	}
	cmd := exec.Command(b.openflange, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	cmd.Env = append(os.Environ(), "NO_COLOR=1")
	start := time.Now()
	if err := cmd.Start(); err != nil {
		return info, err
	}
	rss := sampleRSS(cmd.Process.Pid)
	werr := cmd.Wait()
	wall := time.Since(start)
	runner, child := rss.stop()
	if werr != nil {
		return info, fmt.Errorf("openflange %s: %v\n%s", strings.Join(args, " "), werr, tail(stderr.String(), 2000))
	}
	sum, lines, err := hashFile(out)
	if err != nil {
		return info, err
	}
	if lines != n || sum != d.expected {
		return info, fmt.Errorf("WRONG OUTPUT from %s with %d records: %d lines, sha256 %s; the reference has %d lines, sha256 %s",
			c.key(), n, lines, sum, n, d.expected)
	}
	info.sha = sum
	info.WallSeconds = round(wall.Seconds(), 4)
	info.RecordsPerSec = round(float64(n)/wall.Seconds(), 1)
	info.RunnerPeakRssMiB = round(runner, 1)
	if child > 0 {
		v := round(child, 1)
		info.ChildPeakRssMiB = &v
	}
	var report struct {
		Nodes map[string]struct {
			Batch *struct {
				Batches       int     `json:"batches"`
				AvgBatchItems float64 `json:"avgBatchItems"`
			} `json:"batch"`
		} `json:"nodes"`
	}
	if raw, err := os.ReadFile(rep); err == nil && json.Unmarshal(raw, &report) == nil {
		for _, node := range report.Nodes {
			if node.Batch != nil {
				info.batches, info.avg = &node.Batch.Batches, &node.Batch.AvgBatchItems
			}
		}
	}
	return info, nil
}

// measure calibrates the dataset size of a cell so that one run takes at
// least minSeconds (where the largest dataset allows), then times it.
func (b *bench) measure(c *Cell) error {
	n := ladder[0]
	if b.fixedN > 0 {
		n = b.fixedN
	} else {
		for {
			info, err := b.once(c, n)
			if err != nil {
				return err
			}
			if info.WallSeconds >= b.minSeconds || n >= b.maxN {
				break
			}
			want := float64(n) * b.minSeconds * 1.3 / math.Max(info.WallSeconds, 0.02)
			next := b.maxN
			for _, l := range ladder {
				if l > n && float64(l) >= want && l <= b.maxN {
					next = l
					break
				}
			}
			if next <= n {
				break
			}
			n = next
		}
	}
	c.N = n
	var rates, walls []float64
	for i := 0; i < b.runs; i++ {
		info, err := b.once(c, n)
		if err != nil {
			return err
		}
		c.Runs = append(c.Runs, info.Run)
		rates = append(rates, info.RecordsPerSec)
		walls = append(walls, info.WallSeconds)
		c.RunnerPeakRssMiB = math.Max(c.RunnerPeakRssMiB, info.RunnerPeakRssMiB)
		if info.ChildPeakRssMiB != nil && (c.ChildPeakRssMiB == nil || *info.ChildPeakRssMiB > *c.ChildPeakRssMiB) {
			c.ChildPeakRssMiB = info.ChildPeakRssMiB
		}
		c.Batches, c.AvgBatchItems, c.OutputSHA256 = info.batches, info.avg, info.sha
	}
	c.Verified = true
	c.MedianRecordsPerSec, c.MedianWallSeconds = median(rates), median(walls)
	sort.Float64s(rates)
	c.Min, c.Max = rates[0], rates[len(rates)-1]
	c.PeakRssMiB = c.RunnerPeakRssMiB
	if c.ChildPeakRssMiB != nil {
		c.PeakRssMiB = math.Max(c.PeakRssMiB, *c.ChildPeakRssMiB)
	}
	return nil
}

func median(xs []float64) float64 {
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return round((s[len(s)/2-1]+s[len(s)/2])/2, 4)
}

func round(x float64, digits int) float64 {
	p := math.Pow(10, float64(digits))
	return math.Round(x*p) / p
}

func tail(s string, n int) string {
	if len(s) > n {
		return "…" + s[len(s)-n:]
	}
	return s
}

// ---- peak RSS -------------------------------------------------------------------

// rssSampler polls /proc every few milliseconds for the peak resident set
// size (VmHWM) of the runner and of its descendants. VmHWM is itself a
// high-water mark, so only what a process gains in its last milliseconds, or a
// child that lives shorter than the polling interval, can be missed.
type rssSampler struct {
	stopc chan struct{}
	done  chan struct{}
	run   float64 // MiB
	child float64
}

func sampleRSS(pid int) *rssSampler {
	s := &rssSampler{stopc: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		t := time.NewTicker(5 * time.Millisecond)
		defer t.Stop()
		for {
			if v := vmHWM(pid); v > s.run {
				s.run = v
			}
			for _, c := range descendants(pid, 0) {
				if v := vmHWM(c); v > s.child {
					s.child = v
				}
			}
			select {
			case <-s.stopc:
				return
			case <-t.C:
			}
		}
	}()
	return s
}

func (s *rssSampler) stop() (runner, child float64) {
	close(s.stopc)
	<-s.done
	return s.run, s.child
}

func vmHWM(pid int) float64 {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if rest, ok := strings.CutPrefix(line, "VmHWM:"); ok {
			kb, _ := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), "kB")), 64)
			return kb / 1024
		}
	}
	return 0
}

func descendants(pid, depth int) []int {
	if depth > 4 {
		return nil
	}
	var out []int
	tasks, _ := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
	for _, t := range tasks {
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/task/%s/children", pid, t.Name()))
		if err != nil {
			continue
		}
		for _, f := range strings.Fields(string(raw)) {
			if c, err := strconv.Atoi(f); err == nil {
				out = append(out, c)
				out = append(out, descendants(c, depth+1)...)
			}
		}
	}
	return out
}

// ---- environment ------------------------------------------------------------------

func output(name string, args ...string) string {
	cmd := exec.Command(name, args...)
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func firstLine(s string) string {
	s, _, _ = strings.Cut(s, "\n")
	return strings.TrimSpace(s)
}

func loadAverage() float64 {
	raw, _ := os.ReadFile("/proc/loadavg")
	if f := strings.Fields(string(raw)); len(f) > 0 {
		v, _ := strconv.ParseFloat(f[0], 64)
		return v
	}
	return 0
}

func environment(root, openflange string) Environment {
	e := Environment{Date: time.Now().UTC().Format(time.RFC3339), Cores: runtime.NumCPU(), Go: runtime.Version(), TmpDir: os.TempDir(),
		LoadAverageStart: loadAverage()}
	e.Commit = output("git", "-C", root, "rev-parse", "HEAD")
	e.CommitDirty = output("git", "-C", root, "status", "--porcelain", "--untracked-files=no") != ""
	if raw, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		if m := regexp.MustCompile(`(?m)^model name\s*:\s*(.+)$`).FindStringSubmatch(string(raw)); m != nil {
			e.CPUModel = strings.TrimSpace(m[1])
		}
		if strings.Contains(string(raw), " hypervisor") {
			e.Virtualised = "yes (the CPU reports a hypervisor)"
		}
	}
	if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
		if m := regexp.MustCompile(`MemTotal:\s*(\d+) kB`).FindStringSubmatch(string(raw)); m != nil {
			kb, _ := strconv.ParseFloat(m[1], 64)
			e.RAMGiB = round(kb/(1<<20), 1)
		}
	}
	if raw, err := os.ReadFile("/etc/os-release"); err == nil {
		if m := regexp.MustCompile(`(?m)^PRETTY_NAME="?([^"\n]+)"?$`).FindStringSubmatch(string(raw)); m != nil {
			e.OS = m[1]
		}
	}
	e.Kernel = output("uname", "-sr")
	var st syscall.Statfs_t
	if syscall.Statfs(os.TempDir(), &st) == nil {
		names := map[int64]string{0x01021994: "tmpfs", 0xEF53: "ext2/3/4", 0x58465342: "xfs", 0x9123683E: "btrfs", 0x794C7630: "overlayfs", 0x2FC12FC1: "zfs"}
		e.TmpFS = names[int64(st.Type)]
		if e.TmpFS == "" {
			e.TmpFS = fmt.Sprintf("type 0x%X", int64(st.Type))
		}
	}
	e.OpenFlange = firstLine(output(openflange, "version"))
	e.R = output("Rscript", "--vanilla", "-e", `cat(R.version.string)`)
	e.Jsonlite = output("Rscript", "--vanilla", "-e", `cat(as.character(packageVersion("jsonlite")))`)
	e.Python = strings.TrimPrefix(output("python3", "--version"), "Python ")
	e.Node = strings.TrimPrefix(output("node", "--version"), "v")
	e.DuckDB = firstLine(output("duckdb", "-no-init", "-noheader", "-list", "-c", "select version()"))
	return e
}

// ---- main ---------------------------------------------------------------------------

func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if raw, err := os.ReadFile(filepath.Join(dir, "go.mod")); err == nil && strings.Contains(string(raw), "module github.com/openflange/openflange-go") {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("run this inside the openflange-go repository")
		}
		dir = parent
	}
}

func main() {
	var (
		render     = flag.Bool("render", false, "do not measure: redraw the charts and the README table from results.json")
		out        = flag.String("out", "", "where to write the results (default: benchmarks/batch/results.json for a full run, a scratch file with -only or -n)")
		only       = flag.String("only", "", "measure only the cells whose key (scenario/runtime/mode/maxItems) matches this regular expression")
		runs       = flag.Int("runs", 3, "timed runs per cell (at least 3 for published results)")
		minSeconds = flag.Float64("min-seconds", 2, "choose each cell's dataset size so that one run takes at least this long, where the largest dataset allows")
		maxN       = flag.Int("max-n", maxRecords, "largest dataset size")
		fixedN     = flag.Int("n", 0, "use this dataset size for every cell instead of calibrating")
		openflange = flag.String("openflange", "", "the openflange binary to measure (default: build ./cmd/openflange)")
	)
	flag.Parse()
	if err := mainErr(*render, *out, *only, *runs, *minSeconds, *maxN, *fixedN, *openflange); err != nil {
		fmt.Fprintln(os.Stderr, "batch benchmark:", err)
		os.Exit(1)
	}
}

func mainErr(render bool, out, only string, runs int, minSeconds float64, maxN, fixedN int, openflange string) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	dir := filepath.Join(root, "benchmarks", "batch")
	published := filepath.Join(dir, "results.json")
	if render {
		return renderAll(dir, published)
	}
	if maxN > maxRecords || maxN < ladder[0] || runs < 1 || fixedN > maxRecords {
		return fmt.Errorf("-max-n and -n are at most %d and -runs at least 1", maxRecords)
	}
	partial := only != "" || fixedN > 0 || maxN != maxRecords || runs < 3
	work, err := os.MkdirTemp("", "openflange-bench-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	if out == "" {
		out = published
		if partial {
			out = filepath.Join(os.TempDir(), "openflange-batch-benchmark-partial.json")
		}
	}
	if openflange == "" {
		openflange = filepath.Join(work, "openflange")
		build := exec.Command("go", "build", "-o", openflange, "./cmd/openflange")
		build.Dir = root
		if msg, err := build.CombinedOutput(); err != nil {
			return fmt.Errorf("go build ./cmd/openflange: %v\n%s", err, msg)
		}
	}
	var filter *regexp.Regexp
	if only != "" {
		if filter, err = regexp.Compile(only); err != nil {
			return err
		}
	}
	b := &bench{openflange: openflange, pipes: filepath.Join(dir, "pipes"), work: work, runs: runs, minSeconds: minSeconds, maxN: maxN, fixedN: fixedN,
		data: map[int]dataFile{}}
	g := newGenerator()
	example := g.next()
	_, size, err := writeDataset(filepath.Join(work, "probe.ndjson"), 10_000)
	if err != nil {
		return err
	}
	res := &Results{Schema: resultsSchema, Environment: environment(root, openflange),
		Dataset: Dataset{Generator: "benchmarks/batch/data.go (math/rand/v2 PCG); a cell with n records reads the first n",
			Seed: []int{datasetSeed1, datasetSeed2}, RecordExample: example.input(), OutputExample: example.tidy(),
			Transformation: "name: trimmed and upper-cased; nameLength: its length; total: qty × unitCents; tier: A from 500,000, B from 50,000, otherwise C",
			MaxRecords:     maxRecords, BytesPerRecord: int(size / 10_000)},
		Method: Method{RunsPerCell: runs, MinSecondsTarget: minSeconds,
			Timing:       "wall-clock time of one `openflange run <pipe> --input records=<file> --output records=<file>` process from start to exit: runner start, interpreter start, reading, the pipe, writing; recordsPerSec = n / wallSeconds",
			Verification: "the SHA-256 of every run's output file equals that of the reference implementation's output for the same n (benchmarks/batch/data.go), byte for byte",
			RSS:          "peak resident set size (VmHWM in /proc/<pid>/status, sampled every 5 ms) of the runner process and of the largest process it started"}}
	started := time.Now()
	for _, c := range cells() {
		if filter != nil && !filter.MatchString(c.key()) {
			continue
		}
		if tool := needs[c.Runtime]; tool != "" {
			if _, err := exec.LookPath(tool); err != nil {
				c.Skipped = tool + " is not on PATH"
				c.Runs = []Run{}
				res.Cells = append(res.Cells, c)
				fmt.Fprintf(os.Stderr, "%-36s SKIPPED: %s\n", c.key(), c.Skipped)
				continue
			}
		}
		if err := b.measure(&c); err != nil {
			return err
		}
		res.Cells = append(res.Cells, c)
		fmt.Fprintf(os.Stderr, "%-36s n=%-8d %12.0f records/s  (min %.0f, max %.0f; %.2f s)\n", c.key(), c.N, c.MedianRecordsPerSec, c.Min, c.Max, c.MedianWallSeconds)
	}
	res.Environment.LoadAverageEnd = loadAverage()
	res.Environment.DurationSeconds = round(time.Since(started).Seconds(), 0)
	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(out, append(raw, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "wrote", out)
	if out == published {
		return renderAll(dir, published)
	}
	return nil
}
