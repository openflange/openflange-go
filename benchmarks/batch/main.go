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
// The runner is safe to start on a shared machine: by default it confines
// itself and everything it starts to two CPUs at the lowest CPU and I/O
// priority, keeps its files out of /tmp, stops a run that exceeds a memory
// or time limit, and waits for the machine to be quiet (limits.go). On a
// machine of your own, -dedicated lifts that.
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
	// Confinement says how the benchmark was held back (limits.go).
	Confinement Confinement `json:"confinement"`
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
	// LoadAverage is the machine's 1-minute load average just before the run.
	LoadAverage float64 `json:"loadAverage"`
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
	// MeasuredAgain is set when the cell was measured again after the full
	// run (-update), for example because something else disturbed it.
	MeasuredAgain string `json:"measuredAgain,omitempty"`

	// LoadAverageBefore and LoadAverageAfter are the machine's 1-minute load
	// averages around the cell; Noisy says that one of them was above the
	// limit (Confinement.MaxLoad), so other work competed with this cell.
	LoadAverageBefore float64 `json:"loadAverageBefore"`
	LoadAverageAfter  float64 `json:"loadAverageAfter"`
	Noisy             bool    `json:"noisy"`
	CellSeconds       float64 `json:"cellSeconds"`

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
	// BatchShortfall says that the batches the run report recorded were on
	// average smaller than 90 % of maxItems (maxWaitMs flushed them early,
	// or n is too small): the cell then does not measure its label.
	BatchShortfall bool `json:"batchShortfall,omitempty"`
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

// The cells and size of -quick: per runtime the baseline and one batch
// size of each delivery, on 2,000 records, one run each.
const (
	quickCells = `^tidy/(r|python|node)/(none|lines/100|file/1000)$|^tidy/duckdb/(none|file/1000)$|^tidy/starlark/(none|list/100)$|^slow-call/python/(none|lines/100)$`
	quickN     = 2_000
)

// minBatches is the least number of full batches in a calibrated run.
const minBatches = 5

// ladder is the set of dataset sizes a cell may be measured with.
var ladder = []int{1_000, 2_000, 3_000, 5_000, 7_500, 10_000, 15_000, 20_000, 30_000, 50_000, 75_000, 100_000, 150_000, 200_000, 300_000, 500_000, 750_000, 1_000_000}

// ---- measuring ------------------------------------------------------------------

type bench struct {
	openflange string
	pipes      string
	work       string // emptied after every cell
	runs       int
	minSeconds float64
	maxN       int
	fixedN     int
	lim        limits
	data       map[int]dataFile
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

// clean empties the working directory: nothing of a cell outlives it.
func (b *bench) clean() error {
	b.data = map[int]dataFile{}
	entries, err := os.ReadDir(b.work)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Name() == "bin" {
			continue
		}
		if err := os.RemoveAll(filepath.Join(b.work, e.Name())); err != nil {
			return err
		}
	}
	return os.MkdirAll(filepath.Join(b.work, "tmp"), 0o700)
}

type runInfo struct {
	Run
	batches *int
	avg     *float64
	sha     string
}

// errLimit is a run that was stopped by a limit: the cell is recorded as
// not measured and the benchmark goes on.
type errLimit struct{ msg string }

func (e *errLimit) Error() string { return e.msg }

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
	cmd.Env = append(os.Environ(), "NO_COLOR=1", "TMPDIR="+filepath.Join(b.work, "tmp"))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // so that a limit can stop the pipe's processes too
	start := time.Now()
	if err := cmd.Start(); err != nil {
		return info, err
	}
	rss := watch(cmd.Process.Pid, b.lim)
	werr := cmd.Wait()
	wall := time.Since(start)
	runner, child, stopped := rss.stop()
	syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) // whatever is left of the group
	if stopped != "" {
		return info, &errLimit{stopped}
	}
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

// calibrate chooses the dataset size of a cell so that one run takes about
// minSeconds (where the largest dataset allows). Every calibration run is
// verified against the reference output like a timed run.
func (b *bench) calibrate(c *Cell) error {
	// The dataset holds at least minBatches full batches: a run of one
	// batch measures start-up, not the batch size it is labelled with.
	n := ladder[0]
	if c.MaxItems != nil {
		for _, l := range ladder {
			if l >= minBatches**c.MaxItems {
				n = l
				break
			}
		}
		n = min(max(n, ladder[0]), b.maxN)
	}
	if b.fixedN > 0 {
		c.N = b.fixedN
		_, err := b.once(c, c.N) // verified once before timing
		return err
	}
	for {
		info, err := b.once(c, n)
		if err != nil {
			return err
		}
		if info.WallSeconds >= b.minSeconds && n < b.maxN {
			// long enough — or the machine stalled this one run (at the
			// lowest priority that happens): look twice before settling
			// on a dataset that may be far too small
			again, err := b.once(c, n)
			if err != nil {
				return err
			}
			info.WallSeconds = math.Min(info.WallSeconds, again.WallSeconds)
		}
		if info.WallSeconds >= b.minSeconds || n >= b.maxN {
			break
		}
		// the smallest size that should take minSeconds, with a quarter to spare
		want := float64(n) * b.minSeconds * 1.25 / math.Max(info.WallSeconds, 0.02)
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
	c.N = n
	return nil
}

// timed runs a calibrated cell once more and records the run with the load
// average before it.
func (b *bench) timed(c *Cell) error {
	load := loadAverage()
	if len(c.Runs) == 0 {
		c.LoadAverageBefore = load
	}
	info, err := b.once(c, c.N)
	if err != nil {
		return err
	}
	info.Run.LoadAverage = load
	c.Runs = append(c.Runs, info.Run)
	c.LoadAverageAfter = loadAverage()
	if b.lim.MaxLoad > 0 && math.Max(load, c.LoadAverageAfter) > b.lim.MaxLoad {
		c.Noisy = true
	}
	c.RunnerPeakRssMiB = math.Max(c.RunnerPeakRssMiB, info.RunnerPeakRssMiB)
	if info.ChildPeakRssMiB != nil && (c.ChildPeakRssMiB == nil || *info.ChildPeakRssMiB > *c.ChildPeakRssMiB) {
		c.ChildPeakRssMiB = info.ChildPeakRssMiB
	}
	c.Batches, c.AvgBatchItems, c.OutputSHA256 = info.batches, info.avg, info.sha
	return nil
}

// finish computes a cell's summary from its timed runs.
func (c *Cell) finish() {
	var rates, walls []float64
	for _, r := range c.Runs {
		rates = append(rates, r.RecordsPerSec)
		walls = append(walls, r.WallSeconds)
	}
	c.Verified = true
	if c.MaxItems != nil && c.AvgBatchItems != nil && *c.AvgBatchItems < 0.9*float64(min(*c.MaxItems, c.N)) {
		c.BatchShortfall = true
	}
	c.MedianRecordsPerSec, c.MedianWallSeconds = median(rates), median(walls)
	sort.Float64s(rates)
	c.Min, c.Max = rates[0], rates[len(rates)-1]
	c.PeakRssMiB = c.RunnerPeakRssMiB
	if c.ChildPeakRssMiB != nil {
		c.PeakRssMiB = math.Max(c.PeakRssMiB, *c.ChildPeakRssMiB)
	}
}

// responsive pauses while the machine is too slow to answer: when starting
// `uptime` takes longer than a second, everything on it is starved, and the
// benchmark waits (up to 5 minutes) instead of adding to it. It returns the
// seconds paused.
func responsive() float64 {
	paused := 0.0
	for i := 0; i < 10; i++ {
		start := time.Now()
		_ = exec.Command("uptime").Run()
		if time.Since(start) < time.Second {
			return paused
		}
		fmt.Fprintf(os.Stderr, "the machine is slow to answer (uptime took %s): pausing 30 s\n", time.Since(start).Round(time.Millisecond))
		time.Sleep(30 * time.Second)
		paused += 30
	}
	return paused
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

// loadAverage is the machine's 1-minute load average (Linux: /proc/loadavg;
// macOS: sysctl vm.loadavg, "{ 1.23 1.10 1.00 }").
func loadAverage() float64 {
	raw, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		raw = []byte(strings.Trim(output("sysctl", "-n", "vm.loadavg"), "{} "))
	}
	if f := strings.Fields(string(raw)); len(f) > 0 {
		v, _ := strconv.ParseFloat(f[0], 64)
		return v
	}
	return 0
}

func environment(root, openflange string) Environment {
	e := Environment{Date: time.Now().UTC().Format(time.RFC3339), Cores: runtime.NumCPU(), Go: runtime.Version(),
		LoadAverageStart: loadAverage()}
	e.Commit = output("git", "-C", root, "rev-parse", "HEAD")
	e.CommitDirty = output("git", "-C", root, "status", "--porcelain", "--untracked-files=no") != ""
	if raw, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		// all CPUs of the machine, not only those this process is pinned to
		if n := strings.Count(string(raw), "\nprocessor\t") + map[bool]int{true: 1}[strings.HasPrefix(string(raw), "processor\t")]; n > 0 {
			e.Cores = n
		}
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
	if runtime.GOOS == "darwin" {
		e.CPUModel = output("sysctl", "-n", "machdep.cpu.brand_string")
		if b, err := strconv.ParseFloat(output("sysctl", "-n", "hw.memsize"), 64); err == nil {
			e.RAMGiB = round(b/(1<<30), 1)
		}
		e.OS = "macOS " + output("sw_vers", "-productVersion")
	}
	e.Kernel = output("uname", "-sr")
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

type options struct {
	render, update, quick bool
	summary               bool
	out, only, openflange string
	runs, maxN, fixedN    int
	minSeconds            float64
	lim                   limits
}

func main() {
	var o options
	flag.BoolVar(&o.render, "render", false, "do not measure: redraw the charts and the README table from results.json")
	flag.StringVar(&o.out, "out", "", "where to write the results (default: benchmarks/batch/results.json for a full run, a scratch file with -only or -n)")
	flag.StringVar(&o.only, "only", "", "measure only the cells whose key (scenario/runtime/mode/maxItems) matches this regular expression")
	flag.IntVar(&o.runs, "runs", 3, "timed runs per cell (3 for published results; more than 3 only with -dedicated)")
	flag.Float64Var(&o.minSeconds, "min-seconds", 2, "choose each cell's dataset size so that one run takes about this long, where the largest dataset allows")
	flag.IntVar(&o.maxN, "max-n", maxRecords, "largest dataset size")
	flag.IntVar(&o.fixedN, "n", 0, "use this dataset size for every cell instead of calibrating")
	flag.StringVar(&o.openflange, "openflange", "", "the openflange binary to measure (default: build ./cmd/openflange)")
	flag.BoolVar(&o.summary, "summary", false, "do not measure: check results.json (or -out) — every cell measured and verified, none noisy, short batches or widely spread — and exit 1 if not")
	flag.BoolVar(&o.quick, "quick", false, "smoke test of the setup (a few minutes at most): one run of a few cells per runtime on 2,000 records, every output verified; writes quick/results.json, charts and README under the working directory, never the published files")
	flag.BoolVar(&o.update, "update", false, "with -only: measure those cells again and replace them in results.json")
	o.lim.flags()
	flag.Parse()
	if err := mainErr(o); err != nil {
		fmt.Fprintln(os.Stderr, "batch benchmark:", err)
		os.Exit(1)
	}
}

func mainErr(o options) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	dir := filepath.Join(root, "benchmarks", "batch")
	published := filepath.Join(dir, "results.json")
	if o.render {
		return renderAll(dir, published)
	}
	if o.summary {
		path := published
		if o.out != "" {
			path = o.out
		}
		return summarise(path)
	}
	if o.quick {
		if o.only != "" || o.update || o.fixedN > 0 {
			return errors.New("-quick chooses its own cells and sizes: no -only, -update or -n")
		}
		o.only, o.fixedN, o.runs = quickCells, quickN, 1
	}
	if o.maxN > maxRecords || o.maxN < ladder[0] || o.runs < 1 || o.fixedN > maxRecords {
		return fmt.Errorf("-max-n and -n are at most %d and -runs at least 1", maxRecords)
	}
	if o.runs > 3 && !o.lim.Dedicated {
		return errors.New("more than 3 runs per cell only with -dedicated: on a shared machine the benchmark keeps its footprint small")
	}
	partial := o.only != "" || o.fixedN > 0 || o.maxN != maxRecords || o.runs < 3
	if o.update && (o.only == "" || o.fixedN > 0 || o.maxN != maxRecords || o.runs < 3 || o.out != "") {
		return errors.New("-update needs -only and no -n, -max-n, -out or fewer than 3 runs")
	}
	// From here on this process and everything it starts are confined.
	if err := o.lim.confine(); err != nil {
		return err
	}
	work, err := o.lim.workDir()
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	out := o.out
	quickDir := filepath.Join(filepath.Dir(work), "quick")
	if out == "" {
		out = published
		switch {
		case o.quick:
			if err := os.MkdirAll(quickDir, 0o755); err != nil {
				return err
			}
			out = filepath.Join(quickDir, "results.json")
		case partial && !o.update:
			out = filepath.Join(filepath.Dir(work), "partial-results.json")
		}
	}
	openflange := o.openflange
	if openflange == "" {
		openflange = filepath.Join(work, "bin", "openflange")
		build := exec.Command("go", "build", "-o", openflange, "./cmd/openflange")
		build.Dir = root
		if msg, err := build.CombinedOutput(); err != nil {
			return fmt.Errorf("go build ./cmd/openflange: %v\n%s", err, msg)
		}
	}
	var filter *regexp.Regexp
	if o.only != "" {
		if filter, err = regexp.Compile(o.only); err != nil {
			return err
		}
	}
	b := &bench{openflange: openflange, pipes: filepath.Join(dir, "pipes"), work: work, runs: o.runs, minSeconds: o.minSeconds, maxN: o.maxN, fixedN: o.fixedN, lim: o.lim}
	if err := b.clean(); err != nil {
		return err
	}
	g := newGenerator()
	example := g.next()
	_, size, err := writeDataset(filepath.Join(work, "probe.ndjson"), 10_000)
	if err != nil {
		return err
	}
	environ := environment(root, openflange)
	environ.TmpDir, environ.TmpFS = work, filesystem(work)
	environ.Confinement = o.lim.describe()
	res := &Results{Schema: resultsSchema, Environment: environ,
		Dataset: Dataset{Generator: "benchmarks/batch/data.go (math/rand/v2 PCG); a cell with n records reads the first n",
			Seed: []int{datasetSeed1, datasetSeed2}, RecordExample: example.input(), OutputExample: example.tidy(),
			Transformation: "name: trimmed and upper-cased; nameLength: its length; total: qty × unitCents; tier: A from 500,000, B from 50,000, otherwise C",
			MaxRecords:     maxRecords, BytesPerRecord: int(size / 10_000)},
		Method: Method{RunsPerCell: o.runs, MinSecondsTarget: o.minSeconds,
			Timing:       "wall-clock time of one `openflange run <pipe> --input records=<file> --output records=<file>` process from start to exit: runner start, interpreter start, reading, the pipe, writing; recordsPerSec = n / wallSeconds. Cells are grouped by scenario and runtime; within a group every cell is calibrated first, then the timed runs go round-robin (run 1 of every cell, then run 2, …) so that background load falls on all batch sizes alike. runs[].loadAverage is the 1-minute load average just before each run",
			Verification: "the SHA-256 of every run's output file equals that of the reference implementation's output for the same n (benchmarks/batch/data.go), byte for byte",
			RSS:          rssMethod()}}
	started := time.Now()
	// save writes what has been measured so far, so that an interrupted or
	// stopped run keeps its cells; with -update it merges them into the
	// published results.
	save := func() error {
		doc, path := res, out
		if o.update {
			raw, err := os.ReadFile(published)
			if err != nil {
				return err
			}
			var old Results
			if err := json.Unmarshal(raw, &old); err != nil {
				return err
			}
			for _, c := range res.Cells {
				found := false
				for i := range old.Cells {
					if old.Cells[i].key() == c.key() {
						old.Cells[i], found = c, true
					}
				}
				if !found {
					return fmt.Errorf("%s is not in %s", c.key(), published)
				}
			}
			doc, path = &old, published // environment and date stay those of the full run
		} else {
			res.Environment.LoadAverageEnd = loadAverage()
			res.Environment.DurationSeconds = round(time.Since(started).Seconds(), 0)
		}
		raw, err := json.MarshalIndent(doc, "", "  ")
		if err != nil {
			return err
		}
		return os.WriteFile(path, append(raw, '\n'), 0o644)
	}
	var busy error
	// Cells are measured in groups — one scenario and runtime: every batch
	// size and its no-batch baseline. Each cell of a group is calibrated
	// and verified first; then the timed runs go round-robin through the
	// group (run 1 of every cell, run 2 of every cell, …), so that load
	// from other work falls on all batch sizes alike.
	var groups [][]Cell
	for _, c := range cells() {
		if filter != nil && !filter.MatchString(c.key()) {
			continue
		}
		if k := len(groups); k > 0 && groups[k-1][0].Scenario == c.Scenario && groups[k-1][0].Runtime == c.Runtime {
			groups[k-1] = append(groups[k-1], c)
		} else {
			groups = append(groups, []Cell{c})
		}
	}
	for gi, group := range groups {
		fmt.Fprintf(os.Stderr, "[%d/%d] %s/%s: %d cells (elapsed %s)\n", gi+1, len(groups), group[0].Scenario, group[0].Runtime, len(group), time.Since(started).Round(time.Second))
		skip := func(c *Cell, why string) {
			c.Skipped, c.Runs, c.N, c.Noisy = why, []Run{}, 0, false
			fmt.Fprintf(os.Stderr, "%-36s NOT MEASURED: %s\n", c.key(), why)
		}
		live := make([]bool, len(group))
		started := make([]time.Time, len(group))
		for i := range group {
			c := &group[i]
			if tool := needs[c.Runtime]; tool != "" {
				if _, err := exec.LookPath(tool); err != nil {
					skip(c, tool+" is not on PATH")
					continue
				}
			}
			// a cell starts on a quiet machine unless -ignore-load; when
			// the machine does not become quiet, this and every later cell
			// is recorded as not measured
			if busy == nil {
				busy = o.lim.waitForQuiet()
			}
			if busy != nil {
				skip(c, fmt.Sprintf("the machine was busy (1-minute load average %.1f, limit %.0f, waited %s)", loadAverage(), o.lim.MaxLoad, o.lim.LoadWait))
				continue
			}
			responsive()
			started[i] = time.Now()
			err := b.calibrate(c)
			var lim *errLimit
			if errors.As(err, &lim) {
				fmt.Fprintf(os.Stderr, "%-36s %s; trying once more\n", c.key(), lim.msg)
				time.Sleep(5 * time.Second)
				c.N = 0
				err = b.calibrate(c)
			}
			switch {
			case errors.As(err, &lim):
				skip(c, lim.msg)
			case err != nil:
				return err
			default:
				live[i] = true
			}
		}
		for r := 0; r < b.runs; r++ {
			for i := range group {
				if !live[i] {
					continue
				}
				c := &group[i]
				responsive()
				if err := b.timed(c); err != nil {
					var lim *errLimit
					if !errors.As(err, &lim) {
						return err
					}
					skip(c, lim.msg)
					live[i] = false
				}
			}
		}
		for i := range group {
			c := &group[i]
			if live[i] {
				c.finish()
				c.CellSeconds = round(time.Since(started[i]).Seconds(), 1)
				fmt.Fprintf(os.Stderr, "%-36s n=%-8d %12.0f records/s  (min %.0f, max %.0f; %.2f s per run, load %.1f → %.1f%s)\n", c.key(), c.N, c.MedianRecordsPerSec, c.Min, c.Max,
					c.MedianWallSeconds, c.LoadAverageBefore, c.LoadAverageAfter, map[bool]string{true: ", NOISY", false: ""}[c.Noisy])
			}
			if o.update {
				if c.Skipped != "" && busy != nil {
					continue // keep what results.json has for this cell
				}
				c.MeasuredAgain = time.Now().UTC().Format(time.RFC3339)
			}
			res.Cells = append(res.Cells, *c)
		}
		if err := b.clean(); err != nil {
			return err
		}
		if err := save(); err != nil {
			return err
		}
	}
	if err := save(); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "wrote", out)
	if o.quick && busy == nil {
		// the whole pipeline once: results → charts and tables, in a copy
		readme, err := os.ReadFile(filepath.Join(dir, "README.md"))
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(quickDir, "README.md"), readme, 0o644); err != nil {
			return err
		}
		if err := renderAll(quickDir, out); err != nil {
			return err
		}
		measured, skipped := 0, 0
		for _, c := range res.Cells {
			if c.Skipped != "" {
				skipped++
			} else {
				measured++
			}
		}
		fmt.Fprintf(os.Stderr, "quick: %d cells measured and verified, %d not measured; charts and tables in %s\n", measured, skipped, quickDir)
		if skipped > 0 {
			return fmt.Errorf("quick: %d cells were not measured (see above); fix the setup before the full run", skipped)
		}
		return nil
	}
	if out == published || o.update {
		if err := renderAll(dir, published); err != nil {
			return err
		}
	}
	return busy
}

func rssMethod() string {
	if runtime.GOOS != "linux" {
		return "not measured on " + runtime.GOOS + " (it needs /proc): the RSS fields are 0, and -max-rss-mib is not enforced"
	}
	return "peak resident set size (VmHWM in /proc/<pid>/status, sampled every 5 ms) of the runner process and of the largest process it started"
}

// summarise checks a results file the way a reviewer would before
// publishing it, prints one line per finding and fails if there is any.
func summarise(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var res Results
	if err := json.Unmarshal(raw, &res); err != nil {
		return fmt.Errorf("%s: %v", path, err)
	}
	e := res.Environment
	fmt.Printf("%s: %d cells; %s, commit %.12s%s; %s; %d CPUs; dedicated %v; load %.1f → %.1f; %.0f s\n", path, len(res.Cells), e.Date, e.Commit,
		map[bool]string{true: " (dirty)", false: ""}[e.CommitDirty], e.CPUModel, e.Cores, e.Confinement.Dedicated, e.LoadAverageStart, e.LoadAverageEnd, e.DurationSeconds)
	problems := 0
	report := func(format string, args ...any) {
		problems++
		fmt.Printf("  "+format+"\n", args...)
	}
	if e.CommitDirty {
		report("measured with uncommitted changes in the repository")
	}
	if res.Method.RunsPerCell < 3 {
		report("%d runs per cell (3 or more for published results)", res.Method.RunsPerCell)
	}
	for _, c := range res.Cells {
		switch {
		case c.Skipped != "":
			report("%s: not measured: %s", c.key(), c.Skipped)
			continue
		case !c.Verified || c.OutputSHA256 == "":
			report("%s: output not verified", c.key())
		}
		if c.Noisy {
			report("%s: noisy (load %.1f → %.1f)", c.key(), c.LoadAverageBefore, c.LoadAverageAfter)
		}
		if c.BatchShortfall {
			report("%s: batches averaged %.0f items, under 90 %% of maxItems", c.key(), *c.AvgBatchItems)
		}
		if c.MedianRecordsPerSec > 0 && (c.Max-c.Min)/c.MedianRecordsPerSec > 0.2 {
			report("%s: runs spread %.0f%% around the median (min %.0f, max %.0f records/s)", c.key(), 100*(c.Max-c.Min)/c.MedianRecordsPerSec, c.Min, c.Max)
		}
	}
	if problems > 0 {
		return fmt.Errorf("%d finding(s): measure the affected cells again with -only '<regexp>' -update on an idle machine, or report them", problems)
	}
	fmt.Println("  ok: every cell measured and verified; none noisy, short or widely spread")
	return nil
}
