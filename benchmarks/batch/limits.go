// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// limits is what keeps the benchmark from taking over a machine it shares
// with other people. They are on by default; -dedicated lifts them.
//
//   - CPU: the benchmark re-executes itself under `nice -n 19`, `ionice -c 3`
//     and `taskset -c <two CPUs>`; everything it starts (the Go build, the
//     runner, R, Python, Node.js, DuckDB) inherits that, and GOMAXPROCS=2.
//   - Disk: working files, batch files and Go's build files go to
//     ~/.cache/openflange-bench (never /tmp, which is often RAM), and the
//     directory is emptied after every cell.
//   - Memory and time: a run whose processes together use more than
//     -max-rss-mib, or that takes longer than -max-run-seconds, is killed and
//     its cell is recorded as not measured.
//   - Load: before every cell the benchmark waits until the machine's
//     1-minute load average is below -max-load (for at most -load-wait, then
//     it gives up); a cell that saw a higher load is marked "noisy".
type limits struct {
	Dedicated     bool
	CPUs          string
	MaxLoad       float64
	LoadWait      time.Duration
	IgnoreLoad    bool
	MaxRSSMiB     int
	MaxRunSeconds int
	Tmp           string

	ionice bool
}

// Confinement is the record of the limits in results.json.
type Confinement struct {
	Dedicated     bool    `json:"dedicated"`
	CPUs          string  `json:"cpus,omitempty"` // the CPUs the benchmark and its children were pinned to
	CPUCount      int     `json:"cpuCount"`       // how many CPUs they could use
	Nice          int     `json:"nice"`
	IOClass       string  `json:"ioClass,omitempty"`
	GOMAXPROCS    string  `json:"gomaxprocs,omitempty"`
	MaxRSSMiB     int     `json:"maxRssMiB,omitempty"`
	MaxRunSeconds int     `json:"maxRunSeconds,omitempty"`
	MaxLoad       float64 `json:"maxLoad,omitempty"`
	LoadIgnored   bool    `json:"loadIgnored,omitempty"`
}

const confinedEnv = "OPENFLANGE_BENCH_CONFINED"

func (l *limits) flags() {
	flag.BoolVar(&l.Dedicated, "dedicated", false, "this machine is mine alone: no CPU pinning, no priorities, no waiting for a quiet machine, any number of runs")
	flag.StringVar(&l.CPUs, "cpus", "", "the CPUs to pin the benchmark and everything it starts to (default: the last two this process may use)")
	flag.Float64Var(&l.MaxLoad, "max-load", 4, "wait before every cell until the 1-minute load average is below this; cells that saw more are marked noisy")
	flag.DurationVar(&l.LoadWait, "load-wait", 10*time.Minute, "how long to wait for the load to fall below -max-load before giving up")
	flag.BoolVar(&l.IgnoreLoad, "ignore-load", false, "do not wait for a quiet machine: measure anyway and mark the cells noisy")
	flag.IntVar(&l.MaxRSSMiB, "max-rss-mib", 2048, "stop a run whose processes together use more resident memory than this")
	flag.IntVar(&l.MaxRunSeconds, "max-run-seconds", 20, "stop a run that takes longer than this")
	flag.StringVar(&l.Tmp, "tmp", "", "directory for working files (default: openflange-bench in the user's cache directory; never a RAM-backed file system unless -dedicated)")
}

func (l *limits) base() (string, error) {
	base := l.Tmp
	if base == "" {
		cache, err := os.UserCacheDir()
		if err != nil {
			return "", err
		}
		base = filepath.Join(cache, "openflange-bench")
	}
	base, err := filepath.Abs(base)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(base, 0o700); err != nil {
		return "", err
	}
	if fs := filesystem(base); fs == "tmpfs" && !l.Dedicated {
		return "", fmt.Errorf("%s is a RAM-backed file system (tmpfs): the benchmark writes up to a few hundred MiB; choose a directory on disk with -tmp", base)
	}
	return base, nil
}

// workDir creates the directory of this benchmark run.
func (l *limits) workDir() (string, error) {
	base, err := l.base()
	if err != nil {
		return "", err
	}
	return os.MkdirTemp(base, "run-")
}

// confine puts this process under the CPU limits by starting it again under
// nice, ionice and taskset. It returns in the confined process.
func (l *limits) confine() error {
	if l.Dedicated {
		return nil
	}
	if os.Getenv(confinedEnv) != "" {
		l.CPUs = os.Getenv(confinedEnv)
		_, err := exec.LookPath("ionice")
		l.ionice = err == nil
		return nil
	}
	if !canPin {
		return fmt.Errorf("confining the benchmark to two CPUs needs Linux (taskset and CPU affinity); on %s run it with -dedicated on a machine that is otherwise idle", runtime.GOOS)
	}
	if l.CPUs == "" {
		cpus, err := allowedCPUs()
		if err != nil {
			return err
		}
		var allowed []string
		for _, i := range cpus {
			allowed = append(allowed, strconv.Itoa(i))
		}
		if len(allowed) > 2 {
			allowed = allowed[len(allowed)-2:]
		}
		l.CPUs = strings.Join(allowed, ",")
	}
	base, err := l.base()
	if err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	var argv []string
	for _, tool := range [][]string{{"nice", "-n", "19"}, {"ionice", "-c", "3"}, {"taskset", "-c", l.CPUs}} {
		if _, err := exec.LookPath(tool[0]); err != nil {
			if tool[0] == "ionice" {
				continue // not everywhere; the CPU limits are the ones that matter
			}
			return fmt.Errorf("%s is not on PATH: the benchmark confines itself with it; install it, or pass -dedicated on a machine that is yours alone", tool[0])
		}
		argv = append(argv, tool...)
	}
	argv = append(append(argv, self), os.Args[1:]...)
	first, err := exec.LookPath(argv[0])
	if err != nil {
		return err
	}
	procs := "2"
	if !strings.Contains(l.CPUs, ",") && !strings.Contains(l.CPUs, "-") {
		procs = "1"
	}
	env := append(os.Environ(), confinedEnv+"="+l.CPUs, "GOMAXPROCS="+procs, "GOFLAGS=-p=2", "GOTMPDIR="+base, "TMPDIR="+base)
	return syscall.Exec(first, argv, env)
}

func (l *limits) describe() Confinement {
	c := Confinement{Dedicated: l.Dedicated, MaxRSSMiB: l.MaxRSSMiB, MaxRunSeconds: l.MaxRunSeconds, GOMAXPROCS: os.Getenv("GOMAXPROCS")}
	if cpus, err := allowedCPUs(); err == nil {
		c.CPUCount = len(cpus)
	}
	c.Nice = niceness()
	if !l.Dedicated {
		c.CPUs, c.MaxLoad, c.LoadIgnored = l.CPUs, l.MaxLoad, l.IgnoreLoad
		if l.ionice {
			c.IOClass = "idle"
		}
	}
	return c
}

// waitForQuiet returns when the machine's load allows a measurement.
func (l *limits) waitForQuiet() error {
	if l.Dedicated || l.IgnoreLoad || l.MaxLoad <= 0 {
		return nil
	}
	deadline := time.Now().Add(l.LoadWait)
	told := false
	for {
		load := loadAverage()
		if load < l.MaxLoad {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the machine is busy: its 1-minute load average is %.1f and did not fall below %.1f within %s. "+
				"Numbers measured now would be noise. Try again later, or pass -ignore-load to measure anyway (cells are then marked noisy), or -dedicated on a machine of your own", load, l.MaxLoad, l.LoadWait)
		}
		if !told {
			fmt.Fprintf(os.Stderr, "waiting for a quiet machine: load average %.1f, need below %.1f (for at most %s)\n", load, l.MaxLoad, l.LoadWait)
			told = true
		}
		time.Sleep(5 * time.Second)
	}
}

// ---- watching a run ---------------------------------------------------------------

// watcher polls /proc for the peak resident set size (VmHWM) of the runner
// and of its descendants, and stops the run — the whole process group — when
// it exceeds the memory or the time limit. VmHWM is itself a high-water mark,
// so only what a process gains in its last milliseconds, or a child that
// lives shorter than the polling interval, can be missed.
type watcher struct {
	stopc   chan struct{}
	done    chan struct{}
	run     float64 // MiB
	child   float64
	stopped string
}

func watch(pid int, lim limits) *watcher {
	w := &watcher{stopc: make(chan struct{}), done: make(chan struct{})}
	started := time.Now()
	go func() {
		defer close(w.done)
		t := time.NewTicker(20 * time.Millisecond)
		defer t.Stop()
		for {
			hwm, rss := procMem(pid)
			if hwm > w.run {
				w.run = hwm
			}
			for _, c := range descendants(pid, 0) {
				h, r := procMem(c)
				if h > w.child {
					w.child = h
				}
				rss += r
			}
			switch {
			case lim.MaxRSSMiB > 0 && rss > float64(lim.MaxRSSMiB):
				w.stopped = fmt.Sprintf("stopped: the run used more than %d MiB of memory (-max-rss-mib)", lim.MaxRSSMiB)
			case lim.MaxRunSeconds > 0 && time.Since(started) > time.Duration(lim.MaxRunSeconds)*time.Second:
				w.stopped = fmt.Sprintf("stopped: one run took longer than %d s (-max-run-seconds)", lim.MaxRunSeconds)
			}
			if w.stopped != "" {
				syscall.Kill(-pid, syscall.SIGKILL)
				return
			}
			select {
			case <-w.stopc:
				return
			case <-t.C:
			}
		}
	}()
	return w
}

func (w *watcher) stop() (runner, child float64, stopped string) {
	close(w.stopc)
	<-w.done
	return w.run, w.child, w.stopped
}

// procMem returns the peak and the current resident set size of a process, in MiB.
func procMem(pid int) (hwm, rss float64) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, 0
	}
	field := func(line, name string) (float64, bool) {
		rest, ok := strings.CutPrefix(line, name)
		if !ok {
			return 0, false
		}
		kb, _ := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), "kB")), 64)
		return kb / 1024, true
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if v, ok := field(line, "VmHWM:"); ok {
			hwm = v
		} else if v, ok := field(line, "VmRSS:"); ok {
			rss = v
		}
	}
	return hwm, rss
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
