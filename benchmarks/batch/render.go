// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// renderAll redraws charts/*.svg and the generated part of README.md from
// the results document.
func renderAll(dir, resultsPath string) error {
	raw, err := os.ReadFile(resultsPath)
	if err != nil {
		return err
	}
	var res Results
	if err := json.Unmarshal(raw, &res); err != nil {
		return fmt.Errorf("%s: %v", resultsPath, err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "charts"), 0o755); err != nil {
		return err
	}
	for _, th := range []theme{light, dark} {
		for name, svg := range map[string]string{
			"throughput": throughputChart(&res, th),
			"slow-call":  slowCallChart(&res, th),
		} {
			if err := os.WriteFile(filepath.Join(dir, "charts", name+"-"+th.name+".svg"), []byte(svg), 0o644); err != nil {
				return err
			}
		}
	}
	readme := filepath.Join(dir, "README.md")
	text, err := os.ReadFile(readme)
	if err != nil {
		return err
	}
	updated, err := replaceGenerated(string(text), tables(&res))
	if err != nil {
		return fmt.Errorf("%s: %v", readme, err)
	}
	return os.WriteFile(readme, []byte(updated), 0o644)
}

const (
	beginMark = "<!-- BEGIN GENERATED RESULTS (go run ./benchmarks/batch -render) -->"
	endMark   = "<!-- END GENERATED RESULTS -->"
)

func replaceGenerated(text, generated string) (string, error) {
	i, j := strings.Index(text, beginMark), strings.Index(text, endMark)
	if i < 0 || j < i {
		return "", fmt.Errorf("the markers %q … %q are missing", beginMark, endMark)
	}
	return text[:i+len(beginMark)] + "\n" + generated + text[j:], nil
}

// ---- tables ---------------------------------------------------------------------

var runtimeNames = map[string]string{"r": "R", "python": "Python", "node": "Node.js", "duckdb": "DuckDB", "starlark": "Starlark"}
var runtimeOrder = []string{"r", "python", "node", "duckdb", "starlark"}

func thousands(v float64) string {
	n := int64(math.Round(v))
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// sig rounds to three significant digits: benchmark numbers are not more
// exact than that.
func sig(v float64) float64 {
	if v <= 0 {
		return 0
	}
	p := math.Pow(10, math.Floor(math.Log10(v))-2)
	return math.Round(v/p) * p
}

func rate(v float64) string { return thousands(sig(v)) }

func find(res *Results, scenario, rt, mode string, maxItems int) *Cell {
	for i := range res.Cells {
		c := &res.Cells[i]
		if c.Scenario != scenario || c.Runtime != rt || c.Mode != mode || c.Skipped != "" {
			continue
		}
		if (maxItems == 0 && c.MaxItems == nil) || (c.MaxItems != nil && *c.MaxItems == maxItems) {
			return c
		}
	}
	return nil
}

var modeLabel = map[string]string{"lines": "`lines`", "file": "`file`", "list": "`process_batch`"}

// charts is the <picture> markup of the two charts, light and dark.
const charts = `<picture>
  <source media="(prefers-color-scheme: dark)" srcset="charts/throughput-dark.svg">
  <img src="charts/throughput-light.svg" alt="Line charts of median records per second against maxItems on logarithmic axes, one line per runtime: array lines on the left (R, Python, Node.js, Starlark), batch files on the right (R, Python, Node.js, DuckDB). The numbers are in the tables below.">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="charts/slow-call-dark.svg">
  <img src="charts/slow-call-light.svg" alt="Line chart of median records per second against maxItems for a Python pipe that sleeps 5 ms per call, with the ceiling of 200 calls per second times maxItems. The numbers are in the tables below.">
</picture>
`

func tables(res *Results) string {
	var b strings.Builder
	b.WriteString("\n" + charts)
	e := res.Environment
	fmt.Fprintf(&b, "\nMachine-readable: [`results.json`](results.json); the charts and these tables are generated from it.\n\nMeasured %s on commit `%.12s`%s — %s, %d logical CPUs, %.1f GiB RAM, %s (%s)%s; 1-minute load average %.1f at the start and %.1f at the end. ",
		e.Date[:10], e.Commit, map[bool]string{true: " (with uncommitted changes)", false: ""}[e.CommitDirty], e.CPUModel, e.Cores, e.RAMGiB, e.OS, e.Kernel,
		map[bool]string{true: ", virtualised", false: ""}[e.Virtualised != ""], e.LoadAverageStart, e.LoadAverageEnd)
	if c := e.Confinement; c.Dedicated {
		b.WriteString("The benchmark ran unconfined (`-dedicated`). ")
	} else {
		fmt.Fprintf(&b, "**The benchmark and everything it started were pinned to %d CPUs (`taskset -c %s`) at `nice %d`%s, with `GOMAXPROCS=%s`**, so that a shared machine stays usable: "+
			"absolute numbers are lower than the same machine would give unconfined, and runtimes that use several threads (DuckDB, the runner itself) are held back most. ",
			c.CPUCount, c.CPUs, c.Nice, map[bool]string{true: " and idle I/O priority", false: ""}[c.IOClass != ""], c.GOMAXPROCS)
		if noisy := countNoisy(res); noisy > 0 {
			lo, hi := loadRange(res)
			fmt.Fprintf(&b, "**%d of %d measured cells are marked † (noisy):** the machine's 1-minute load average was above %.0f around them, so other work competed for the CPUs. ",
				noisy, countMeasured(res), c.MaxLoad)
			if c.LoadIgnored {
				fmt.Fprintf(&b, "The load gate was bypassed (`-ignore-load`) and the load average was between %.1f and %.1f before the timed runs. "+
					"**Read the numbers as relative:** within one runtime, batch size against batch size — their timed runs alternated round-robin, so background load fell on all of them alike — and not as absolute throughput. ", lo, hi)
			}
		}
	}
	fmt.Fprintf(&b, "%s; %s; R %s with jsonlite %s; Python %s; Node.js %s; DuckDB %s. Batch files in `%s` (%s). %d runs per cell.\n\n",
		e.OpenFlange, e.Go, strings.TrimPrefix(e.R, "R version "), e.Jsonlite, e.Python, e.Node, e.DuckDB, e.TmpDir, e.TmpFS, res.Method.RunsPerCell)

	sizes := []int{0, 1, 10, 100, 1_000, 10_000, 100_000}
	head := "| Runtime | Delivery | no batch mode | 1 | 10 | 100 | 1,000 | 10,000 | 100,000 |\n|---|---|---:|---:|---:|---:|---:|---:|---:|\n"
	row := func(scenario, rt, mode string) string {
		var cellsOut []string
		any := false
		for _, s := range sizes {
			var c *Cell
			if s == 0 {
				c = find(res, scenario, rt, "none", 0)
			} else {
				c = find(res, scenario, rt, mode, s)
			}
			if c == nil {
				cellsOut = append(cellsOut, "—")
				continue
			}
			any = any || s != 0
			cellsOut = append(cellsOut, rate(c.MedianRecordsPerSec)+dagger(c))
		}
		if !any {
			return ""
		}
		return fmt.Sprintf("| %s | %s | %s |\n", runtimeNames[rt], modeLabel[mode], strings.Join(cellsOut, " | "))
	}
	b.WriteString("### Throughput: median records per second, by `maxItems`\n\n")
	b.WriteString(head)
	for _, rt := range runtimeOrder {
		for _, mode := range []string{"lines", "list", "file"} {
			b.WriteString(row("tidy", rt, mode))
		}
	}
	b.WriteString("\nThe “no batch mode” column is the same transformation as a plain pipe: one record per line for R, Python and Node.js, `process(item, params)` for Starlark. " +
		"For DuckDB it is **not** a streaming mode but one `duckdb` process over the whole input (`scope: dataset`) — the ceiling that per-batch invocation approaches.\n\n")
	b.WriteString("### The expensive call: 5 ms per call, median records per second\n\n")
	b.WriteString(head)
	b.WriteString(row("slow-call", "python", "lines"))
	b.WriteString("\nWithout batch mode the pipe makes one call per record. The ceiling of a call that takes 5 ms is 200 × `maxItems` records per second; " +
		"at large batches the cost of the records themselves takes over.\n\n")

	b.WriteString("### Every cell\n\n")
	b.WriteString("`n` is the number of records of the run (the first `n` of the dataset); min–max are the slowest and fastest of the runs; " +
		"“avg batch” is the mean batch size the run report recorded; RSS is the peak resident set size of the runner and of the largest process it started; " +
		"load is the machine's 1-minute load average before and after the cell (†: above the limit); ‡: the batches were on average smaller than 90 % of `maxItems`, so the cell does not measure its label.\n\n")
	b.WriteString("| Scenario | Runtime | Mode | maxItems | n | median records/s | min – max | median wall s | avg batch | runner RSS MiB | child RSS MiB | load |\n")
	b.WriteString("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for i := range res.Cells {
		c := &res.Cells[i]
		mi, avg, child := "—", "—", "—"
		if c.MaxItems != nil {
			mi = thousands(float64(*c.MaxItems))
		}
		if c.Skipped != "" {
			fmt.Fprintf(&b, "| %s | %s | %s | %s | — | not measured: %s | | | | | | |\n", c.Scenario, runtimeNames[c.Runtime], c.Mode, mi, c.Skipped)
			continue
		}
		if c.AvgBatchItems != nil {
			avg = thousands(*c.AvgBatchItems)
			if *c.AvgBatchItems < 100 {
				avg = strings.TrimSuffix(strings.TrimRight(fmt.Sprintf("%.1f", *c.AvgBatchItems), "0"), ".")
			}
		}
		if c.ChildPeakRssMiB != nil {
			child = fmt.Sprintf("%.0f", *c.ChildPeakRssMiB)
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s – %s | %.2f | %s | %.0f | %s | %.1f → %.1f%s |\n", c.Scenario, runtimeNames[c.Runtime], c.Mode, mi, thousands(float64(c.N)),
			rate(c.MedianRecordsPerSec), rate(c.Min), rate(c.Max), c.MedianWallSeconds, avg, c.RunnerPeakRssMiB, child, c.LoadAverageBefore, c.LoadAverageAfter, dagger(c))
	}
	b.WriteString("\n")
	return b.String()
}

func dagger(c *Cell) string {
	m := ""
	if c.Noisy {
		m += " †"
	}
	if c.BatchShortfall {
		m += " ‡"
	}
	return m
}

func countMeasured(res *Results) (n int) {
	for i := range res.Cells {
		if res.Cells[i].Skipped == "" {
			n++
		}
	}
	return n
}

// loadRange is the lowest and highest load average before a timed run.
func loadRange(res *Results) (lo, hi float64) {
	lo = math.Inf(1)
	for _, c := range res.Cells {
		for _, r := range c.Runs {
			lo, hi = math.Min(lo, r.LoadAverage), math.Max(hi, r.LoadAverage)
		}
	}
	if math.IsInf(lo, 1) {
		lo = 0
	}
	return lo, hi
}

func countNoisy(res *Results) (n int) {
	for i := range res.Cells {
		if res.Cells[i].Noisy {
			n++
		}
	}
	return n
}

// footnote is the line under a chart that says where the numbers come from.
func footnote(res *Results) string {
	e := res.Environment
	s := fmt.Sprintf("One shared virtual machine, %s; %d runs per cell", e.Date[:10], res.Method.RunsPerCell)
	if !e.Confinement.Dedicated {
		s += fmt.Sprintf("; benchmark pinned to %d of %d CPUs at lowest priority", e.Confinement.CPUCount, e.Cores)
	}
	if n := countNoisy(res); n > 0 {
		lo, hi := loadRange(res)
		s += fmt.Sprintf("; %d of %d cells measured on a busy machine (load %.0f–%.0f): compare sizes within a runtime, not absolute values", n, countMeasured(res), lo, hi)
	}
	return s + ". Not a claim about other hardware."
}

// ---- charts ---------------------------------------------------------------------
//
// Static SVG, drawn twice: for a light and for a dark page (README.md picks
// one with a <picture> element). The background is transparent. Colour
// identifies the runtime and is the same in every chart; text is always in
// the text colours, never in a series colour; every series is labelled at
// its line as well as in the legend.

type theme struct {
	name, surface, text, text2, grid, axis string
	series                                 map[string]string
	reference                              string
}

// The categorical colours are the first five slots of a palette validated
// for colour-vision-deficiency separation on both surfaces, in fixed order.
var (
	light = theme{name: "light", surface: "#ffffff", text: "#191919", text2: "#666666", grid: "#e7e7e7", axis: "#c2c2c2", reference: "#9a9a9a",
		series: map[string]string{"r": "#257de0", "python": "#f47230", "node": "#00b894", "duckdb": "#f2a600", "starlark": "#ee7fac"}}
	dark = theme{name: "dark", surface: "#0d1117", text: "#efefef", text2: "#9c9c9c", grid: "#262b33", axis: "#474d57", reference: "#7d8590",
		series: map[string]string{"r": "#338ced", "python": "#e76624", "node": "#00a888", "duckdb": "#d28e05", "starlark": "#e24d8b"}}
)

const fontFamily = "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'Noto Sans', Helvetica, Arial, sans-serif"

type svg struct {
	strings.Builder
	th theme
}

func (s *svg) open(w, h int, title, desc string) {
	fmt.Fprintf(s, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" width="%d" height="%d" role="img" aria-labelledby="t d" font-family="%s" font-size="12">`+"\n", w, h, w, h, fontFamily)
	fmt.Fprintf(s, "<title id=\"t\">%s</title>\n<desc id=\"d\">%s</desc>\n", esc(title), esc(desc))
}

func esc(s string) string {
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;").Replace(s)
}

func (s *svg) text(x, y float64, anchor, fill string, size int, weight, body string) {
	w := ""
	if weight != "" {
		w = ` font-weight="` + weight + `"`
	}
	fmt.Fprintf(s, `<text x="%.1f" y="%.1f" text-anchor="%s" fill="%s" font-size="%d"%s>%s</text>`+"\n", x, y, anchor, fill, size, w, esc(body))
}

func (s *svg) line(x1, y1, x2, y2 float64, stroke string, width float64) {
	fmt.Fprintf(s, `<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="%s" stroke-width="%g" stroke-linecap="round"/>`+"\n", x1, y1, x2, y2, stroke, width)
}

// compact formats an axis value: 100, 1K, 10K, 1M.
func compact(v float64) string {
	switch {
	case v >= 1e6:
		return strings.TrimSuffix(fmt.Sprintf("%.1f", v/1e6), ".0") + "M"
	case v >= 1e3:
		return strings.TrimSuffix(fmt.Sprintf("%.1f", v/1e3), ".0") + "K"
	}
	return strings.TrimSuffix(fmt.Sprintf("%.1f", v), ".0")
}

type point struct {
	size          int // 0 = no batch mode
	med, min, max float64
}

type series struct {
	rt, label string
	pts       []point // batch sizes ascending
	none      *point
}

// panel draws one log–log plot: batch size (with a separate first column for
// "no batch mode") against records per second.
type panel struct {
	x, y, w, h  float64 // plot area
	title       string
	sizes       []int   // x ticks (powers of ten)
	ymin, ymax  float64 // powers of ten
	gutter      float64 // width of the "no batch mode" column
	series      []series
	refLabel    string
	ref         func(size float64) float64 // optional reference curve
	valueLabels bool                       // label first and last value of the (single) series
	yTitle      bool
	noneCaption string
	hideYLabels bool
	labelRoom   float64 // space right of the last tick for the labels at the line ends
}

func (p *panel) px(size int) float64 {
	lo, hi := math.Log10(float64(p.sizes[0])), math.Log10(float64(p.sizes[len(p.sizes)-1]))
	x0 := p.x + p.gutter + 18
	return x0 + (math.Log10(float64(size))-lo)/(hi-lo)*(p.x+p.w-p.labelRoom-x0)
}

func (p *panel) py(v float64) float64 {
	lo, hi := math.Log10(p.ymin), math.Log10(p.ymax)
	return p.y + p.h - (math.Log10(v)-lo)/(hi-lo)*p.h
}

func (p *panel) draw(s *svg) {
	th := s.th
	s.text(p.x, p.y-14, "start", th.text, 13, "600", p.title)
	// gridlines and y ticks at the decades
	for v := p.ymin; v <= p.ymax*1.0001; v *= 10 {
		y := p.py(v)
		s.line(p.x, y, p.x+p.w, y, th.grid, 1)
		if !p.hideYLabels {
			s.text(p.x-8, y+4, "end", th.text2, 11, "", compact(v))
		}
	}
	s.line(p.x, p.y+p.h, p.x+p.w, p.y+p.h, th.axis, 1)
	// the "no batch mode" column is set apart from the scale
	gx := p.x + p.gutter/2
	s.line(p.x+p.gutter, p.y, p.x+p.gutter, p.y+p.h, th.grid, 1)
	s.text(gx, p.y+p.h+17, "middle", th.text2, 11, "", "no batch")
	s.text(gx, p.y+p.h+30, "middle", th.text2, 11, "", "mode")
	for _, size := range p.sizes {
		x := p.px(size)
		s.line(x, p.y+p.h, x, p.y+p.h+4, th.axis, 1)
		s.text(x, p.y+p.h+17, "middle", th.text2, 11, "", thousands(float64(size)))
	}
	s.text((p.px(p.sizes[0])+p.px(p.sizes[len(p.sizes)-1]))/2, p.y+p.h+36, "middle", th.text2, 11, "", "maxItems (records per batch, log scale)")
	if p.ref != nil {
		var d strings.Builder
		first := true
		for e := math.Log10(float64(p.sizes[0])); e <= math.Log10(float64(p.sizes[len(p.sizes)-1]))+1e-9; e += 0.05 {
			v := p.ref(math.Pow(10, e))
			if v > p.ymax {
				break
			}
			lo, hi := math.Log10(float64(p.sizes[0])), math.Log10(float64(p.sizes[len(p.sizes)-1]))
			x0 := p.x + p.gutter + 18
			x := x0 + (e-lo)/(hi-lo)*(p.x+p.w-p.labelRoom-x0)
			fmt.Fprintf(&d, "%s%.1f %.1f ", map[bool]string{true: "M", false: "L"}[first], x, p.py(v))
			first = false
		}
		fmt.Fprintf(s, `<path d="%s" fill="none" stroke="%s" stroke-width="1.5" stroke-linecap="round"/>`+"\n", strings.TrimSpace(d.String()), th.reference)
	}
	type endLabel struct {
		y, anchorY float64
		text, col  string
		x          float64
	}
	var labels []endLabel
	for _, sr := range p.series {
		col := th.series[sr.rt]
		// min–max whiskers behind the marks
		for _, pt := range sr.pts {
			if pt.max > pt.min {
				s.line(p.px(pt.size), p.py(pt.min), p.px(pt.size), p.py(pt.max), col, 1)
			}
		}
		var d strings.Builder
		for i, pt := range sr.pts {
			fmt.Fprintf(&d, "%s%.1f %.1f ", map[bool]string{true: "M", false: "L"}[i == 0], p.px(pt.size), p.py(pt.med))
		}
		fmt.Fprintf(s, `<path d="%s" fill="none" stroke="%s" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>`+"\n", strings.TrimSpace(d.String()), col)
		for _, pt := range sr.pts {
			fmt.Fprintf(s, `<circle cx="%.1f" cy="%.1f" r="4" fill="%s" stroke="%s" stroke-width="2"><title>%s, maxItems %s: %s records/s (min %s, max %s)</title></circle>`+"\n",
				p.px(pt.size), p.py(pt.med), col, th.surface, esc(sr.label), thousands(float64(pt.size)), rate(pt.med), rate(pt.min), rate(pt.max))
		}
		if sr.none != nil { // an open ring: the same pipe without batch mode
			if sr.none.max > sr.none.min {
				s.line(gx, p.py(sr.none.min), gx, p.py(sr.none.max), col, 1)
			}
			fmt.Fprintf(s, `<circle cx="%.1f" cy="%.1f" r="4.5" fill="%s" stroke="%s" stroke-width="2"><title>%s, no batch mode: %s records/s</title></circle>`+"\n",
				gx, p.py(sr.none.med), th.surface, col, esc(sr.label), rate(sr.none.med))
		}
		if n := len(sr.pts); n > 0 {
			last := sr.pts[n-1]
			labels = append(labels, endLabel{y: p.py(last.med), anchorY: p.py(last.med), text: sr.label, col: col, x: p.px(last.size)})
		}
	}
	// direct labels at the line ends, kept apart; a leader joins a moved label to its line
	sort.Slice(labels, func(i, j int) bool { return labels[i].y < labels[j].y })
	for i := 1; i < len(labels); i++ {
		if labels[i].y-labels[i-1].y < 14 {
			labels[i].y = labels[i-1].y + 14
		}
	}
	if n := len(labels); n > 0 && labels[n-1].y > p.y+p.h-2 {
		shift := labels[n-1].y - (p.y + p.h - 2)
		for i := range labels {
			labels[i].y -= shift
		}
	}
	for _, l := range labels {
		if p.valueLabels {
			break // a single series: the title and the legend name it
		}
		lx := l.x + 12
		if math.Abs(l.y-l.anchorY) > 3 {
			s.line(l.x+6, l.anchorY, lx-2, l.y-1, s.th.axis, 1)
		}
		s.text(lx, l.y+4, "start", th.text, 12, "", l.text)
	}
	if p.valueLabels && len(p.series) == 1 {
		sr := p.series[0]
		if sr.none != nil {
			s.text(gx, p.py(sr.none.med)-11, "middle", th.text, 11, "", rate(sr.none.med))
		}
		for i, pt := range sr.pts {
			if i == 0 || i == len(sr.pts)-1 {
				s.text(p.px(pt.size), p.py(pt.med)-11, "middle", th.text, 11, "", rate(pt.med))
			}
		}
	}
}

func collect(res *Results, scenario, rt, mode string) series {
	sr := series{rt: rt, label: runtimeNames[rt]}
	for i := range res.Cells {
		c := &res.Cells[i]
		if c.Scenario != scenario || c.Runtime != rt || c.Skipped != "" || len(c.Runs) == 0 {
			continue
		}
		pt := point{med: c.MedianRecordsPerSec, min: c.Min, max: c.Max}
		switch {
		case c.Mode == "none":
			sr.none = &pt
		case c.Mode == mode && c.MaxItems != nil:
			pt.size = *c.MaxItems
			sr.pts = append(sr.pts, pt)
		}
	}
	sort.Slice(sr.pts, func(i, j int) bool { return sr.pts[i].size < sr.pts[j].size })
	return sr
}

// decades returns the powers of ten that enclose every value of the series.
func decades(all []series, extra ...float64) (lo, hi float64) {
	lo, hi = math.Inf(1), 0
	see := func(v float64) {
		if v > 0 {
			lo, hi = math.Min(lo, v), math.Max(hi, v)
		}
	}
	for _, sr := range all {
		for _, pt := range sr.pts {
			see(pt.min)
			see(pt.max)
		}
		if sr.none != nil {
			see(sr.none.min)
			see(sr.none.max)
		}
	}
	for _, v := range extra {
		see(v)
	}
	if hi == 0 {
		return 1, 10
	}
	return math.Pow(10, math.Floor(math.Log10(lo))), math.Pow(10, math.Ceil(math.Log10(hi)))
}

func (s *svg) legend(x, y float64, rts []string, extras bool) {
	th := s.th
	for _, rt := range rts {
		col := th.series[rt]
		s.line(x, y, x+18, y, col, 2)
		fmt.Fprintf(s, `<circle cx="%.1f" cy="%.1f" r="4" fill="%s" stroke="%s" stroke-width="2"/>`+"\n", x+9, y, col, th.surface)
		s.text(x+24, y+4, "start", th.text2, 12, "", runtimeNames[rt])
		x += 30 + 7.0*float64(len(runtimeNames[rt])) + 14
	}
	if extras {
		x += 8
		fmt.Fprintf(s, `<circle cx="%.1f" cy="%.1f" r="4.5" fill="%s" stroke="%s" stroke-width="2"/>`+"\n", x+5, y, th.surface, th.text2)
		s.text(x+15, y+4, "start", th.text2, 12, "", "the same pipe without batch mode")
		x += 15 + 7.0*32 + 4
		s.line(x+4, y-6, x+4, y+6, th.text2, 1)
		s.text(x+12, y+4, "start", th.text2, 12, "", "slowest to fastest run")
	}
}

func throughputChart(res *Results, th theme) string {
	s := &svg{th: th}
	const w, h = 920, 470
	s.open(w, h, "Throughput by batch size and runtime",
		"Median records per second of the same row-wise transformation in R, Python, Node.js, DuckDB and Starlark, without batch mode and with batches of 1 to 100,000 records, delivered as array lines (left) and as batch files (right). Both axes are logarithmic. The numbers are in the table of the README.")
	s.text(16, 24, "start", th.text, 15, "600", "Throughput by batch size: the same transformation in five runtimes")
	s.text(16, 43, "start", th.text2, 12, "", "Median records per second, end to end (higher is better). Both axes are logarithmic.")
	var left, right []series
	for _, rt := range []string{"r", "python", "node"} {
		left = append(left, collect(res, "tidy", rt, "lines"))
		right = append(right, collect(res, "tidy", rt, "file"))
	}
	left = append(left, collect(res, "tidy", "starlark", "list"))
	right = append(right, collect(res, "tidy", "duckdb", "file"))
	lo, hi := decades(append(append([]series{}, left...), right...))
	s.legend(16, 66, runtimeOrder, true)
	sizes := []int{1, 10, 100, 1_000, 10_000, 100_000}
	pl := &panel{x: 62, y: 112, w: 380, h: 290, title: "Batches as array lines (Starlark: a list per call)", sizes: sizes, ymin: lo, ymax: hi, gutter: 62, series: left, labelRoom: 64}
	pr := &panel{x: 500, y: 112, w: 380, h: 290, title: "Batches as files (DuckDB: one process per file)", sizes: sizes, ymin: lo, ymax: hi, gutter: 62, series: right, hideYLabels: true, labelRoom: 64}
	pl.draw(s)
	pr.draw(s)
	fmt.Fprintf(s, `<text x="%d" y="%d" text-anchor="middle" fill="%s" font-size="11" transform="rotate(-90 %d %d)">records per second</text>`+"\n", 16, 257, th.text2, 16, 257)
	s.text(16, h-10, "start", th.text2, 11, "", footnote(res))
	s.WriteString("</svg>\n")
	return s.String()
}

func slowCallChart(res *Results, th theme) string {
	s := &svg{th: th}
	const w, h = 920, 420
	s.open(w, h, "A pipe whose call costs 5 ms: throughput by batch size",
		"Median records per second of a Python pipe that sleeps 5 milliseconds per call, without batch mode (one call per record) and with batches of 1 to 10,000 records per call, against the ceiling of 200 calls per second times the batch size. Both axes are logarithmic.")
	s.text(16, 24, "start", th.text, 15, "600", "The case batch mode exists for: a call that costs 5 ms, whatever it carries")
	s.text(16, 43, "start", th.text2, 12, "", "Median records per second of a Python pipe that sleeps 5 ms per call (higher is better). Both axes are logarithmic.")
	sr := collect(res, "slow-call", "python", "lines")
	sr.label = "measured"
	ref := func(size float64) float64 { return 200 * size }
	lo, hi := decades([]series{sr})
	// legend: two series
	col := th.series["python"]
	s.line(16, 66, 34, 66, col, 2)
	fmt.Fprintf(s, `<circle cx="25" cy="66" r="4" fill="%s" stroke="%s" stroke-width="2"/>`+"\n", col, th.surface)
	s.text(40, 70, "start", th.text2, 12, "", "measured")
	s.line(118, 66, 136, 66, th.reference, 1.5)
	s.text(142, 70, "start", th.text2, 12, "", "ceiling of the call alone: 200 calls per second × maxItems")
	fmt.Fprintf(s, `<circle cx="520" cy="66" r="4.5" fill="%s" stroke="%s" stroke-width="2"/>`+"\n", th.surface, th.text2)
	s.text(530, 70, "start", th.text2, 12, "", "without batch mode: one call per record")
	p := &panel{x: 62, y: 112, w: 800, h: 240, title: "", sizes: []int{1, 10, 100, 1_000, 10_000}, ymin: lo, ymax: hi, gutter: 90, series: []series{sr}, ref: ref, valueLabels: true, labelRoom: 30}
	p.draw(s)
	fmt.Fprintf(s, `<text x="%d" y="%d" text-anchor="middle" fill="%s" font-size="11" transform="rotate(-90 %d %d)">records per second</text>`+"\n", 16, 232, th.text2, 16, 232)
	s.text(16, h-10, "start", th.text2, 11, "", footnote(res))
	s.WriteString("</svg>\n")
	return s.String()
}
