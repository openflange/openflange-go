// Package pipetest runs OpenFlange portable tests
// (openflange.org/test/v0.1): YAML files named `tests/*.test.yaml` or
// `openflange.test.yaml` next to a manifest. A test feeds inline values, text
// or files into a pipe's inputs, runs it with parameter overrides and grants,
// and compares each output (ordered or as a multiset, with an optional
// numeric tolerance, item count and JSON Schema assertion; length bounds and a
// pattern for text outputs) and the terminal
// status / error code.
package pipetest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safeyaml"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Spec is the test file spec identifier.
const Spec = "openflange.org/test/v0.1"

// File is a parsed test file.
type File struct {
	Path  string
	Pipe  string // reference of the pipe under test, relative to the file
	Tests []*Case
}

// Case is one test.
type Case struct {
	Name       string
	Line       int
	Parameters map[string]any
	Grants     manifest.Permissions
	Trusted    bool
	// Batch pins the batch settings of the run (test/v0.1 section 3.4): the
	// same expectations can be asserted under different slice sizes. Like a
	// node's `batch`, it may only tighten what the target declares.
	Batch  *manifest.BatchOverride
	Inputs map[string]*Input
	Expect Expect
}

// Input describes how one input port is fed.
type Input struct {
	Values       []stream.Item // inline values
	HasValues    bool
	File         string  // file relative to the test file
	Text         *string // raw text (NDJSON for JSON ports, a chunk for text ports)
	Disconnected bool    // run with this optional input not connected
}

// Expect is the expected outcome.
type Expect struct {
	Status    string // completed (default) | failed | cancelled
	ErrorCode string
	ErrorNode string // compared with the error's node when non-empty
	ErrorPort string
	Outputs   map[string]*Output
}

// Output is the expectation for one output port.
type Output struct {
	Values    []any
	HasValues bool
	File      string
	Text      *string
	Ordered   bool // default true; false = multiset comparison
	Tolerance float64
	Count     *int
	Schema    any
	Disabled  bool // run with this optional output disconnected
	// Structural assertions on a `text` output (test/v0.1 section 5): bounds
	// on the length of the whole output in Unicode code points, and a
	// regular expression that must match somewhere in it.
	MinLength *int
	MaxLength *int
	Pattern   string
	pattern   *regexp.Regexp
}

// textual reports whether a structural text assertion is present.
func (o *Output) textual() bool { return o.MinLength != nil || o.MaxLength != nil || o.Pattern != "" }

// Load parses a test file. Errors are located errs.List (code E_MANIFEST).
func Load(path string) (*File, error) {
	st, err := os.Stat(path)
	if err != nil || st.IsDir() {
		return nil, errs.List{errs.New(errs.Manifest, "test file %s does not exist", path).At(path, 0, 0)}
	}
	if st.Size() > safeyaml.MaxSize {
		return nil, errs.List{errs.New(errs.Manifest, "test file is larger than 1 MiB").At(path, 0, 0)}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errs.List{errs.New(errs.Manifest, "cannot read test file").At(path, 0, 0)}
	}
	doc, err := safeyaml.Parse(data, safeyaml.Options{File: path, ExactNumbers: true})
	if err != nil {
		return nil, errs.Flatten(err, errs.Manifest)
	}
	d := &safeyaml.Decoder{Doc: doc, Code: errs.Manifest}
	root := d.Map(doc.Value, "")
	d.Known(root, "", true, "spec", "pipe", "tests")
	f := &File{Path: path}
	if spec := d.ReqStr(root, "", "spec"); spec != "" && spec != Spec {
		d.Errf(errs.Manifest, "spec", "unsupported spec %q; expected %q", spec, Spec)
	}
	f.Pipe = d.Str(root, "", "pipe")
	if f.Pipe == "" {
		f.Pipe = ".."
		if _, err := os.Stat(filepath.Join(filepath.Dir(path), manifest.FileName)); err == nil {
			f.Pipe = "."
		}
	}
	tests, ok := root["tests"].([]any)
	if !ok {
		d.Errf(errs.Manifest, "tests", "`tests` must be a list")
	} else if len(tests) == 0 {
		d.Errf(errs.Manifest, "tests", "`tests` must list at least one test")
	}
	names := map[string]bool{}
	for i, tv := range tests {
		tp := safeyaml.Index("tests", i)
		tm := d.Map(tv, tp)
		d.Known(tm, tp, true, "name", "description", "parameters", "grants", "trusted", "batch", "inputs", "expect")
		c := &Case{Name: d.Str(tm, tp, "name"), Line: doc.Pos(tp).Line, Inputs: map[string]*Input{}, Trusted: d.Bool(tm, tp, "trusted", false)}
		if c.Name == "" {
			c.Name = fmt.Sprintf("test %d", i+1)
		}
		if names[c.Name] {
			d.Errf(errs.Duplicate, safeyaml.Join(tp, "name"), "duplicate test name %q", c.Name)
		}
		names[c.Name] = true
		if pv, ok := tm["parameters"]; ok && pv != nil {
			c.Parameters, _ = floats(d.Map(pv, safeyaml.Join(tp, "parameters"))).(map[string]any)
		}
		if gv, ok := tm["grants"]; ok && gv != nil {
			g, gerr := manifest.PermissionsFromValue(gv)
			for _, e := range errs.Flatten(gerr, errs.Manifest) {
				d.Errf(e.Code, safeyaml.Join(safeyaml.Join(tp, "grants"), e.Path), "%s", e.Message)
			}
			c.Grants = g
		}
		if bv, ok := tm["batch"]; ok {
			b, berr := manifest.BatchOverrideFromValue(bv)
			for _, e := range errs.Flatten(berr, errs.Manifest) {
				d.Errf(e.Code, safeyaml.Join(safeyaml.Join(tp, "batch"), e.Path), "%s", e.Message)
			}
			c.Batch = b
		}
		ip := safeyaml.Join(tp, "inputs")
		for name, iv := range d.Map(tm["inputs"], ip) {
			pp := safeyaml.Join(ip, name)
			im := d.Map(iv, pp)
			d.Known(im, pp, false, "values", "file", "text", "disconnected")
			in := &Input{File: d.Str(im, pp, "file"), Disconnected: d.Bool(im, pp, "disconnected", false)}
			if v, ok := im["values"]; ok {
				l, isList := v.([]any)
				if !isList && v != nil {
					d.Errf(errs.Manifest, safeyaml.Join(pp, "values"), "`values` must be a list")
				}
				in.HasValues = true
				for j, e := range l {
					it, err := stream.Marshal(e)
					if err != nil {
						d.Errf(errs.Manifest, safeyaml.Index(safeyaml.Join(pp, "values"), j), "value cannot be encoded as JSON")
						continue
					}
					in.Values = append(in.Values, it)
				}
			}
			if _, ok := im["text"]; ok {
				s := d.Str(im, pp, "text")
				in.Text = &s
			}
			n := 0
			for _, set := range []bool{in.HasValues, in.File != "", in.Text != nil, in.Disconnected} {
				if set {
					n++
				}
			}
			if n != 1 {
				d.Errf(errs.Manifest, pp, "input %q needs exactly one of `values`, `file`, `text` or `disconnected: true`", name)
			}
			c.Inputs[name] = in
		}
		ep := safeyaml.Join(tp, "expect")
		em := d.Map(tm["expect"], ep)
		d.Known(em, ep, false, "status", "error", "outputs")
		c.Expect.Status = d.Str(em, ep, "status")
		if c.Expect.Status == "" {
			c.Expect.Status = "completed"
		} else if c.Expect.Status != "completed" && c.Expect.Status != "failed" && c.Expect.Status != "cancelled" {
			d.Errf(errs.Manifest, safeyaml.Join(ep, "status"), "status must be completed, failed or cancelled")
		}
		if ev, ok := em["error"]; ok && ev != nil {
			erm := d.Map(ev, safeyaml.Join(ep, "error"))
			d.Known(erm, safeyaml.Join(ep, "error"), false, "code", "node", "port")
			c.Expect.ErrorCode = d.Str(erm, safeyaml.Join(ep, "error"), "code")
			c.Expect.ErrorNode = d.Str(erm, safeyaml.Join(ep, "error"), "node")
			c.Expect.ErrorPort = d.Str(erm, safeyaml.Join(ep, "error"), "port")
		}
		c.Expect.Outputs = map[string]*Output{}
		op := safeyaml.Join(ep, "outputs")
		for name, ov := range d.Map(em["outputs"], op) {
			pp := safeyaml.Join(op, name)
			om := d.Map(ov, pp)
			d.Known(om, pp, false, "values", "file", "text", "ordered", "tolerance", "count", "schema", "disabled", "minLength", "maxLength", "pattern")
			o := &Output{File: d.Str(om, pp, "file"), Ordered: d.Bool(om, pp, "ordered", true), Disabled: d.Bool(om, pp, "disabled", false), Schema: om["schema"]}
			if v, ok := om["values"]; ok {
				l, isList := v.([]any)
				if !isList && v != nil {
					d.Errf(errs.Manifest, safeyaml.Join(pp, "values"), "`values` must be a list")
				}
				o.HasValues, o.Values = true, l
			}
			if _, ok := om["text"]; ok {
				s := d.Str(om, pp, "text")
				o.Text = &s
			}
			if tv, ok := om["tolerance"]; ok && tv != nil {
				switch t := tv.(type) {
				case int64:
					o.Tolerance = float64(t)
				case float64:
					o.Tolerance = t
				case json.Number:
					o.Tolerance, _ = t.Float64()
				default:
					d.Errf(errs.Manifest, safeyaml.Join(pp, "tolerance"), "tolerance must be a number")
				}
			}
			if cv, ok := om["count"]; ok && cv != nil {
				n, isInt := cv.(int64)
				if !isInt || n < 0 {
					d.Errf(errs.Manifest, safeyaml.Join(pp, "count"), "count must be a non-negative integer")
				} else {
					ni := int(n)
					o.Count = &ni
				}
			}
			for key, dst := range map[string]**int{"minLength": &o.MinLength, "maxLength": &o.MaxLength} {
				if lv, ok := om[key]; ok && lv != nil {
					n, isInt := lv.(int64)
					if !isInt || n < 0 || n > math.MaxInt32 {
						d.Errf(errs.Manifest, safeyaml.Join(pp, key), "%s must be a non-negative integer (a length in Unicode code points)", key)
					} else {
						ni := int(n)
						*dst = &ni
					}
				}
			}
			if o.MinLength != nil && o.MaxLength != nil && *o.MinLength > *o.MaxLength {
				d.Errf(errs.Manifest, pp, "minLength %d is larger than maxLength %d", *o.MinLength, *o.MaxLength)
			}
			if pv, ok := om["pattern"]; ok && pv != nil {
				ps, isStr := pv.(string)
				if !isStr {
					d.Errf(errs.Manifest, safeyaml.Join(pp, "pattern"), "pattern must be a string (a regular expression)")
				} else if re, err := regexp.Compile(ps); err != nil {
					d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, safeyaml.Join(pp, "pattern"), "pattern is not a valid regular expression: %s", strings.TrimPrefix(err.Error(), "error parsing regexp: ")).
						WithHint("use the portable subset of regular expressions: no look-around and no back-references"))
				} else {
					o.Pattern, o.pattern = ps, re
				}
			}
			if o.HasValues && o.File != "" {
				d.Errf(errs.Manifest, pp, "`values` and `file` are mutually exclusive")
			}
			if o.Disabled && (o.HasValues || o.File != "" || o.Text != nil || o.Count != nil || o.Schema != nil || o.textual()) {
				d.Errf(errs.Manifest, pp, "`disabled: true` cannot be combined with other assertions: a disconnected output produces nothing to compare")
			}
			c.Expect.Outputs[name] = o
		}
		f.Tests = append(f.Tests, c)
	}
	if len(d.Errs) > 0 {
		return f, d.Errs
	}
	return f, nil
}

// Discover lists the test files for a target: a pipe directory or manifest
// (its `tests/*.test.yaml` and `openflange.test.yaml`), a single test file,
// or any other directory (searched recursively).
func Discover(target string) ([]string, error) {
	st, err := os.Stat(target)
	if err != nil {
		return nil, errs.New(errs.Ref, "%s does not exist", target)
	}
	if !st.IsDir() {
		if strings.HasSuffix(target, ".test.yaml") || strings.HasSuffix(target, ".test.yml") {
			return []string{target}, nil
		}
		target = filepath.Dir(target)
	}
	beside := func(dir string) []string {
		var out []string
		if p := filepath.Join(dir, "openflange.test.yaml"); fileExists(p) {
			out = append(out, p)
		}
		for _, pat := range []string{"*.test.yaml", "*.test.yml"} {
			m, _ := filepath.Glob(filepath.Join(dir, "tests", pat))
			out = append(out, m...)
		}
		sort.Strings(out)
		return out
	}
	if fileExists(filepath.Join(target, manifest.FileName)) {
		return beside(target), nil
	}
	var out []string
	err = filepath.WalkDir(target, func(p string, de os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if de.IsDir() {
			if p != target && (de.Name() == "node_modules" || strings.HasPrefix(de.Name(), ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(de.Name(), ".test.yaml") || strings.HasSuffix(de.Name(), ".test.yml") {
			out = append(out, p)
		}
		return nil
	})
	sort.Strings(out)
	return out, err
}

func fileExists(p string) bool {
	st, err := os.Stat(p)
	return err == nil && !st.IsDir()
}

// Options configures test execution.
type Options struct {
	// Registry and Resolver are used to compile the pipes under test.
	Registry *adapter.Registry
	Resolver pipeline.Resolver
	// EvalExpr evaluates `$expr` bindings.
	EvalExpr func(ctx context.Context, expr string, params map[string]any) (any, error)
	// Timeout bounds one test (default 60 s); exceeding it fails the test.
	Timeout time.Duration
	// MaxItems bounds how many items are captured per output (default 1e6).
	MaxItems int
	// AllowTrusted permits tests that ask for `trusted: true`; without it
	// such a test fails without running.
	AllowTrusted bool
	// Batch tightens the batch settings of every pipe under test that
	// declares batch mode (`openflange test --batch`): the same expectations
	// are then asserted under smaller batches. A test that pins its own
	// `batch` keeps it. Pipes that do not declare batch mode are run
	// unchanged.
	Batch *manifest.BatchOverride
	// OnResult, when set, is called after each test.
	OnResult func(Result)
}

// Failure is one unmet expectation.
type Failure struct {
	Port    string `json:"port,omitempty"`
	Message string `json:"message"`
	// Diff is a readable expected/actual rendering (may be multi-line).
	Diff string `json:"diff,omitempty"`
}

// Result is the outcome of one test case.
type Result struct {
	File       string    `json:"file"`
	Name       string    `json:"name"`
	Line       int       `json:"line,omitempty"`
	Passed     bool      `json:"passed"`
	DurationMs int64     `json:"durationMs"`
	Status     string    `json:"status"`          // actual terminal status
	Error      string    `json:"error,omitempty"` // actual error code, if any
	Failures   []Failure `json:"failures,omitempty"`
}

// Summary aggregates results.
type Summary struct {
	Passed  int      `json:"passed"`
	Failed  int      `json:"failed"`
	Files   int      `json:"files"`
	Results []Result `json:"results"`
}

// Run discovers and executes the tests of a target. The error is non-nil
// only when tests could not be loaded at all (e.g. invalid test file).
func Run(ctx context.Context, target string, o Options) (*Summary, error) {
	files, err := Discover(target)
	if err != nil {
		return nil, err
	}
	sum := &Summary{Results: []Result{}}
	var loadErrs errs.List
	for _, path := range files {
		f, err := Load(path)
		if err != nil {
			loadErrs = append(loadErrs, errs.Flatten(err, errs.Manifest)...)
			continue
		}
		sum.Files++
		for _, r := range RunFile(ctx, f, o) {
			if r.Passed {
				sum.Passed++
			} else {
				sum.Failed++
			}
			sum.Results = append(sum.Results, r)
		}
	}
	return sum, loadErrs.Err()
}

// RunFile executes every case of one test file.
func RunFile(ctx context.Context, f *File, o Options) []Result {
	out := make([]Result, 0, len(f.Tests))
	for _, c := range f.Tests {
		r := runCase(ctx, f, c, o)
		if o.OnResult != nil {
			o.OnResult(r)
		}
		out = append(out, r)
	}
	return out
}

func target(f *File) string {
	dir := filepath.Dir(f.Path)
	if pipeline.IsLocalRef(f.Pipe) && !filepath.IsAbs(f.Pipe) {
		return filepath.Join(dir, filepath.FromSlash(f.Pipe))
	}
	return f.Pipe
}

func runCase(ctx context.Context, f *File, c *Case, o Options) Result {
	start := time.Now()
	res := Result{File: f.Path, Name: c.Name, Line: c.Line}
	fail := func(port, diff, format string, args ...any) {
		res.Failures = append(res.Failures, Failure{Port: port, Message: fmt.Sprintf(format, args...), Diff: diff})
	}
	finish := func() Result {
		res.Passed = len(res.Failures) == 0
		res.DurationMs = time.Since(start).Milliseconds()
		return res
	}
	timeout := o.Timeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	maxItems := o.MaxItems
	if maxItems <= 0 {
		maxItems = 1_000_000
	}
	tctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dir := filepath.Dir(f.Path)
	if c.Trusted && !o.AllowTrusted {
		fail("", "", "the test asks for trusted mode, which the invoker has not allowed (`openflange test --allow-trusted`)")
		res.Status = "not run"
		return finish()
	}

	copts := pipeline.Options{Registry: o.Registry, Resolver: o.Resolver, EvalExpr: o.EvalExpr, Params: c.Parameters, BaseDir: dir,
		Grants: c.Grants.Rebase(dir), Trusted: c.Trusted, Batch: c.Batch, BatchIfDeclared: c.Batch == nil}
	if c.Batch == nil {
		copts.Batch = o.Batch
	}
	for name, in := range c.Inputs {
		if in.Disconnected {
			copts.DisconnectedInputs = append(copts.DisconnectedInputs, name)
		}
	}
	for name, out := range c.Expect.Outputs {
		if out.Disabled {
			copts.DisabledOutputs = append(copts.DisabledOutputs, name)
		}
	}
	sort.Strings(copts.DisconnectedInputs)
	sort.Strings(copts.DisabledOutputs)

	var status string
	var runErr error
	collectors := map[string]*stream.Collector{}
	var plan *pipeline.Plan
	plan, runErr = pipeline.Compile(tctx, target(f), copts)
	if runErr == nil {
		// test/v0.1 section 4: a required input must be supplied; an optional
		// input that is not listed is disconnected (not connected-and-empty)
		var unlisted []string
		for _, p := range plan.Inputs {
			if _, listed := c.Inputs[p.Name]; listed {
				continue
			}
			if p.Required {
				fail(p.Name, "", "the test supplies no input for the required port %q; add `inputs: {%s: {values: [...]}}`", p.Name, p.Name)
			} else if p.Enabled {
				unlisted = append(unlisted, p.Name)
			}
		}
		if len(res.Failures) > 0 {
			res.Status = "not run"
			return finish()
		}
		if len(unlisted) > 0 {
			copts.DisconnectedInputs = append(copts.DisconnectedInputs, unlisted...)
			sort.Strings(copts.DisconnectedInputs)
			plan, runErr = pipeline.Compile(tctx, target(f), copts)
		}
	}
	if runErr != nil {
		status = "failed"
	} else {
		inputs := map[string]stream.Reader{}
		for name, in := range c.Inputs {
			p := plan.Input(name)
			if p == nil {
				fail(name, "", "the pipe has no input %q %s", name, errs.DidYouMean(name, portNames(plan.Inputs)))
				continue
			}
			if in.Disconnected {
				continue
			}
			rd, err := inputReader(in, p, dir)
			if err != nil {
				fail(name, "", "%s", errs.As(err, errs.Runtime).Message)
				continue
			}
			inputs[name] = rd
		}
		for name := range c.Expect.Outputs {
			if plan.Output(name) == nil {
				fail(name, "", "the pipe has no output %q %s", name, errs.DidYouMean(name, portNames(plan.Outputs)))
			}
		}
		if len(res.Failures) > 0 {
			return finish()
		}
		for _, p := range plan.Inputs {
			if _, ok := inputs[p.Name]; !ok && p.Enabled {
				inputs[p.Name] = stream.Empty()
			}
		}
		outputs := map[string]stream.Writer{}
		for _, p := range plan.Outputs {
			if p.Enabled {
				col := &stream.Collector{Limit: maxItems}
				collectors[p.Name] = col
				outputs[p.Name] = col
			}
		}
		var rep *runner.Report
		rep, runErr = runner.Run(tctx, plan, runner.Options{Inputs: inputs, Outputs: outputs})
		status = string(rep.State)
		if tctx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
			fail("", "", "the test did not finish within %s", timeout)
		}
	}
	res.Status = status
	if runErr != nil {
		res.Error = string(errs.CodeOf(runErr))
	}
	if status != c.Expect.Status {
		msg := fmt.Sprintf("expected status %s, got %s", c.Expect.Status, status)
		diff := ""
		if runErr != nil {
			diff = indent(describe(runErr))
		}
		res.Failures = append(res.Failures, Failure{Message: msg, Diff: diff})
		return finish()
	}
	if c.Expect.ErrorCode != "" {
		found := false
		for _, e := range errs.Flatten(runErr, errs.Runtime) {
			if string(e.Code) == c.Expect.ErrorCode && (c.Expect.ErrorNode == "" || e.Node == c.Expect.ErrorNode) &&
				(c.Expect.ErrorPort == "" || e.Port == c.Expect.ErrorPort) {
				found = true
			}
		}
		if !found {
			diff := ""
			if runErr != nil {
				diff = indent(describe(runErr))
			}
			res.Failures = append(res.Failures, Failure{Message: fmt.Sprintf("expected error code %s, got %s", c.Expect.ErrorCode, orNone(res.Error)), Diff: diff})
		}
	}
	if plan == nil {
		return finish()
	}
	names := make([]string, 0, len(c.Expect.Outputs))
	for name := range c.Expect.Outputs {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		exp := c.Expect.Outputs[name]
		if exp.Disabled {
			continue
		}
		col := collectors[name]
		if col == nil {
			continue
		}
		p := plan.Output(name)
		for _, fl := range checkOutput(exp, col.Items(), p, dir) {
			fl.Port = name
			res.Failures = append(res.Failures, fl)
		}
	}
	return finish()
}

func orNone(s string) string {
	if s == "" {
		return "no error"
	}
	return s
}

func describe(err error) string {
	var b strings.Builder
	for i, e := range errs.Flatten(err, errs.Runtime) {
		if i > 0 {
			b.WriteString("\n")
		}
		b.WriteString(string(e.Code) + ": " + e.Message)
		if i == 4 {
			b.WriteString("\n…")
			break
		}
	}
	return b.String()
}

func indent(s string) string {
	return "  " + strings.ReplaceAll(s, "\n", "\n  ")
}

func portNames(ports []*pipeline.ExternalPort) []string {
	out := make([]string, len(ports))
	for i, p := range ports {
		out[i] = p.Name
	}
	return out
}

func inputReader(in *Input, p *pipeline.ExternalPort, dir string) (stream.Reader, error) {
	switch {
	case in.HasValues:
		if !p.Kind.JSONLines() {
			return nil, errs.New(errs.Manifest, "input %q is a %s port; use `text:` or `file:` instead of `values:`", p.Name, p.Kind)
		}
		return stream.FromItems(in.Values...), nil
	case in.Text != nil:
		return decodeAll(p, []byte(*in.Text))
	default:
		path, err := manifest.SafeJoin(filepath.Dir(dir), dir, in.File)
		if err != nil {
			// allow files beside the test file's parent (the pipe directory) only
			return nil, errs.New(errs.Path, "input file %q must stay inside the pipe directory", in.File)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, errs.New(errs.Manifest, "cannot read input file %q", in.File)
		}
		return decodeAll(p, data)
	}
}

func decodeAll(p *pipeline.ExternalPort, data []byte) (stream.Reader, error) {
	items, err := stream.ReadAll(context.Background(), stream.NewDecoder(p.MediaType, bytes.NewReader(data)))
	if err != nil {
		return nil, errs.New(errs.Format, "input %q: %s", p.Name, errs.As(err, errs.Format).Message)
	}
	return stream.FromItems(items...), nil
}

// checkOutput compares the actual items of one output with its expectation.
func checkOutput(exp *Output, actual []stream.Item, p *pipeline.ExternalPort, dir string) []Failure {
	var fails []Failure
	if exp.Count != nil && len(actual) != *exp.Count {
		fails = append(fails, Failure{Message: fmt.Sprintf("expected %d items, got %d", *exp.Count, len(actual)), Diff: listing("actual", actual)})
	}
	if exp.Schema != nil {
		sch, err := compileSchema(exp.Schema)
		if err != nil {
			fails = append(fails, Failure{Message: "the `schema` assertion is not a valid JSON Schema: " + err.Error()})
		} else {
			for i, it := range actual {
				inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(it.Bytes()))
				if err == nil {
					err = sch.Validate(inst)
				}
				if err != nil {
					fails = append(fails, Failure{Message: fmt.Sprintf("item %d does not satisfy the schema", i+1),
						Diff: "  item:   " + clip(it.String()) + "\n  reason: " + schemaReason(err)})
					break
				}
			}
		}
	}
	var expText *string
	if exp.Text != nil {
		expText = exp.Text
	}
	if exp.File != "" {
		path, err := manifest.SafeJoin(filepath.Dir(dir), dir, exp.File)
		if err != nil {
			return append(fails, Failure{Message: fmt.Sprintf("expected file %q must stay inside the pipe directory", exp.File)})
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return append(fails, Failure{Message: fmt.Sprintf("cannot read expected file %q", exp.File)})
		}
		if p.Kind.JSONLines() {
			// compare as values so that formatting differences in the file do not matter
			items, derr := stream.ReadAll(context.Background(), stream.NewNDJSONReader(bytes.NewReader(data)))
			if derr != nil {
				return append(fails, Failure{Message: fmt.Sprintf("expected file %q is not valid NDJSON: %s", exp.File, errs.As(derr, errs.Format).Message)})
			}
			vals := make([]any, len(items))
			for i, it := range items {
				vals[i], _ = it.Value()
			}
			return append(fails, compareValues(vals, actual, exp)...)
		}
		s := string(data)
		expText = &s
	}
	if expText != nil {
		var buf bytes.Buffer
		for _, it := range actual {
			buf.Write(it.Bytes())
			if p.Kind.JSONLines() {
				buf.WriteByte('\n')
			}
		}
		if buf.String() != *expText {
			fails = append(fails, Failure{Message: "output text differs (byte-exact comparison)",
				Diff: "  expected: " + fmt.Sprintf("%q", clipN(*expText, 400)) + "\n  actual:   " + fmt.Sprintf("%q", clipN(buf.String(), 400))})
		}
	}
	if exp.HasValues {
		fails = append(fails, compareValues(exp.Values, actual, exp)...)
	}
	if exp.textual() {
		fails = append(fails, checkText(exp, actual, p)...)
	}
	return fails
}

// checkText applies minLength, maxLength and pattern to the whole text of a
// `text` output: the concatenation of its chunks.
func checkText(exp *Output, actual []stream.Item, p *pipeline.ExternalPort) []Failure {
	if p.Kind != stream.Text {
		return []Failure{{Message: fmt.Sprintf("`minLength`, `maxLength` and `pattern` are assertions for text outputs; %q is a %s port", p.Name, p.Kind)}}
	}
	var buf bytes.Buffer
	for _, it := range actual {
		buf.Write(it.Bytes())
	}
	text := buf.String()
	n := utf8.RuneCountInString(text)
	shown := "  actual: " + fmt.Sprintf("%q", clipN(text, 400))
	var fails []Failure
	if exp.MinLength != nil && n < *exp.MinLength {
		fails = append(fails, Failure{Message: fmt.Sprintf("the text has %d code points; minLength is %d", n, *exp.MinLength), Diff: shown})
	}
	if exp.MaxLength != nil && n > *exp.MaxLength {
		fails = append(fails, Failure{Message: fmt.Sprintf("the text has %d code points; maxLength is %d", n, *exp.MaxLength), Diff: shown})
	}
	if re := exp.pattern; re != nil && !re.MatchString(text) {
		fails = append(fails, Failure{Message: fmt.Sprintf("the text does not match the pattern %s", exp.Pattern), Diff: shown})
	}
	return fails
}

func compileSchema(schema any) (*jsonschema.Schema, error) {
	raw, err := json.Marshal(schema)
	if err != nil {
		return nil, err
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft2020)
	if err := c.AddResource("mem:///schema.json", doc); err != nil {
		return nil, err
	}
	return c.Compile("mem:///schema.json")
}

func schemaReason(err error) string {
	s := err.Error()
	s = strings.ReplaceAll(s, "jsonschema validation failed with 'mem:///schema.json#'\n", "")
	return strings.TrimSpace(strings.ReplaceAll(s, "\n", "; "))
}

func clip(s string) string { return clipN(s, 160) }

func clipN(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

func listing(label string, items []stream.Item) string {
	var b strings.Builder
	for i, it := range items {
		if i == 10 {
			fmt.Fprintf(&b, "  … %d more\n", len(items)-10)
			break
		}
		fmt.Fprintf(&b, "  %s[%d]: %s\n", label, i+1, clip(it.String()))
	}
	return strings.TrimRight(b.String(), "\n")
}

func compareValues(expected []any, actual []stream.Item, exp *Output) []Failure {
	act := make([]any, len(actual))
	for i, it := range actual {
		v, err := it.Value()
		if err != nil {
			return []Failure{{Message: fmt.Sprintf("item %d is not valid JSON: %s", i+1, clip(it.String()))}}
		}
		act[i] = v
	}
	render := func(v any) string {
		it, err := stream.Marshal(v)
		if err != nil {
			return fmt.Sprint(v)
		}
		return clip(it.String())
	}
	if exp.Ordered {
		var diff strings.Builder
		bad := 0
		n := max(len(expected), len(act))
		for i := 0; i < n; i++ {
			switch {
			case i >= len(expected):
				bad++
				if bad <= 8 {
					fmt.Fprintf(&diff, "  item %d: unexpected extra item\n    actual:   %s\n", i+1, clip(actual[i].String()))
				}
			case i >= len(act):
				bad++
				if bad <= 8 {
					fmt.Fprintf(&diff, "  item %d: missing\n    expected: %s\n", i+1, render(expected[i]))
				}
			case !equal(expected[i], act[i], exp.Tolerance):
				bad++
				if bad <= 8 {
					fmt.Fprintf(&diff, "  item %d differs\n    expected: %s\n    actual:   %s\n", i+1, render(expected[i]), clip(actual[i].String()))
				}
			}
		}
		if bad == 0 {
			return nil
		}
		if bad > 8 {
			fmt.Fprintf(&diff, "  … %d more differences\n", bad-8)
		}
		return []Failure{{Message: fmt.Sprintf("expected %d items, got %d; %d differ", len(expected), len(act), bad), Diff: strings.TrimRight(diff.String(), "\n")}}
	}
	// multiset comparison
	used := make([]bool, len(act))
	var missing []any
	for _, e := range expected {
		found := false
		for j, a := range act {
			if !used[j] && equal(e, a, exp.Tolerance) {
				used[j], found = true, true
				break
			}
		}
		if !found {
			missing = append(missing, e)
		}
	}
	var diff strings.Builder
	for i, m := range missing {
		if i == 8 {
			fmt.Fprintf(&diff, "  … %d more missing\n", len(missing)-8)
			break
		}
		fmt.Fprintf(&diff, "  missing:    %s\n", render(m))
	}
	extra := 0
	for j, u := range used {
		if !u {
			extra++
			if extra <= 8 {
				fmt.Fprintf(&diff, "  unexpected: %s\n", clip(actual[j].String()))
			}
		}
	}
	if len(missing) == 0 && extra == 0 {
		return nil
	}
	return []Failure{{Message: fmt.Sprintf("unordered comparison failed: %d missing, %d unexpected", len(missing), extra), Diff: strings.TrimRight(diff.String(), "\n")}}
}

// equal compares an expected YAML/JSON value with an actual JSON value.
// Numbers compare exactly (as rationals) unless a tolerance is given.
func equal(e, a any, tol float64) bool {
	if en, ok := number(e); ok {
		an, ok := number(a)
		if !ok {
			return false
		}
		if tol > 0 {
			ef, _ := en.Float64()
			af, _ := an.Float64()
			return math.Abs(ef-af) <= tol
		}
		return en.Cmp(an) == 0
	}
	switch et := e.(type) {
	case nil:
		return a == nil
	case string:
		as, ok := a.(string)
		return ok && as == et
	case bool:
		ab, ok := a.(bool)
		return ok && ab == et
	case []any:
		al, ok := a.([]any)
		if !ok || len(al) != len(et) {
			return false
		}
		for i := range et {
			if !equal(et[i], al[i], tol) {
				return false
			}
		}
		return true
	case map[string]any:
		am, ok := a.(map[string]any)
		if !ok || len(am) != len(et) {
			return false
		}
		for k, ev := range et {
			av, ok := am[k]
			if !ok || !equal(ev, av, tol) {
				return false
			}
		}
		return true
	}
	return false
}

func number(v any) (*big.Rat, bool) {
	switch t := v.(type) {
	case int64:
		return new(big.Rat).SetInt64(t), true
	case int:
		return new(big.Rat).SetInt64(int64(t)), true
	case float64:
		r := new(big.Rat)
		if r.SetFloat64(t) == nil {
			return nil, false
		}
		// compare via the shortest decimal so that YAML 0.1 equals JSON 0.1
		if rr, ok := new(big.Rat).SetString(fmt.Sprint(t)); ok {
			return rr, true
		}
		return r, true
	case json.Number:
		r, ok := new(big.Rat).SetString(string(t))
		return r, ok
	}
	return nil, false
}

// floats converts non-integer json.Number literals (kept exact for stream
// values) to float64 for parameter values.
func floats(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			t[k] = floats(e)
		}
	case []any:
		for i, e := range t {
			t[i] = floats(e)
		}
	case json.Number:
		if strings.ContainsAny(string(t), ".eE") {
			if f, err := t.Float64(); err == nil {
				return f
			}
		}
	}
	return v
}
