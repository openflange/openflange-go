package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

var grantFlags = []flagDef{
	{name: "grant", arg: "key[=value]", repeat: true, help: "grant a permission to every node: subprocess, network=host:port, remoteData=host, filesystem.read=path, filesystem.write=path, environment=NAME, secrets=NAME"},
	{name: "trusted", help: "explicit trusted mode: grant everything every node declares (NOT sandbox-enforced)"},
}

// batchFlag tightens batch settings from the command line (cli/v0.1 9.1).
var batchFlag = flagDef{name: "batch", arg: "[node=]maxItems[,maxWaitMs]", repeat: true,
	help: "tighten the batch settings of a batch-mode pipe: `--batch 100` or `--batch .=100,50` for the target pipe, `--batch tidy=1000` for a node of a pipeline; values may only be lower than the declared ones (E_PARAM otherwise)"}

// parseBatch reads the --batch flags: settings for the target pipe itself
// (`.` or no node) and settings addressed to nodes.
func parseBatch(p *parsed) (*manifest.BatchOverride, map[string]*manifest.BatchOverride, error) {
	var self *manifest.BatchOverride
	nodes := map[string]*manifest.BatchOverride{}
	for _, v := range p.vals["batch"] {
		node, o, err := manifest.ParseBatchFlag(v)
		if err != nil {
			return nil, nil, &usageErr{err.Error()}
		}
		if node == "." {
			if self != nil {
				return nil, nil, &usageErr{"--batch for the target pipe was given more than once"}
			}
			self = o
			continue
		}
		if nodes[node] != nil {
			return nil, nil, &usageErr{fmt.Sprintf("--batch %s was given more than once", node)}
		}
		nodes[node] = o
	}
	if len(nodes) == 0 {
		nodes = nil
	}
	return self, nodes, nil
}

var resolveFlags = []flagDef{
	{name: "locked", help: "require every reference in openflange.lock.yaml with matching integrity; no network"},
	{name: "offline", help: "never use the network to resolve references"},
	{name: "registry", arg: "url|path", def: "$OPENFLANGE_REGISTRY", help: "registry index for <publisher>/<name> references"},
	{name: "credential", arg: "host[:port]=ENV_NAME", repeat: true, help: "bearer token for a remote pipe server, read from the named environment variable (never a value on the command line)"},
}

var cmdRun = &command{
	name: "run", summary: "Execute a pipe or pipeline",
	usage: "openflange run <pipe|pipeline> [--input name=path|-]... [--output name=path|-]... [--param k=v]... [flags]",
	long: `The target is a directory containing OPENFLANGE.md, a manifest, a pipeline.yaml,
or a reference such as std:filter.

A target with exactly one input reads it from stdin unless --input binds it;
a target with exactly one output writes it to stdout unless --output binds it
(the same holds for the only required port when no --input/--output is given).
"-" names the standard stream explicitly. Required ports must be bound;
unbound optional ports are disconnected. Streams are NDJSON unless the port
declares another media type.

--batch tightens the batch settings of pipes in batch mode for this run:
"--batch 100" (or ".=100") for the target pipe itself, "--batch tidy=100,50"
for the node "tidy" of a pipeline (maxItems 100, maxWaitMs 50; ",50" changes
maxWaitMs only). A value above the declared one is E_PARAM. With --verbose the
summary shows how each batch-mode node's input was cut.

Exit status: 0 completed, 1 failed or cancelled, 2 invalid (nothing ran).`,
	flags: append(append([]flagDef{
		{name: "input", arg: "name=path|-", repeat: true, help: "bind an input to a file or stdin"},
		{name: "output", arg: "name=path|-", repeat: true, help: "bind an output to a file or stdout"},
		{name: "param", arg: "k=v", repeat: true, help: "set a parameter (strings verbatim, other types as JSON)"},
		{name: "report", arg: "path|-", help: "write the JSON run report to a file, or to stderr with -"},
		batchFlag,
	}, grantFlags...), resolveFlags...),
	examples: []string{
		`printf '"Alice@Example.COM"\n' | openflange run ./examples/email/normalize-and-mask-email`,
		`openflange run ./examples/email/normalize-and-mask-email-branching --input email=in.ndjson --output masked=- --output normalized=norm.ndjson`,
		`openflange run std:filter --param expr='item["age"] >= 18' < people.ndjson`,
		`openflange run ./pipes/summary --grant subprocess --report report.json < data.ndjson`,
		`openflange run ./examples/batch-python --grant subprocess --batch 50 < records.ndjson`,
		`openflange run ./pipeline.yaml --batch tidy=1000,200 --verbose < records.ndjson`,
	},
	run: runRun,
}

func parseGrants(p *parsed) (manifest.Permissions, error) {
	var g manifest.Permissions
	for _, s := range p.vals["grant"] {
		one, err := manifest.ParseGrant(s)
		if err != nil {
			return g, &usageErr{"--grant: " + err.Error()}
		}
		g = g.Union(one)
	}
	return g, nil
}

func parseParams(p *parsed) (map[string]any, error) {
	pairs, err := kv("param", p.vals["param"])
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	for _, pr := range pairs {
		out[pr[0]] = pr[1]
	}
	return out, nil
}

func (a *app) trustedNotice() {
	a.ui.errf("%s trusted mode is active: every declared permission is granted and restrictions are NOT sandbox-enforced\n",
		a.ui.c(cBold+cYellow, "warning:"))
}

// stdinReader decodes standard input on a helper goroutine so that a
// cancelled run is not held up by a blocked read on a terminal or pipe.
type stdinReader struct {
	once sync.Once
	ch   chan stdinMsg
	dec  stream.Reader
}

type stdinMsg struct {
	b   stream.Batch
	err error
}

func (s *stdinReader) Read(ctx context.Context) (stream.Batch, error) {
	s.once.Do(func() {
		s.ch = make(chan stdinMsg, 1)
		go func() {
			for {
				b, err := s.dec.Read(context.Background())
				s.ch <- stdinMsg{b, err}
				if err != nil {
					return
				}
			}
		}()
	})
	select {
	case m := <-s.ch:
		return m.b, m.err
	case <-ctx.Done():
		return stream.Batch{}, ctx.Err()
	}
}

// pipeWriter turns a closed stdout pipe (`| head`) into the graceful
// "consumer went away" signal instead of an error.
type pipeWriter struct{ w io.Writer }

func (p pipeWriter) Write(b []byte) (int, error) {
	n, err := p.w.Write(b)
	if err != nil && (errors.Is(err, syscall.EPIPE) || errors.Is(err, os.ErrClosed)) {
		return n, stream.ErrClosed
	}
	return n, err
}

func runRun(a *app, p *parsed) int {
	u := a.ui
	if len(p.pos) != 1 {
		return u.usageError("run", "run needs exactly one target (a pipe directory, pipeline.yaml or reference), got %d", len(p.pos))
	}
	target := p.pos[0]
	u.out = u.err // stdout carries data only: JSON reports and errors go to stderr
	grants, err := parseGrants(p)
	if err != nil {
		return a.fail("run", err)
	}
	params, err := parseParams(p)
	if err != nil {
		return a.fail("run", err)
	}
	ins, err := kv("input", p.vals["input"])
	if err != nil {
		return a.fail("run", err)
	}
	outs, err := kv("output", p.vals["output"])
	if err != nil {
		return a.fail("run", err)
	}
	batchSelf, batchNodes, err := parseBatch(p)
	if err != nil {
		return a.fail("run", err)
	}
	trusted := p.bools["trusted"]
	if trusted {
		a.trustedNotice()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	signal.Ignore(syscall.SIGPIPE)

	res, err := a.resolver(resolverOpts{target: target, locked: p.bools["locked"], offline: p.bools["offline"], registry: p.str("registry"), credentials: p.vals["credential"]})
	if err != nil {
		return a.fail("run", err)
	}
	if p.bools["locked"] {
		if err := res.Verify(ctx, []string{target}); err != nil {
			return a.fail("run", err)
		}
	}
	eng := a.engine()
	copts := openflange.CompileOptions{Params: params, CoerceParams: true, Grants: grants, Trusted: trusted, Batch: batchSelf, NodeBatch: batchNodes}
	// The first compile only learns the target's ports: which optional ones
	// stay disconnected follows from the bindings, and checks that depend on
	// connections (std:partition and p3 with partitions=3) run in the
	// second, real compile.
	discover := copts
	discover.PortsOnly = true
	plan, err := eng.Compile(ctx, target, discover)
	if err != nil {
		return a.fail("run", err)
	}

	// bindings
	bind, msg := bindPorts(plan, ins, outs, false)
	if msg != "" {
		return u.usageError("run", "%s", msg)
	}
	inBind, outBind := bind.in, bind.out
	copts.DisabledOutputs, copts.DisconnectedInputs = bind.disabledOut, bind.disconnectedIn
	if plan, err = eng.Compile(ctx, target, copts); err != nil {
		return a.fail("run", cliUnconnectedHints(err, plan, bind))
	}
	for _, w := range plan.Warnings {
		if !u.quiet {
			u.printOne(w, "warning")
		}
	}

	ropts := runner.Options{Inputs: map[string]stream.Reader{}, Outputs: map[string]stream.Writer{}}
	var closers []io.Closer
	defer func() {
		for _, c := range closers {
			c.Close()
		}
	}()
	for name, path := range inBind {
		port := plan.Input(name)
		if path == "-" {
			if isTTY(os.Stdin) {
				u.infof("%s reading input %q from the terminal; finish with Ctrl-D\n", u.c(cDim, "note:"), name)
			}
			ropts.Inputs[name] = &stdinReader{dec: stream.NewDecoder(port.MediaType, os.Stdin)}
			continue
		}
		f, err := os.Open(path)
		if err != nil {
			return u.usageError("run", "--input %s: cannot open %s: %s", name, path, osReason(err))
		}
		closers = append(closers, f)
		ropts.Inputs[name] = stream.NewDecoder(port.MediaType, f)
	}
	var outFiles []*os.File
	stdoutBound := false
	for name, path := range outBind {
		port := plan.Output(name)
		if !port.Enabled {
			continue
		}
		if path == "-" {
			stdoutBound = true
			ropts.Outputs[name] = stream.NewEncoder(port.MediaType, pipeWriter{os.Stdout})
			continue
		}
		// missing parent directories are created: `--output records=out/2026/a.ndjson`
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return u.usageError("run", "--output %s: cannot create the directory of %s: %s", name, path, osReason(err))
		}
		f, err := os.Create(path)
		if err != nil {
			return u.usageError("run", "--output %s: cannot create %s: %s", name, path, osReason(err))
		}
		outFiles = append(outFiles, f)
		ropts.Outputs[name] = stream.NewEncoder(port.MediaType, f)
	}

	// std:stdin / std:stdout nodes cannot share the standard streams with
	// port bindings (std 5.7)
	conflict := ""
	plan.Walk(func(path string, n *pipeline.Node) {
		if n.Manifest == nil {
			return
		}
		switch name := n.Manifest.Implementation.Name; {
		case name == "std:stdin" && bind.stdinUsers > 0, name == "std:stdout" && stdoutBound:
			conflict = fmt.Sprintf("node %q uses %s, but the same standard stream is bound to a port of the target", path, name)
		}
	})
	if conflict != "" {
		return a.fail("run", errs.New(errs.Unsupported, "%s", conflict).WithHint("bind the port to a file with --input/--output name=path"))
	}

	// diagnostics and live status
	live := u.errTTY && !u.quiet && !u.jsonOut && !(stdoutBound && u.outTTY)
	var mu sync.Mutex
	statusShown := false
	clearStatus := func() {
		if statusShown {
			fmt.Fprint(u.err, "\r\x1b[K")
			statusShown = false
		}
	}
	ropts.Diagnostics = func(d adapter.Diagnostic) {
		switch d.Level {
		case "debug":
			if !u.verbose {
				return
			}
		case "info":
			if u.quiet {
				return
			}
		case "warn":
			if u.quiet {
				return
			}
		}
		mu.Lock()
		defer mu.Unlock()
		clearStatus()
		prefix := d.Level
		if d.Node != "" {
			prefix = d.Node + " " + d.Level
		}
		col := cDim
		if d.Level == "warn" {
			col = cYellow
		} else if d.Level == "error" {
			col = cRed
		}
		u.errf("%s %s\n", u.c(col, "["+prefix+"]"), d.Message)
	}
	if live {
		var lastOut int64
		var lastAt time.Duration
		ropts.ProgressInterval = 120 * time.Millisecond
		ropts.Progress = func(s runner.Snapshot) {
			mu.Lock()
			defer mu.Unlock()
			if s.Final {
				clearStatus()
				return
			}
			var parts []string
			var total int64
			for _, n := range s.Nodes {
				if strings.Contains(n.ID, "/") {
					continue
				}
				mark := "·"
				switch n.State {
				case runner.Running:
					mark = "▸"
				case runner.Completed:
					mark = "✓"
				case runner.Failed:
					mark = "✗"
				}
				parts = append(parts, fmt.Sprintf("%s %s %s→%s", mark, n.ID, human(n.RecordsIn), human(n.RecordsOut)))
				total += n.RecordsOut
			}
			rate := ""
			if dt := s.Elapsed - lastAt; dt > 0 && lastAt > 0 {
				rate = fmt.Sprintf("  %s rec/s", human(int64(float64(total-lastOut)/dt.Seconds())))
			}
			lastOut, lastAt = total, s.Elapsed
			line := fmt.Sprintf("%s  %s%s", s.Elapsed.Round(100*time.Millisecond), strings.Join(parts, "  "), rate)
			fmt.Fprint(u.err, "\r\x1b[K"+clipLine(line, termWidth()-1))
			statusShown = true
		}
	}

	// a second interrupt ends the process immediately
	go func() {
		<-ctx.Done()
		stop()
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		os.Exit(130)
	}()

	rep, runErr := eng.Run(ctx, plan, ropts)
	mu.Lock()
	clearStatus()
	mu.Unlock()
	for _, f := range outFiles {
		if err := f.Close(); err != nil && runErr == nil {
			runErr = errs.New(errs.Runtime, "cannot finish writing %s: %s", f.Name(), osReason(err))
			rep.State = runner.Failed
		}
	}

	if u.verbose && !u.quiet && !u.jsonOut {
		ids := make([]string, 0, len(rep.Nodes))
		for id := range rep.Nodes {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			n := rep.Nodes[id]
			u.errf("  %-24s %-9s %6dms  in %s  out %s\n", id, n.State, n.DurationMs, portCounts(n.Ports.Inputs), portCounts(n.Ports.Outputs))
			if b := n.Batch; b != nil {
				u.errf("  %-24s %s\n", "", batchSummary(b))
			}
		}
	}
	if runErr != nil && rep.State != runner.Cancelled && !u.jsonOut {
		u.printDiagnostics(errs.Flatten(runErr, errs.Runtime), "error")
	}
	if path := p.str("report"); path != "" && path != "-" {
		os.MkdirAll(filepath.Dir(path), 0o755) // a failure shows in Create
		f, err := os.Create(path)
		if err != nil {
			u.errf("%s cannot write the report to %s: %s\n", u.c(cBold+cRed, "error:"), path, osReason(err))
		} else {
			u.printJSON(f, rep)
			f.Close()
		}
	}
	if p.str("report") == "-" || u.jsonOut {
		u.printJSON(u.err, rep)
	} else if !u.quiet {
		u.errf("%s\n", runSummary(u, plan, rep))
	}
	if rep.State == runner.Completed {
		return 0
	}
	return 1
}

// soleUnbound returns the port that gets the standard stream by default.
func soleUnbound(ports []*pipeline.ExternalPort, bound map[string]string) string {
	if len(ports) == 1 {
		if _, ok := bound[ports[0].Name]; !ok {
			return ports[0].Name
		}
		return ""
	}
	if len(bound) > 0 {
		return ""
	}
	name := ""
	for _, p := range ports {
		if p.Required {
			if name != "" {
				return ""
			}
			name = p.Name
		}
	}
	return name
}

func runSummary(u *ui, plan *pipeline.Plan, rep *runner.Report) string {
	var outs []string
	for _, e := range plan.Outputs {
		if pr := rep.Outputs[e.Name]; pr != nil && e.Enabled {
			outs = append(outs, fmt.Sprintf("%s: %d %s", e.Name, pr.Records, unitFor(e.Kind, pr.Records)))
		}
	}
	state := string(rep.State)
	switch rep.State {
	case runner.Completed:
		state = u.c(cBold+cGreen, u.sym("✓ completed", "completed"))
	case runner.Failed:
		state = u.c(cBold+cRed, u.sym("✗ failed", "failed"))
	case runner.Cancelled:
		state = u.c(cBold+cYellow, "cancelled")
	}
	s := fmt.Sprintf("%s in %s", state, fmtDuration(rep.Duration))
	if len(outs) > 0 {
		s += " — " + strings.Join(outs, ", ")
	}
	if rep.PartialOutput {
		s += " (partial output was written)"
	}
	return s
}

// batchSummary is the one-line form of a node's batch statistics shown with
// --verbose, e.g. "batch: 40 batches, avg 250 items (max 256); 38 full, 1 wait, 1 eof; high water 512".
func batchSummary(b *runner.BatchReport) string {
	if b.Batches == 0 {
		return "batch: no batches"
	}
	return fmt.Sprintf("batch: %d %s, avg %s items (max %d); %d full, %d wait, %d eof; high water %d",
		b.Batches, plural(b.Batches, "batch", "batches"), strconv.FormatFloat(b.AvgBatchItems, 'f', -1, 64), b.MaxBatchItems,
		b.MaxFlushes, b.WaitFlushes, b.EOFFlushes, b.HighWaterItems)
}

func unitFor(k stream.Kind, n int64) string {
	switch k {
	case stream.Text, stream.Binary:
		return plural(int(n), "chunk", "chunks")
	case stream.Windows:
		return plural(int(n), "window", "windows")
	}
	return plural(int(n), "record", "records")
}

func fmtDuration(d time.Duration) string {
	switch {
	case d < time.Millisecond:
		return d.Round(time.Microsecond).String()
	case d < time.Second:
		return d.Round(time.Millisecond).String()
	}
	return d.Round(10 * time.Millisecond).String()
}

func portCounts(m map[string]*runner.PortReport) string {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	var parts []string
	for _, n := range names {
		if m[n].State == runner.PortDisconnected {
			parts = append(parts, n+"=off")
		} else {
			parts = append(parts, fmt.Sprintf("%s=%d", n, m[n].Records))
		}
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, ",")
}

func human(n int64) string {
	switch {
	case n >= 10_000_000:
		return fmt.Sprintf("%dM", n/1_000_000)
	case n >= 1_000_000:
		return fmt.Sprintf("%.1fM", float64(n)/1e6)
	case n >= 10_000:
		return fmt.Sprintf("%dk", n/1000)
	case n >= 1000:
		return fmt.Sprintf("%.1fk", float64(n)/1e3)
	}
	return fmt.Sprintf("%d", n)
}

// clipLine cuts s to n terminal columns (the status line must never wrap).
func clipLine(s string, n int) string {
	r := []rune(s)
	if len(r) > n && n > 1 {
		return string(r[:n-1]) + "…"
	}
	return s
}

func osReason(err error) string {
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe.Err.Error()
	}
	return err.Error()
}

func portList(ports []*pipeline.ExternalPort) []string {
	var out []string
	for _, p := range ports {
		out = append(out, p.Name)
	}
	return out
}

func suggest(name string, candidates []string) string {
	if n := errs.Nearest(name, candidates); n != "" {
		return fmt.Sprintf(" — did you mean %q?", n)
	}
	if len(candidates) == 0 {
		return ""
	}
	return " (available: " + strings.Join(candidates, ", ") + ")"
}

// portBinding is the outcome of matching --input and --output to the
// external ports of a target (cli/v0.1 9.1), shared by run and validate.
type portBinding struct {
	in, out map[string]string // port → path or "-"
	// optional ports left unbound: run disconnected
	disabledOut, disconnectedIn []string
	stdinUsers                  int
	// the external outputs of the ports-only plan, to map node errors back
	outputs []*pipeline.ExternalPort
}

// bindPorts applies the bindings and the defaults: a sole input reads stdin
// and a sole output writes stdout; as a convenience beyond the CLI
// specification, "sole" also covers the only *required* port when no port
// of that direction was bound explicitly (its optional siblings stay
// disconnected). An unbound optional port is disconnected. An unbound
// required port is a usage error for run; for validate (assumeRequired) it
// counts as bound, because run would demand a binding for it, not refuse
// the target. msg is a usage error, or "".
func bindPorts(plan *pipeline.Plan, ins, outs [][2]string, assumeRequired bool) (b *portBinding, msg string) {
	b = &portBinding{in: map[string]string{}, out: map[string]string{}, outputs: plan.Outputs}
	for _, kv := range ins {
		if plan.Input(kv[0]) == nil {
			return nil, fmt.Sprintf("--input %s: the target has no input %q%s", kv[0], kv[0], suggest(kv[0], portList(plan.Inputs)))
		}
		b.in[kv[0]] = kv[1]
	}
	for _, kv := range outs {
		if plan.Output(kv[0]) == nil {
			return nil, fmt.Sprintf("--output %s: the target has no output %q%s", kv[0], kv[0], suggest(kv[0], portList(plan.Outputs)))
		}
		b.out[kv[0]] = kv[1]
	}
	if name := soleUnbound(plan.Inputs, b.in); name != "" {
		b.in[name] = "-"
	}
	if name := soleUnbound(plan.Outputs, b.out); name != "" {
		b.out[name] = "-"
	}
	var missing []string
	stdinUsers, stdoutUsers := 0, 0
	for _, e := range plan.Inputs {
		v, ok := b.in[e.Name]
		switch {
		case !ok && e.Required && !assumeRequired:
			missing = append(missing, fmt.Sprintf("--input %s=<path|->", e.Name))
		case !ok && !e.Required:
			b.disconnectedIn = append(b.disconnectedIn, e.Name)
		case ok && v == "-":
			stdinUsers++
		}
	}
	for _, e := range plan.Outputs {
		v, ok := b.out[e.Name]
		switch {
		case !ok && e.Required && !assumeRequired:
			missing = append(missing, fmt.Sprintf("--output %s=<path|->", e.Name))
		case !ok && !e.Required:
			b.disabledOut = append(b.disabledOut, e.Name)
		case ok && v == "-":
			stdoutUsers++
		}
	}
	if len(missing) > 0 {
		return nil, "the target has several ports, so each required one must be bound: add " + strings.Join(missing, " ")
	}
	b.stdinUsers = stdinUsers
	if stdinUsers > 1 {
		return nil, "only one input can read from stdin (-)"
	}
	if stdoutUsers > 1 {
		return nil, "only one output can write to stdout (-)"
	}
	return b, ""
}

// unboundOutput returns the external output, left unbound on the command
// line, through which the node port of e leaves the target ("" if none).
func (b *portBinding) unboundOutput(e *errs.Error) string {
	if b == nil || e.Code != errs.Unconnected {
		return ""
	}
	return b.outputOf(e, b.disabledOut)
}

// boundOutput returns the external output, bound on the command line,
// through which the node port of e leaves the target ("" if none).
func (b *portBinding) boundOutput(e *errs.Error) string {
	if b == nil {
		return ""
	}
	var names []string
	for name := range b.out {
		names = append(names, name)
	}
	sort.Strings(names)
	return b.outputOf(e, names)
}

func (b *portBinding) outputOf(e *errs.Error, candidates []string) string {
	if e.Port == "" {
		return ""
	}
	for _, name := range candidates {
		for _, o := range b.outputs {
			if o.Name != name {
				continue
			}
			if o.From == nil {
				// a single pipe: its outputs are the node's ports
				if name == e.Port {
					return name
				}
				continue
			}
			if o.From.Port == e.Port && (e.Node == o.From.Node || strings.HasSuffix(e.Node, "/"+o.From.Node)) {
				return name
			}
		}
	}
	return ""
}

// cliUnconnectedHints replaces the pipeline-file hint of an E_UNCONNECTED
// about an output that is unbound on the command line with the fix on the
// command line.
func cliUnconnectedHints(err error, _ *pipeline.Plan, b *portBinding) error {
	list := errs.Flatten(err, errs.Runtime)
	changed := false
	for _, e := range list {
		if name := b.unboundOutput(e); name != "" {
			e.Hint = fmt.Sprintf("bind it on the command line: `--output %s=<path>`, `--output %s=-` for stdout, or `--output %s=/dev/null` to discard it", name, name, name)
			changed = true
		} else if name := b.boundOutput(e); name != "" && e.Code == errs.Param {
			e.Hint = fmt.Sprintf("remove `--output %s=…`: this output receives nothing with these parameters", name)
			changed = true
		}
	}
	if !changed {
		return err
	}
	return list
}
