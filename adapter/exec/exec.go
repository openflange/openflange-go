// Package exec is the subprocess adapter: it runs `executable`
// implementations, and `script` implementations in r / python / node (sugar
// for an executable with the conventional interpreter), under the OpenFlange
// CLI protocol (openflange.org/cli/v0.1).
//
// The simple protocol is implemented here: one input on stdin, one output on
// stdout, stderr as diagnostics, exit status as outcome, parameters in
// OPENFLANGE_PARAM_* and in the 0600 JSON file named by OPENFLANGE_CONFIG.
// Additional ports use a transport that is pluggable through Adapter.Extra
// (see ExtraPorts); the default, Endpoints, is the baseline: authenticated
// HTTP endpoints on 127.0.0.1 from which the executable GETs additional
// inputs and to which it POSTs additional outputs. With Extra set to nil, a
// node with enabled additional ports is rejected before execution with
// E_UNSUPPORTED.
//
// A subprocess is NOT a sandbox. Declared permissions are checked against the
// consumer's grants before the process starts (the planner refuses a node
// without the `subprocess` grant), the environment is minimal, and no shell
// is involved, but the operating system does not restrict what the program
// does.
package exec

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	osexec "os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

// ConfigSpec is the spec identifier written into the config file.
const ConfigSpec = "openflange.org/cli/v0.1"

// DefaultGrace is the time between SIGTERM and SIGKILL on cancellation.
const DefaultGrace = 5 * time.Second

// Adapter runs nodes as subprocesses.
type Adapter struct {
	// MaxBatchFileBytes bounds the output of one batch with file delivery
	// (default DefaultMaxBatchFileBytes); more is E_RESOURCE.
	MaxBatchFileBytes int64
	// Grace is the SIGTERM → SIGKILL delay (default DefaultGrace).
	Grace time.Duration
	// Extra provides the transport for ports beyond stdin/stdout. Nil means
	// multi-port executables are reported as E_UNSUPPORTED.
	Extra ExtraPorts
	// LookPath finds interpreters and bare commands (default exec.LookPath).
	LookPath func(file string) (string, error)
	// Environ returns the runner's environment (default os.Environ); only the
	// allow-listed and granted variables are passed on.
	Environ func() []string
}

// New returns the adapter with defaults: additional ports are served by the
// authenticated loopback HTTP transport (NewEndpoints).
func New() *Adapter { return &Adapter{Extra: NewEndpoints()} }

// PortConfig is one port entry of the config file.
type PortConfig struct {
	Enabled   bool   `json:"enabled"`
	Transport string `json:"transport,omitempty"` // stdin | stdout | http
	URL       string `json:"url,omitempty"`
	MediaType string `json:"mediaType,omitempty"`
}

// Config is the JSON document a subprocess finds at $OPENFLANGE_CONFIG.
type Config struct {
	Spec string `json:"spec"`
	Pipe struct {
		ID      string `json:"id"`
		Version string `json:"version"`
	} `json:"pipe"`
	Parameters map[string]any        `json:"parameters"`
	Inputs     map[string]PortConfig `json:"inputs"`
	Outputs    map[string]PortConfig `json:"outputs"`
	Token      string                `json:"token,omitempty"`
	Batch      *BatchConfig          `json:"batch,omitempty"` // batch mode (batchio.go)
	Usage      *UsageConfig          `json:"usage,omitempty"` // usage reporting (cli/v0.1 5.3)
}

// UsageConfig is the `usage` member of the config document: the endpoint to
// which the executable may POST usage counters with the bearer token.
type UsageConfig struct {
	URL string `json:"url"`
}

// UsageSession is an optional interface of an ExtraSession that also
// receives usage counters (cli/v0.1 section 5.3). UsageURL returns the
// loopback URL to announce as `usage.url`, or "" when it offers none.
// Counters go to the node's report through adapter.IO.ReportUsage.
type UsageSession interface {
	UsageURL() string
}

// ExtraPorts is the extension point for ports that are not bound to
// stdin/stdout. The baseline transport is HTTP on 127.0.0.1: the executable
// GETs additional inputs and POSTs additional outputs with a bearer token.
//
// Start is called before the process is started, with the names of the
// enabled extra input and output ports. The implementation owns the endpoint
// lifecycle: it must be listening when Start returns, pump io.In(port) to
// attached readers and attached writers into io.Out(port).
type ExtraPorts interface {
	Start(ctx context.Context, n *adapter.Node, io *adapter.IO, inputs, outputs []string) (ExtraSession, error)
}

// ExtraSession is one node execution's set of extra endpoints.
type ExtraSession interface {
	// Port returns the config entry (transport, url) for an extra port.
	Port(name string) PortConfig
	// Token is the opaque credential scoped to this execution. It is only
	// ever written to the 0600 config file.
	Token() string
	// Finish is called after the process exited (procErr is nil for exit 0).
	// It completes the streams (an enabled output that was never attached is
	// an empty completed stream after a clean exit) and returns the first
	// transport error.
	Finish(ctx context.Context, procErr error) error
	// Close releases the endpoints. It is always called, after Finish.
	Close() error
}

// Name implements adapter.Adapter.
func (a *Adapter) Name() string { return "exec" }

// Supports implements adapter.Adapter.
func (a *Adapter) Supports(impl *manifest.Implementation) bool {
	if impl.Type == manifest.ImplExecutable {
		return true
	}
	if impl.Type == manifest.ImplScript {
		_, ok := manifest.ScriptInterpreters[impl.Language]
		return ok
	}
	return false
}

// Location implements adapter.Adapter.
func (a *Adapter) Location(*manifest.Implementation) adapter.Location { return adapter.Subprocess }

func (a *Adapter) lookPath(file string) (string, error) {
	if a.LookPath != nil {
		return a.LookPath(file)
	}
	return osexec.LookPath(file)
}

// Capabilities implements adapter.Adapter: the interpreters are probed on
// PATH so that `openflange version --capabilities` is truthful.
func (a *Adapter) Capabilities() []adapter.Capability {
	caps := []adapter.Capability{{Adapter: "exec", Type: manifest.ImplExecutable, Location: adapter.Subprocess, Available: true, Batch: true,
		Detail: "CLI protocol: stdin/stdout" + map[bool]string{true: " + additional ports over authenticated loopback HTTP", false: " (single input, single output; additional ports not available)"}[a.Extra != nil] + "; batch mode (delivery lines and file)"}}
	langs := make([]string, 0, len(manifest.ScriptInterpreters))
	for l := range manifest.ScriptInterpreters {
		langs = append(langs, l)
	}
	sort.Strings(langs)
	for _, l := range langs {
		argv := manifest.ScriptInterpreters[l]
		c := adapter.Capability{Adapter: "exec", Type: manifest.ImplScript, Language: l, Location: adapter.Subprocess, Batch: true}
		if p, err := a.lookPath(argv[0]); err == nil {
			c.Available, c.Detail = true, p
		} else {
			c.Detail = argv[0] + " not found on PATH"
		}
		caps = append(caps, c)
	}
	return caps
}

type prepared struct {
	argv                  []string
	perBatch, perBatchOut bool   // batch mode: one process per batch; its output goes to {batch.output}
	stdin                 string // input port bound to stdin ("" = none)
	stdout                string // output port bound to stdout ("" = none)
	extraIn               []string
	extraOut              []string
}

// Check resolves the command, verifies that the program or interpreter
// exists (before anything is executed) and maps ports to transports.
func (a *Adapter) Check(ctx context.Context, n *adapter.Node) error {
	m := n.Manifest
	im := m.Implementation
	p := &prepared{}
	if !n.Grants.Subprocess {
		return errs.New(errs.Permission, "pipe %q runs a subprocess, which was not granted", m.ID).
			WithHint("grant it with `--grant subprocess` (or `grants: {subprocess: true}` on the node), or run with `--trusted`")
	}
	switch im.Type {
	case manifest.ImplScript:
		interp := manifest.ScriptInterpreters[im.Language]
		bin, err := a.lookPath(interp[0])
		if err != nil {
			return errs.New(errs.Unsupported, "pipe %q needs the %s interpreter `%s`, which was not found on PATH", m.ID, im.Language, interp[0]).
				WithHint("install %s or run on a machine that has it; `openflange version --capabilities` shows what is available", interp[0])
		}
		script, err := m.ResolvePath(im.Path)
		if err != nil {
			return err
		}
		if _, err := os.Stat(script); err != nil {
			return errs.New(errs.Manifest, "script %q does not exist", im.Path)
		}
		p.argv = append(append([]string{bin}, interp[1:]...), script)
	case manifest.ImplExecutable:
		if len(im.Command) == 0 {
			return errs.New(errs.Manifest, "executable implementation has no command")
		}
		argv0 := im.Command[0]
		switch {
		case manifest.IsRelativeCommand(argv0):
			abs, err := m.ResolvePath(argv0)
			if err != nil {
				return err
			}
			st, err := os.Stat(abs)
			if err != nil || st.IsDir() {
				return errs.New(errs.Manifest, "command %q does not exist (resolved to %s)", argv0, abs)
			}
			if st.Mode()&0o111 == 0 {
				return errs.New(errs.Unsupported, "command %q is not executable", argv0).WithHint("run `chmod +x %s`", abs)
			}
			argv0 = abs
		case filepath.IsAbs(argv0):
			if _, err := os.Stat(argv0); err != nil {
				return errs.New(errs.Unsupported, "command %q does not exist on this machine", argv0)
			}
		default:
			bin, err := a.lookPath(argv0)
			if err != nil {
				return errs.New(errs.Unsupported, "pipe %q needs the program `%s`, which was not found on PATH", m.ID, argv0).
					WithHint("install `%s`; `openflange version --capabilities` shows which interpreters are available", argv0)
			}
			argv0 = bin
		}
		p.argv = append([]string{argv0}, im.Command[1:]...)
	default:
		return errs.New(errs.Unsupported, "the exec adapter does not handle implementation type %q", im.Type)
	}
	p.stdin, p.stdout = im.Stdin, im.Stdout
	// An executable with several ports and no `stdin`/`stdout` binds none of
	// them to that standard stream; an interpreter script (pipe specification
	// 8.3) binds its first-declared input and output.
	script := im.Type == manifest.ImplScript
	if p.stdin == "" && (len(m.Inputs) == 1 || (script && len(m.Inputs) > 1)) {
		p.stdin = m.InputOrder[0]
	}
	if p.stdout == "" && (len(m.Outputs) == 1 || (script && len(m.Outputs) > 1)) {
		p.stdout = m.OutputOrder[0]
	}
	if p.stdin != "" && m.Inputs[p.stdin].Variadic && n.Inputs[p.stdin].Producers > 1 {
		return errs.New(errs.Unsupported, "a variadic input cannot be bound to stdin with several producers").
			WithHint("combine the producers with `std:merge` first")
	}
	for _, name := range m.InputOrder {
		if name != p.stdin && n.Inputs[name].Enabled {
			p.extraIn = append(p.extraIn, name)
		}
	}
	for _, name := range m.OutputOrder {
		if name != p.stdout && n.Outputs[name].Enabled {
			p.extraOut = append(p.extraOut, name)
		}
	}
	if a.Extra == nil && (len(p.extraIn) > 0 || len(p.extraOut) > 0) {
		return errs.New(errs.Unsupported,
			"pipe %q uses ports beyond stdin/stdout (%s); the multi-port CLI endpoint transport is not available in this runner yet",
			m.ID, strings.Join(append(append([]string{}, p.extraIn...), p.extraOut...), ", ")).
			WithHint("only one input (stdin) and one output (stdout) can be connected; leave optional extra ports unconnected")
	}
	if err := batchCheck(n, p, im.Command); err != nil {
		return err
	}
	n.Prepared = p
	return nil
}

// EnvName converts a parameter name to its OPENFLANGE_PARAM_ suffix:
// preserveFirst → PRESERVE_FIRST.
func EnvName(param string) string {
	var b strings.Builder
	rs := []rune(param)
	for i, r := range rs {
		if unicode.IsUpper(r) && i > 0 && (unicode.IsLower(rs[i-1]) || unicode.IsDigit(rs[i-1]) ||
			(i+1 < len(rs) && unicode.IsLower(rs[i+1]) && rs[i-1] != '_')) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToUpper(r))
	}
	return b.String()
}

var baseEnv = []string{"PATH", "HOME", "LANG", "TMPDIR"}

// environment builds the minimal process environment: PATH, HOME, LANG,
// TMPDIR, the declared-and-granted `environment` names, the manifest's
// literal `env`, the granted secrets, the parameters and the config path.
func (a *Adapter) environment(n *adapter.Node, configPath string) ([]string, error) {
	src := os.Environ
	if a.Environ != nil {
		src = a.Environ
	}
	ambient := map[string]string{}
	for _, kv := range src() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			ambient[k] = v
		}
	}
	env := map[string]string{}
	for _, k := range baseEnv {
		if v, ok := ambient[k]; ok {
			env[k] = v
		}
	}
	for _, k := range n.Manifest.Permissions.Environment {
		if k == manifest.Wildcard || !manifest.NameAllowed(n.Grants.Environment, k) {
			continue
		}
		if v, ok := ambient[k]; ok {
			env[k] = v
		}
	}
	for k, v := range n.Manifest.Implementation.Env {
		env[k] = v
	}
	for k, v := range n.Secrets {
		env[k] = v
	}
	for name, v := range n.Params {
		var s string
		if str, ok := v.(string); ok {
			s = str
		} else {
			b, err := json.Marshal(v)
			if err != nil {
				return nil, errs.New(errs.Param, "parameter %q cannot be encoded as JSON", name)
			}
			s = string(b)
		}
		env["OPENFLANGE_PARAM_"+EnvName(name)] = s
	}
	env["OPENFLANGE_CONFIG"] = configPath
	out := make([]string, 0, len(env))
	for k, v := range env {
		if strings.ContainsRune(k, '=') || strings.ContainsRune(k, 0) || strings.ContainsRune(v, 0) {
			return nil, errs.New(errs.Param, "environment entry %q is not representable", k)
		}
		out = append(out, k+"="+v)
	}
	sort.Strings(out)
	return out, nil
}

func newToken() string {
	var b [24]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// tailBuffer keeps the last max bytes written.
type tailBuffer struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func (t *tailBuffer) add(line []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, line...)
	t.buf = append(t.buf, '\n')
	if len(t.buf) > t.max {
		t.buf = t.buf[len(t.buf)-t.max:]
	}
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(string(t.buf))
}

// Run implements adapter.Adapter.
func (a *Adapter) Run(ctx context.Context, n *adapter.Node, nio *adapter.IO) (err error) {
	p, ok := n.Prepared.(*prepared)
	if !ok {
		if err := a.Check(ctx, n); err != nil {
			return err
		}
		p = n.Prepared.(*prepared)
	}
	m := n.Manifest
	grace := a.Grace
	if grace <= 0 {
		grace = DefaultGrace
	}

	// private directory for the config file (0700) — removed on return
	dir, derr := os.MkdirTemp("", "openflange-node-")
	if derr != nil {
		return errs.New(errs.Runtime, "cannot create a temporary directory for the node configuration in %q", os.TempDir()).
			WithHint("set TMPDIR to an existing, writable directory")
	}
	defer os.RemoveAll(dir)

	// The endpoint session carries the additional ports and the usage
	// endpoint. A pipe with only stdin/stdout gets one (a loopback listener)
	// only if its manifest asks for usage reporting: plain pipes pay nothing.
	var session ExtraSession
	multi := len(p.extraIn) > 0 || len(p.extraOut) > 0
	if multi || (m.Implementation.Usage && a.Extra != nil) {
		if a.Extra == nil {
			return errs.New(errs.Unsupported, "multi-port executables are not supported by this runner")
		}
		session, err = a.Extra.Start(ctx, n, nio, p.extraIn, p.extraOut)
		if err != nil {
			return err
		}
		defer session.Close()
	}

	cfg := Config{Spec: ConfigSpec, Parameters: map[string]any(n.Params), Inputs: map[string]PortConfig{}, Outputs: map[string]PortConfig{}}
	if cfg.Parameters == nil {
		cfg.Parameters = map[string]any{}
	}
	cfg.Pipe.ID, cfg.Pipe.Version = m.ID, m.Version
	var files *batchFiles // batch mode with file delivery (batchio.go)
	if b := n.Batch; b != nil {
		cfg.Batch = &BatchConfig{MaxItems: b.MaxItems, MaxWaitMs: b.MaxWaitMs, Delivery: manifest.DeliveryLines}
		if b.File() {
			if files, err = newBatchFiles(dir, a.MaxBatchFileBytes); err != nil {
				return err
			}
			defer files.close()
			cfg.Batch.Delivery, cfg.Batch.Dir = manifest.DeliveryFile, files.dir
			nio.Logf("debug", "batch files are kept in %s", files.dir)
		}
	}
	for name, info := range n.Inputs {
		pc := PortConfig{Enabled: info.Enabled}
		if info.Enabled {
			pc.MediaType = orDefault(info.MediaType, m.Inputs[name].Media()[0])
			if name == p.stdin {
				pc.Transport = "stdin"
			} else if session != nil {
				sp := session.Port(name)
				pc.Transport, pc.URL = sp.Transport, sp.URL
			}
		}
		cfg.Inputs[name] = pc
	}
	for name, info := range n.Outputs {
		pc := PortConfig{Enabled: info.Enabled}
		if info.Enabled {
			pc.MediaType = orDefault(info.MediaType, m.Outputs[name].Media()[0])
			if name == p.stdout {
				pc.Transport = "stdout"
			} else if session != nil {
				sp := session.Port(name)
				pc.Transport, pc.URL = sp.Transport, sp.URL
			}
		}
		cfg.Outputs[name] = pc
	}
	if session != nil {
		cfg.Token = session.Token()
		if us, ok := session.(UsageSession); ok {
			if u := us.UsageURL(); u != "" {
				cfg.Usage = &UsageConfig{URL: u}
			}
		}
	} else {
		cfg.Token = newToken()
	}
	cfgBytes, jerr := json.Marshal(cfg)
	if jerr != nil {
		return errs.New(errs.Param, "node configuration cannot be encoded as JSON")
	}
	cfgPath := filepath.Join(dir, "config.json")
	if werr := os.WriteFile(cfgPath, cfgBytes, 0o600); werr != nil {
		return errs.New(errs.Runtime, "cannot write the node configuration file")
	}
	env, eerr := a.environment(n, cfgPath)
	if eerr != nil {
		return eerr
	}

	if p.perBatch { // one process per batch (batchio.go)
		return a.runPerBatch(ctx, n, nio, p, env, files, grace)
	}
	var bt *batchTransport // batch mode: request/answer framing (batchio.go)
	if n.Batch != nil {
		bt = newBatchTransport(n, p, nio, files)
	}

	argv := p.argv
	if files != nil {
		argv = manifest.ExpandBatchCommand(argv, "", "") // `{{` is a literal brace with file delivery
	}
	cmd := osexec.Command(argv[0], argv[1:]...)
	cmd.Env = env
	if m.Dir != "" {
		cmd.Dir = m.Dir
	}
	setProcAttr(cmd)

	useStdin := p.stdin != "" && nio.Connected(p.stdin)
	useStdout := p.stdout != "" && nio.Enabled(p.stdout)
	var stdin io.WriteCloser
	if useStdin {
		if stdin, err = cmd.StdinPipe(); err != nil {
			return errs.New(errs.Runtime, "cannot create stdin pipe")
		}
	}
	stdout, perr := cmd.StdoutPipe()
	if perr != nil {
		return errs.New(errs.Runtime, "cannot create stdout pipe")
	}
	stderr, perr := cmd.StderrPipe()
	if perr != nil {
		return errs.New(errs.Runtime, "cannot create stderr pipe")
	}
	if serr := cmd.Start(); serr != nil {
		return errs.New(errs.Runtime, "cannot start %s: %s", filepath.Base(p.argv[0]), startErr(serr))
	}
	nio.Logf("debug", "started %s (pid %d); subprocesses are not sandboxed", filepath.Base(p.argv[0]), cmd.Process.Pid)

	// cancellation: SIGTERM to the process group, SIGKILL after the grace period
	procCtx, procDone := context.WithCancel(ctx)
	defer procDone()
	exited := make(chan struct{})
	var killWG sync.WaitGroup
	killWG.Add(1)
	go func() {
		defer killWG.Done()
		select {
		case <-exited:
			return
		case <-procCtx.Done():
		}
		select {
		case <-exited: // already reaped: never signal a stale process group
			return
		default:
		}
		terminate(cmd)
		t := time.NewTimer(grace)
		defer t.Stop()
		select {
		case <-exited:
		case <-t.C:
			kill(cmd)
		}
	}()

	var wg sync.WaitGroup
	tail := &tailBuffer{max: 4096}
	wg.Add(1)
	go func() { // stderr → diagnostics
		defer wg.Done()
		br := bufio.NewReaderSize(stderr, 8192)
		for {
			line, isPrefix, rerr := br.ReadLine()
			if len(line) > 0 {
				l := bytes.ToValidUTF8(line, []byte("\uFFFD"))
				tail.add(l)
				nio.Logf("info", "%s", l)
			}
			for isPrefix && rerr == nil { // drop the rest of an over-long line
				_, isPrefix, rerr = br.ReadLine()
			}
			if rerr != nil {
				return
			}
		}
	}()

	var inErr error
	var inWG sync.WaitGroup
	if useStdin {
		inWG.Add(1)
		go func() { // input stream → stdin
			defer inWG.Done()
			defer stdin.Close()
			enc := stream.NewEncoder(orDefault(n.Inputs[p.stdin].MediaType, m.Inputs[p.stdin].Media()[0]), stdin)
			in := nio.In(p.stdin)
			if bt != nil {
				if ferr := bt.feed(procCtx, nio.BatchIn(n), stdin); ferr != nil && procCtx.Err() == nil {
					inErr = ferr
					procDone()
				}
				return
			}
			for {
				b, rerr := in.Read(procCtx)
				if rerr != nil {
					if rerr != io.EOF && procCtx.Err() == nil {
						inErr = rerr
						procDone()
					}
					return
				}
				if werr := enc.Write(procCtx, b); werr != nil {
					return // the process closed stdin or exited; its exit status decides
				}
			}
		}()
	}

	// stdout → output stream (on this goroutine)
	var outErr error
	if bt != nil {
		var out stream.Writer
		if useStdout {
			out = nio.Out(p.stdout)
		}
		if rerr := bt.drain(procCtx, stdout, out); rerr != nil && procCtx.Err() == nil {
			outErr = rerr
			procDone()
		}
	} else if useStdout {
		dec := stream.NewDecoder(orDefault(n.Outputs[p.stdout].MediaType, m.Outputs[p.stdout].Media()[0]), stdout)
		out := nio.Out(p.stdout)
		for {
			b, rerr := dec.Read(procCtx)
			if rerr != nil {
				if rerr != io.EOF && procCtx.Err() == nil {
					outErr = rerr
				}
				break
			}
			if werr := out.Write(procCtx, b); werr != nil {
				outErr = werr
				break
			}
		}
		if outErr != nil {
			procDone() // stop the process: nobody reads its output any more
		}
	}
	_, _ = io.Copy(io.Discard, stdout)
	wg.Wait()
	waitErr := cmd.Wait()
	close(exited)
	procDone() // also releases the stdin pump if the process exited without reading everything
	inWG.Wait()
	killWG.Wait()

	var procErr error
	if waitErr != nil {
		var xe *osexec.ExitError
		if errors.As(waitErr, &xe) {
			e := errs.New(errs.Runtime, "%s %s", filepath.Base(p.argv[0]), exitDescription(xe))
			if t := tail.String(); t != "" {
				e = e.WithDetail("stderr", t)
				e.Message += ": " + lastLine(t)
			}
			procErr = e
		} else {
			procErr = errs.New(errs.Runtime, "waiting for %s failed", filepath.Base(p.argv[0]))
		}
	}
	if procErr == nil && outErr == nil && inErr == nil {
		if bt != nil {
			outErr = bt.unanswered()
		}
	}
	if session != nil {
		if ferr := session.Finish(ctx, procErr); ferr != nil && outErr == nil && ctx.Err() == nil {
			outErr = ferr
		}
	}
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(outErr, stream.ErrClosed):
		return stream.ErrClosed
	case outErr != nil:
		return outErr
	case inErr != nil:
		return inErr
	}
	return procErr
}

func orDefault(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func lastLine(s string) string {
	if i := strings.LastIndexByte(s, '\n'); i >= 0 {
		s = s[i+1:]
	}
	if len(s) > 300 {
		s = s[:300] + "…"
	}
	return s
}

func startErr(err error) string {
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe.Err.Error()
	}
	var ee *osexec.Error
	if errors.As(err, &ee) {
		return ee.Err.Error()
	}
	return "start failed"
}
