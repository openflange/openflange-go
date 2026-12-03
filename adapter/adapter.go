// Package adapter defines the runtime adapter contract of the OpenFlange
// reference runner: how an implementation type (builtin, expression, script,
// executable, http, pipeline, or anything registered from outside this
// module) is validated before execution and how it runs one node against
// bounded streams.
//
// External code extends the runner in two ways:
//
//   - RegisterBuiltin adds an in-process pipe under a `std:` or
//     `builtin:<runtime>/<name>` reference, with its own manifest. This is how
//     DataTug registers `builtin:datatug/...` pipes and sources.
//   - Register adds an Adapter for an implementation type/language (for
//     example the HTTP Pipe Protocol client, or a new script language).
package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

// Location says where a node executes.
type Location string

// Execution locations of the v0.1 baseline.
const (
	LocalGo    Location = "local-go"
	Subprocess Location = "subprocess"
	RemoteHTTP Location = "remote-http"
)

// PortInfo is the per-port execution configuration computed by the planner.
type PortInfo struct {
	Kind      stream.Kind
	Enabled   bool   // connected (inputs) / has a consumer or discard (outputs)
	MediaType string // negotiated media type
	Producers int    // inputs: number of producers (variadic ports may have several)
}

// Node is everything an adapter needs to know about one node execution. It
// is immutable for the duration of the execution.
type Node struct {
	// ID is the node's path within the run, e.g. "mask" or "outer/mask".
	ID       string
	Manifest *manifest.Manifest
	// Params holds the resolved parameter values (defaults applied).
	Params Params
	// Secrets holds resolved secret values by declared name. Never log them.
	Secrets map[string]string
	// Grants are the permissions the consumer granted to this node.
	Grants manifest.Permissions
	// Inputs and Outputs describe every declared port; check Enabled.
	Inputs  map[string]PortInfo
	Outputs map[string]PortInfo
	// BaseDir is the directory of the pipeline file that contains the node
	// (the working directory for a pipe run directly). Relative paths given
	// as parameters (e.g. std:file-source `path`) resolve against it.
	BaseDir string
	// Batch holds the node's effective batch settings when its pipe declares
	// batch mode (pipe/v0.1 section 5.7), nil otherwise. Under the runner the
	// node's single input is then already delivered in slices: every Read of
	// io.In(port) returns one slice of 1..Batch.MaxItems items (see IO.BatchIn).
	Batch *manifest.Batch
	// Sub is the compiled nested plan of a composite node (opaque here).
	Sub any
	// Prepared is adapter-private state produced by Adapter.Check, e.g. a
	// compiled program. It may be shared by repeated runs of the same plan and
	// must therefore be immutable or safe for concurrent use.
	Prepared any
}

// OutputEnabled reports whether the named output is enabled.
func (n *Node) OutputEnabled(port string) bool { return n.Outputs[port].Enabled }

// InputEnabled reports whether the named input is connected.
func (n *Node) InputEnabled(port string) bool { return n.Inputs[port].Enabled }

// Adapter runs nodes of one implementation family.
type Adapter interface {
	// Name identifies the adapter in plans and capability listings, e.g.
	// "starlark", "exec", "builtin".
	Name() string
	// Supports reports whether this adapter handles the implementation.
	Supports(impl *manifest.Implementation) bool
	// Location reports where nodes of this implementation execute.
	Location(impl *manifest.Implementation) Location
	// Capabilities lists what the adapter can run on this machine.
	Capabilities() []Capability
	// Check validates a node before any execution starts: capability checks
	// (does the interpreter exist?), script compilation, parameter sanity. It
	// may store reusable state in n.Prepared. Errors should be *errs.Error.
	Check(ctx context.Context, n *Node) error
	// Run executes the node until its inputs are exhausted, ctx is cancelled
	// or it fails. It must not close outputs (the runner does) and must return
	// promptly when ctx is done. Returning stream.ErrClosed means "every
	// consumer went away" and is treated as normal completion.
	Run(ctx context.Context, n *Node, io *IO) error
}

// ScalarFunc evaluates a function-like pipe for one item at a time, directly
// on the calling goroutine. It is not safe for concurrent use.
type ScalarFunc interface {
	Call(ctx context.Context, item stream.Item) (stream.Item, error)
	Close()
}

// ScalarAdapter is an optional interface of adapters that can evaluate a
// function-like node without streams (see runner.NewFunc). Scalar returns
// (nil, nil) when the node has no such fast path.
type ScalarAdapter interface {
	Scalar(ctx context.Context, n *Node) (ScalarFunc, error)
}

// BatchAdapter is an optional interface of adapters that can run pipes in
// batch mode (pipe/v0.1 section 5.7). The planner refuses a pipe that
// declares `batch` with E_UNSUPPORTED when its adapter does not implement
// the interface or reports false: a batch-mode pipe is never run unbatched.
//
// Batch mode exists for implementations outside the runner: subprocesses
// (adapter/exec) and scripts (adapter/starlark). Builtins cannot declare it —
// a Go implementation already reads stream.Batch values and controls its own
// reads; one that wants size-or-wait grouping calls stream.NewSlicer itself.
//
// The runner does the slicing: an adapter that reports true reads
// io.BatchIn(n) (or simply io.In of the single input), must hand every batch
// it reads to the implementation as one slice, and enforces
// `cardinality: one-to-one` per slice.
type BatchAdapter interface {
	SupportsBatch(impl *manifest.Implementation) bool
}

// PermissionDeriver is an optional interface of adapters whose nodes need
// permissions that depend on parameters.
type PermissionDeriver interface {
	DerivedPermissions(m *manifest.Manifest, params Params, baseDir string) manifest.Permissions
}

// Host is implemented by the runner and lets adapters call back into it.
type Host interface {
	// RunSub executes the nested plan n.Sub with the node's streams. Nested
	// node reports are recorded under the node's ID.
	RunSub(ctx context.Context, n *Node, io *IO) error
}

// Diagnostic is one out-of-band message; diagnostics never enter data streams.
type Diagnostic struct {
	Time    time.Time `json:"time"`
	Level   string    `json:"level"` // debug | info | warn | error
	Node    string    `json:"node,omitempty"`
	Message string    `json:"message"`
}

// IO gives a running node its streams and side channels.
type IO struct {
	inputs  map[string][]stream.Reader
	outputs map[string]stream.Writer
	// Diag receives diagnostics (may be nil).
	Diag func(Diagnostic)
	// Usage receives adapter-reported usage counters that are merged into the
	// node's run report (may be nil).
	Usage func(map[string]any)
	// Host is the runner (nil in bare unit tests).
	Host Host
	// Sliced is set by the runner for a node in batch mode: the node's input
	// is already delivered in slices (see BatchIn).
	Sliced bool
	// Clock drives batch-mode waits created by BatchIn (default: real time).
	Clock stream.Clock
	// Spool is the runner's hook slot for SetSpool (nil in a bare IO).
	Spool *SpoolSlot
	node  string
}

// NewIO builds an IO. Ports absent from the maps are disconnected/disabled.
func NewIO(node string, inputs map[string][]stream.Reader, outputs map[string]stream.Writer) *IO {
	return &IO{node: node, inputs: inputs, outputs: outputs}
}

// In returns the reader of an input port (the first producer of a variadic
// port). A disconnected port yields an empty stream.
func (io *IO) In(port string) stream.Reader {
	if rs := io.inputs[port]; len(rs) > 0 {
		return rs[0]
	}
	return stream.Empty()
}

// SpoolSlot holds the function that receives the items of a batch-mode
// node's slices while they accumulate (see IO.SetSpool).
type SpoolSlot struct {
	f atomic.Pointer[func(slice int, items []stream.Item) (bool, error)]
}

// Call forwards to the registered function, if any. It has the signature of
// stream.SlicerOptions.Spool.
func (s *SpoolSlot) Call(slice int, items []stream.Item) (kept bool, err error) {
	if f := s.f.Load(); f != nil {
		return (*f)(slice, items)
	}
	return false, nil
}

// SetSpool registers f to receive the items of every slice of the node's
// batched input as they accumulate — in order, before the slice is returned
// by BatchIn's reader, also while the previous slice is still being
// processed. An adapter that delivers slices as files uses it to write the
// next file ahead of time. It must be called before the first Read.
//
// When f returns kept == true it has stored the items and the runner does
// not hold them in memory: the reader then returns stream.SpooledBatch
// values, which carry the slice's item and byte counts but no items.
func (io *IO) SetSpool(f func(slice int, items []stream.Item) (kept bool, err error)) {
	if io.Spool == nil {
		io.Spool = &SpoolSlot{}
	}
	io.Spool.f.Store(&f)
}

// BatchIn returns the single input of a node in batch mode as a stream of
// slices: every Read returns between 1 and n.Batch.MaxItems consecutive
// items, by the delivery rule of the specification (full, waited
// n.Batch.MaxWaitMs since the first pending item, or end of input; see
// stream.Slicer). Under the runner the input is already sliced and is
// returned as it is; in a bare IO (unit tests of an adapter)
// the reader is wrapped here. For a node that is not in batch mode it
// returns the plain reader of the node's first input.
func (io *IO) BatchIn(n *Node) stream.Reader {
	port := ""
	if len(n.Manifest.InputOrder) > 0 {
		port = n.Manifest.InputOrder[0]
	}
	in := io.In(port)
	if n.Batch == nil || io.Sliced {
		return in
	}
	if io.Spool == nil {
		io.Spool = &SpoolSlot{}
	}
	return stream.NewSlicer(in, n.Batch.MaxItems, n.Batch.MaxWait(), stream.SlicerOptions{Clock: io.Clock, Spool: io.Spool.Call})
}

// Ins returns the readers of a (variadic) input port in declaration order.
func (io *IO) Ins(port string) []stream.Reader { return io.inputs[port] }

// Out returns the writer of an output port. Writing to a disabled output is
// a harmless no-op, but implementations should consult Enabled to skip work.
func (io *IO) Out(port string) stream.Writer {
	if w, ok := io.outputs[port]; ok && w != nil {
		return w
	}
	return stream.Discard
}

// Enabled reports whether the output port has a consumer (or explicit
// discard).
func (io *IO) Enabled(port string) bool { return io.outputs[port] != nil }

// Connected reports whether the input port has a producer.
func (io *IO) Connected(port string) bool { return len(io.inputs[port]) > 0 }

// Logf emits a diagnostic.
func (io *IO) Logf(level, format string, args ...any) {
	if io.Diag != nil {
		io.Diag(Diagnostic{Time: time.Now(), Level: level, Node: io.node, Message: fmt.Sprintf(format, args...)})
	}
}

// ReportUsage merges usage counters into the node's report.
func (io *IO) ReportUsage(u map[string]any) {
	if io.Usage != nil {
		io.Usage(u)
	}
}

// Params are resolved parameter values: string, bool, int64, float64,
// json.Number, []any, map[string]any or nil.
type Params map[string]any

// String returns a string parameter ("" if absent).
func (p Params) String(name string) string { s, _ := p[name].(string); return s }

// Bool returns a boolean parameter (def if absent).
func (p Params) Bool(name string, def bool) bool {
	if b, ok := p[name].(bool); ok {
		return b
	}
	return def
}

// Int returns an integer parameter (def if absent or not integral).
func (p Params) Int(name string, def int64) int64 {
	switch t := p[name].(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case float64:
		if t == float64(int64(t)) {
			return int64(t)
		}
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i
		}
	}
	return def
}

// Float returns a numeric parameter (def if absent).
func (p Params) Float(name string, def float64) float64 {
	switch t := p[name].(type) {
	case int64:
		return float64(t)
	case float64:
		return t
	case json.Number:
		if f, err := t.Float64(); err == nil {
			return f
		}
	}
	return def
}

// Has reports whether the parameter is present and not null.
func (p Params) Has(name string) bool { return p[name] != nil }

// Strings returns a list-of-strings parameter.
func (p Params) Strings(name string) ([]string, bool) {
	l, ok := p[name].([]any)
	if !ok {
		return nil, false
	}
	out := make([]string, len(l))
	for i, e := range l {
		s, ok := e.(string)
		if !ok {
			return nil, false
		}
		out[i] = s
	}
	return out, true
}

// Capability is one thing a runner can execute.
type Capability struct {
	Adapter   string   `json:"adapter"`
	Type      string   `json:"type"`               // implementation type
	Language  string   `json:"language,omitempty"` // for expression/script
	Location  Location `json:"location"`
	Available bool     `json:"available"`
	// Batch reports that pipes of this implementation can declare batch mode.
	Batch  bool   `json:"batch,omitempty"`
	Detail string `json:"detail,omitempty"` // e.g. interpreter path or why unavailable
}

// Capabilities is the capability report of a runner
// (`openflange version --capabilities`).
type Capabilities struct {
	Specs      []string        `json:"specs"`
	Adapters   []Capability    `json:"adapters"`
	Std        []string        `json:"std"`
	Builtins   []string        `json:"builtins"`
	Features   map[string]bool `json:"features"`
	References map[string]bool `json:"references,omitempty"`
}

// Builtin is an in-process pipe registered under a `std:<name>` or
// `builtin:<runtime>/<name>` reference.
type Builtin struct {
	// Name is the full reference without version, e.g. "std:filter" or
	// "builtin:datatug/query".
	Name string
	// Manifest is the pipe's contract. Its implementation must be
	// {type: builtin, name: Name}.
	Manifest *manifest.Manifest
	// Check optionally validates a node before execution.
	Check func(ctx context.Context, n *Node) error
	// Run executes the node (same contract as Adapter.Run).
	Run func(ctx context.Context, n *Node, io *IO) error
	// Permissions optionally derives required permissions from the resolved
	// parameters (e.g. std:file-source needs filesystem.read covering `path`).
	// baseDir is the directory relative parameter paths resolve against. The
	// planner enforces the result exactly like declared permissions.
	Permissions func(params Params, baseDir string) manifest.Permissions
	// Unavailable, when non-empty, explains why this builtin cannot run in
	// this build; planning a node that uses it fails with E_UNSUPPORTED.
	Unavailable string
}

// Registry holds adapters, builtin pipes and feature flags. It is safe for
// concurrent use.
type Registry struct {
	mu       sync.RWMutex
	adapters []Adapter
	builtins map[string]*Builtin
	features map[string]bool
	refs     map[string]bool
}

// NewRegistry creates a registry containing only the builtin adapter (with no
// builtins registered yet).
func NewRegistry() *Registry {
	r := &Registry{builtins: map[string]*Builtin{}, features: map[string]bool{}, refs: map[string]bool{}}
	r.adapters = append(r.adapters, &builtinAdapter{r: r})
	return r
}

// Register adds an adapter. Later registrations take precedence, so an
// application can override a default adapter.
func (r *Registry) Register(a Adapter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, old := range r.adapters {
		if old.Name() == a.Name() {
			r.adapters[i] = a // re-registering a name replaces the adapter
			return
		}
	}
	r.adapters = append([]Adapter{a}, r.adapters...)
}

// RegisterBuiltin adds or replaces a builtin pipe.
func (r *Registry) RegisterBuiltin(b *Builtin) error {
	if b == nil || b.Manifest == nil || b.Run == nil {
		return fmt.Errorf("adapter: builtin needs a manifest and a Run function")
	}
	if !strings.HasPrefix(b.Name, "std:") && !strings.HasPrefix(b.Name, "builtin:") {
		return fmt.Errorf("adapter: builtin name %q must start with std: or builtin:", b.Name)
	}
	if im := b.Manifest.Implementation; im.Type != manifest.ImplBuiltin || im.Name != b.Name {
		return fmt.Errorf("adapter: manifest of %s must declare implementation {type: builtin, name: %s}", b.Name, b.Name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.builtins[b.Name] = b
	return nil
}

// Builtin returns a registered builtin by name.
func (r *Registry) Builtin(name string) (*Builtin, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	b, ok := r.builtins[name]
	return b, ok
}

// BuiltinNames lists registered builtins with the given prefix ("std:" or
// "builtin:"), sorted.
func (r *Registry) BuiltinNames(prefix string) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []string
	for n := range r.builtins {
		if strings.HasPrefix(n, prefix) {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

// SetFeature declares support (or not) for a named feature that manifests can
// list under `requires` (e.g. "windows", "arrow").
func (r *Registry) SetFeature(name string, supported bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.features[name] = supported
}

// HasFeature reports whether a feature is supported.
func (r *Registry) HasFeature(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.features[name]
}

// SetReference records whether a reference scheme (e.g. "npm", "git") is
// supported, for the capability report.
func (r *Registry) SetReference(scheme string, supported bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refs[scheme] = supported
}

// Lookup finds the adapter for an implementation, or E_UNSUPPORTED.
func (r *Registry) Lookup(impl *manifest.Implementation) (Adapter, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, a := range r.adapters {
		if a.Supports(impl) {
			return a, nil
		}
	}
	what := "implementation type " + fmt.Sprintf("%q", impl.Type)
	if impl.Language != "" {
		what += fmt.Sprintf(" with language %q", impl.Language)
	}
	if impl.Type == manifest.ImplBuiltin {
		what = fmt.Sprintf("builtin %q", impl.Name)
	}
	return nil, errs.New(errs.Unsupported, "this runner has no adapter for %s", what).
		WithHint("run `openflange version --capabilities` to see what this runner supports")
}

// Capabilities reports everything the registry can run.
func (r *Registry) Capabilities() Capabilities {
	r.mu.RLock()
	defer r.mu.RUnlock()
	c := Capabilities{
		Specs: []string{manifest.Spec, "openflange.org/pipeline/v0.1", "openflange.org/cli/v0.1",
			"openflange.org/http/v0.1", "openflange.org/lock/v0.1", "openflange.org/test/v0.1", "openflange.org/std/v0.1", "openflange.org/registry/v0.1"},
		Features: map[string]bool{}, References: map[string]bool{},
	}
	for _, a := range r.adapters {
		c.Adapters = append(c.Adapters, a.Capabilities()...)
	}
	sort.SliceStable(c.Adapters, func(i, j int) bool {
		a, b := c.Adapters[i], c.Adapters[j]
		if a.Type != b.Type {
			return a.Type < b.Type
		}
		return a.Language < b.Language
	})
	for n, b := range r.builtins {
		if b.Unavailable != "" {
			continue
		}
		if strings.HasPrefix(n, "std:") {
			c.Std = append(c.Std, n)
		} else {
			c.Builtins = append(c.Builtins, n)
		}
	}
	sort.Strings(c.Std)
	sort.Strings(c.Builtins)
	if c.Std == nil {
		c.Std = []string{}
	}
	if c.Builtins == nil {
		c.Builtins = []string{}
	}
	for k, v := range r.features {
		c.Features[k] = v
	}
	for k, v := range r.refs {
		c.References[k] = v
	}
	return c
}

type builtinAdapter struct{ r *Registry }

func (b *builtinAdapter) Name() string { return "builtin" }
func (b *builtinAdapter) Supports(impl *manifest.Implementation) bool {
	if impl.Type != manifest.ImplBuiltin {
		return false
	}
	_, ok := b.r.builtins[impl.Name] // caller holds the read lock
	return ok
}
func (b *builtinAdapter) Location(*manifest.Implementation) Location { return LocalGo }
func (b *builtinAdapter) Capabilities() []Capability {
	return []Capability{{Adapter: "builtin", Type: manifest.ImplBuiltin, Location: LocalGo, Available: true}}
}
func (b *builtinAdapter) DerivedPermissions(m *manifest.Manifest, params Params, baseDir string) manifest.Permissions {
	if bi, ok := b.r.Builtin(m.Implementation.Name); ok && bi.Permissions != nil {
		return bi.Permissions(params, baseDir)
	}
	return manifest.Permissions{}
}

func (b *builtinAdapter) get(n *Node) (*Builtin, error) {
	bi, ok := b.r.Builtin(n.Manifest.Implementation.Name)
	if !ok {
		return nil, errs.New(errs.Unsupported, "builtin %q is not registered", n.Manifest.Implementation.Name)
	}
	if bi.Unavailable != "" {
		return nil, errs.New(errs.Unsupported, "%s is not available in this runner: %s", bi.Name, bi.Unavailable)
	}
	return bi, nil
}
func (b *builtinAdapter) Check(ctx context.Context, n *Node) error {
	bi, err := b.get(n)
	if err != nil {
		return err
	}
	if bi.Check != nil {
		return bi.Check(ctx, n)
	}
	return nil
}
func (b *builtinAdapter) Run(ctx context.Context, n *Node, io *IO) error {
	bi, err := b.get(n)
	if err != nil {
		return err
	}
	return bi.Run(ctx, n, io)
}
