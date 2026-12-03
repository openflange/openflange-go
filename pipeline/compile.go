package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safeyaml"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

// Resolved is the result of resolving a pipe reference.
type Resolved struct {
	// Manifest is the loaded pipe contract.
	Manifest *manifest.Manifest
	// Location is the exact resolved location (path, npm:pkg@1.2.3,
	// git:url#commit, std:name@0.1.0, ...), as recorded in plans and lockfiles.
	Location string
}

// Resolver turns the `pipe:` reference of a node into a manifest. fromDir is
// the directory of the file containing the reference. Errors should be
// *errs.Error / errs.List with baseline codes (E_REF, E_PATH, E_LOCK,
// E_UNSUPPORTED, E_MANIFEST...).
type Resolver interface {
	Resolve(ctx context.Context, ref, fromDir string) (*Resolved, error)
}

// Options configures Compile.
type Options struct {
	// Registry provides adapters, builtins and feature flags. Required.
	Registry *adapter.Registry
	// Resolver resolves pipe references. Default: a BasicResolver over
	// Registry (local paths, std: and builtin: only).
	Resolver Resolver
	// Params are the values of the target's own parameters. String values are
	// coerced to the declared type (so CLI `--param n=3` works).
	Params map[string]any
	// Grants are run-wide permission grants (CLI --grant). Trusted grants
	// everything declared (explicit trusted mode; NOT sandbox-enforced).
	Grants  manifest.Permissions
	Trusted bool
	// Env looks up runner environment configuration for `$env` bindings.
	// Default: os.LookupEnv.
	Env func(name string) (string, bool)
	// Secrets resolves `{$secret: REF}`. Default: os.LookupEnv.
	Secrets func(ref string) (string, bool)
	// EvalExpr evaluates `$expr` bindings (Starlark over `params`). When nil,
	// `$expr` is reported as E_UNSUPPORTED.
	EvalExpr func(ctx context.Context, expr string, params map[string]any) (any, error)
	// DisabledOutputs lists optional external outputs to run disconnected;
	// DisconnectedInputs lists optional external inputs without a producer.
	DisabledOutputs    []string
	DisconnectedInputs []string
	// ValidateOnly tolerates unavailable secret values (plans are for
	// inspection, not execution).
	ValidateOnly bool
	// PortsOnly compiles to learn the target's external ports, for a caller
	// that decides from them which optional ports to disable before the
	// real compile: adapter checks, which may depend on what is connected
	// (std:partition refuses an output it never routes to), are skipped.
	// A PortsOnly plan MUST NOT be run.
	PortsOnly bool
	// CoerceParams converts string values in Params to the declared type
	// (verbatim for string parameters, parsed as JSON otherwise): the rule
	// for `--param k=v` on the command line.
	CoerceParams bool
	// BaseDir is the directory against which a directly-run pipe resolves
	// relative path parameters (default: the working directory).
	BaseDir string
	// AssumeTargetGrants treats a pipe target as if its consumer granted what
	// the pipe itself needs (validation of a pipe in isolation).
	AssumeTargetGrants bool
	// MaxDepth bounds composite nesting (default 32).
	MaxDepth int
	// Batch holds consumer-side batch settings for a pipe target, exactly
	// like a node's `batch` in a pipeline file: they may only tighten what
	// the pipe declares, and are E_PARAM for a target that does not declare
	// batch mode (every composite pipe and pipeline file included).
	Batch *manifest.BatchOverride
	// BatchIfDeclared makes Batch apply only when the target pipe declares
	// batch mode, instead of being an error for a target that does not
	// (`openflange test --batch`, which runs many targets).
	BatchIfDeclared bool
	// NodeBatch holds batch settings addressed to nodes by path ("tidy",
	// "outer/tidy"), as given with `openflange run --batch <node>=…`. They are
	// applied after the node's own `batch` and may only tighten the node's
	// settings; naming a node that does not exist or whose pipe does not
	// declare batch mode is E_PARAM.
	NodeBatch map[string]*manifest.BatchOverride
}

type compiler struct {
	ctx   context.Context
	o     Options
	errs  errs.List
	warns errs.List
	stack []string
	run   manifest.Permissions // run-wide grants
}

func (c *compiler) add(e *errs.Error) { c.errs = append(c.errs, e) }

// Compile validates the target and compiles it into a Plan. The target is a
// pipeline file, a manifest file, a directory containing OPENFLANGE.md (or
// only a pipeline.yaml), or — when no such path exists — a pipe reference
// such as `std:filter`. On failure the error is an errs.List containing every
// problem found.
func Compile(ctx context.Context, target string, o Options) (*Plan, error) {
	c, err := newCompiler(ctx, &o)
	if err != nil {
		return nil, err
	}
	kind, path, err := Detect(target)
	if err != nil {
		if looksLikeReference(target) {
			cwd, _ := os.Getwd()
			res, rerr := c.o.Resolver.Resolve(ctx, target, cwd)
			if rerr != nil {
				return nil, errs.Flatten(rerr, errs.Ref)
			}
			return c.finish(c.single(res.Manifest, target, res.Location))
		}
		return nil, errs.List{errs.As(err, errs.Ref)}
	}
	if kind == TargetPipeline {
		f, perr := Load(path)
		if f == nil {
			return nil, perr
		}
		c.errs = append(c.errs, errs.Flatten(perr, errs.Manifest)...)
		if f.Spec == "" {
			c.add(errs.New(errs.Manifest, "a standalone pipeline file needs `spec: %s`", Spec).At(path, 1, 1).
				WithHint("add `spec: %s` as the first line", Spec))
		}
		if c.errs.Has(errs.Manifest) {
			// The file does not match the pipeline schema; graph checks on
			// a malformed document would only add follow-on noise.
			return c.finish(nil)
		}
		params := c.topParams(f.Parameters, f.ParameterOrder, func(name string) *errs.Error {
			return errs.New(errs.Param, "").At(path, 0, 0)
		})
		if c.o.Batch != nil && !c.o.BatchIfDeclared {
			c.add(errs.New(errs.Param, "batch settings were given for %s, but a pipeline file does not declare batch mode", filepath.Base(path)).At(path, 0, 0).
				WithHint("set `batch` on the nodes of the pipeline whose pipes declare batch mode, or address a node: `--batch <node>=<maxItems>`"))
		}
		c.stack = append(c.stack, f.Path)
		plan := c.file(f, nil, params, c.run, true, "", 0)
		if plan != nil {
			plan.Target = target
		}
		return c.finish(plan)
	}
	m, lerr := manifest.Load(path, manifest.LoadOptions{})
	if lerr != nil {
		return nil, errs.Flatten(lerr, errs.Manifest)
	}
	return c.finish(c.single(m, target, path))
}

// CompileManifest compiles an already loaded manifest (for example an
// in-memory or builtin one) as the run target.
func CompileManifest(ctx context.Context, m *manifest.Manifest, o Options) (*Plan, error) {
	c, err := newCompiler(ctx, &o)
	if err != nil {
		return nil, err
	}
	loc := m.Path
	if loc == "" {
		loc = m.ID
	}
	return c.finish(c.single(m, loc, loc))
}

func newCompiler(ctx context.Context, o *Options) (*compiler, error) {
	if o.Registry == nil {
		return nil, errs.List{errs.New(errs.Unsupported, "pipeline.Options.Registry is required")}
	}
	if o.Resolver == nil {
		o.Resolver = &BasicResolver{Registry: o.Registry}
	}
	if o.Env == nil {
		o.Env = os.LookupEnv
	}
	if o.Secrets == nil {
		o.Secrets = os.LookupEnv
	}
	if o.MaxDepth <= 0 {
		o.MaxDepth = 32
	}
	c := &compiler{ctx: ctx, o: *o}
	cwd, _ := os.Getwd()
	if c.o.BaseDir == "" {
		c.o.BaseDir = cwd
	}
	c.run = o.Grants.Rebase(cwd)
	if o.Trusted {
		c.run = manifest.All()
	}
	return c, nil
}

func (c *compiler) finish(plan *Plan) (*Plan, error) {
	if plan != nil && len(c.o.NodeBatch) > 0 {
		// every `--batch <node>=…` must name a node of the plan
		var all, batched []string
		plan.Walk(func(path string, n *Node) {
			all = append(all, path)
			if n.Batch != nil {
				batched = append(batched, path)
			}
		})
		names := make([]string, 0, len(c.o.NodeBatch))
		for name := range c.o.NodeBatch {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			if slices.Contains(all, name) {
				continue
			}
			e := errs.New(errs.Param, "--batch %s: the target has no node %q", name, name)
			switch near := errs.Nearest(name, all); {
			case near != "":
				e = e.WithHint("did you mean %q?", near)
			case len(batched) > 0:
				e = e.WithHint("nodes in batch mode: %s", strings.Join(batched, ", "))
			default:
				e = e.WithHint("no node of the target is in batch mode")
			}
			c.add(e)
		}
	}
	if plan != nil {
		// std 5.7: at most one std:stdin and one std:stdout node per run
		seen := map[string]string{}
		plan.Walk(func(path string, n *Node) {
			if n.Manifest == nil || n.Manifest.Implementation.Type != manifest.ImplBuiltin {
				return
			}
			name := n.Manifest.Implementation.Name
			if name != "std:stdin" && name != "std:stdout" {
				return
			}
			if first, dup := seen[name]; dup {
				c.add(errs.New(errs.Duplicate, "nodes %q and %q both use %s; a pipeline may contain it only once", first, path, name).WithNode(path).
					WithHint("read or write the standard stream in one node and broadcast or merge explicitly"))
			}
			seen[name] = path
		})
	}
	if len(c.errs) > 0 {
		return nil, dedupe(c.errs)
	}
	plan.Warnings = dedupe(c.warns)
	return plan, nil
}

func dedupe(l errs.List) errs.List {
	seen := map[string]bool{}
	var out errs.List
	for _, e := range l {
		k := e.Error()
		if !seen[k] {
			seen[k] = true
			out = append(out, e)
		}
	}
	return out
}

// Target kinds.
const (
	TargetPipe     = "pipe"
	TargetPipeline = "pipeline"
)

// Detect classifies a path as a pipe (manifest) or a standalone pipeline file
// and returns the file to load.
func Detect(target string) (kind, path string, err error) {
	st, serr := os.Stat(target)
	if serr != nil {
		return "", "", errs.New(errs.Ref, "%s does not exist", target).
			WithHint("pass a directory containing OPENFLANGE.md, a manifest file, or a pipeline.yaml")
	}
	if st.IsDir() {
		if p, merr := manifest.ManifestPath(target); merr == nil {
			return TargetPipe, p, nil
		}
		for _, name := range []string{FileName, "pipeline.yml"} {
			p := filepath.Join(target, name)
			if fst, err := os.Stat(p); err == nil && !fst.IsDir() {
				return TargetPipeline, p, nil
			}
		}
		return "", "", errs.New(errs.Ref, "directory %s contains neither %s nor %s", target, manifest.FileName, FileName).
			WithHint("run `openflange init %s` to scaffold a pipe there", target)
	}
	if strings.EqualFold(filepath.Ext(target), ".md") {
		return TargetPipe, target, nil
	}
	return TargetPipeline, target, nil
}

func looksLikeReference(s string) bool {
	if strings.HasPrefix(s, ".") || strings.HasPrefix(s, "/") {
		return false
	}
	if i := strings.Index(s, ":"); i > 0 {
		return true
	}
	parts := strings.Split(s, "/")
	return len(parts) == 2 && parts[0] != "" && parts[1] != "" && !strings.Contains(s, string(filepath.Separator)+".")
}

// topParams resolves the target's own parameters from Options.Params.
func (c *compiler) topParams(decl map[string]*manifest.Parameter, order []string, loc func(string) *errs.Error) map[string]any {
	out := map[string]any{}
	at := func(e *errs.Error, name string) *errs.Error {
		base := loc(name)
		e.File, e.Line, e.Column = base.File, base.Line, base.Column
		e.Path = safeyaml.Join("parameters", name)
		return e
	}
	names := sortedKeys(c.o.Params)
	for _, name := range names {
		if _, ok := decl[name]; !ok {
			e := errs.New(errs.Param, "unknown parameter %q", name)
			if h := errs.DidYouMean(name, sortedKeys(decl)); h != "" {
				e = e.WithHint("%s", h)
			} else if len(decl) == 0 {
				e = e.WithHint("this target declares no parameters")
			} else {
				e = e.WithHint("declared parameters: %s", strings.Join(sortedKeys(decl), ", "))
			}
			c.add(at(e, name))
		}
	}
	if len(order) != len(decl) {
		order = sortedKeys(decl)
	}
	for _, name := range order {
		p := decl[name]
		v, given := c.o.Params[name]
		if !given {
			if p.HasDefault {
				out[name] = p.Default
			} else if p.Required {
				c.add(at(errs.New(errs.Param, "missing required parameter %q (%s)", name, p.Type).
					WithHint("pass it with `--param %s=<value>`", name).WithDetail("missingParameter", name), name))
			}
			continue
		}
		if c.o.CoerceParams {
			v = coerce(p, v)
		}
		nv, perr := p.Check(v)
		if perr != nil {
			c.add(at(errs.New(errs.Param, "parameter %q: %s", name, perr.Message), name))
			continue
		}
		out[name] = nv
	}
	return out
}

// coerce converts a string (CLI or environment) into the declared type.
func coerce(p *manifest.Parameter, v any) any {
	s, ok := v.(string)
	if !ok || p.Type == "string" {
		return v
	}
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil || dec.More() {
		return v
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func nodeIDFor(m *manifest.Manifest) string {
	if nodeIDRe.MatchString(m.ID) {
		for _, r := range ReservedNodeIDs {
			if m.ID == r {
				return "pipe"
			}
		}
		return m.ID
	}
	return "pipe"
}

// single compiles a manifest as the run target. A composite is unwrapped so
// that its inner nodes are the plan's nodes; any other pipe becomes a
// one-node plan whose external ports are the pipe's ports.
func (c *compiler) single(m *manifest.Manifest, target, location string) *Plan {
	params := c.topParams(m.Parameters, m.ParameterOrder, func(name string) *errs.Error {
		return errs.New(errs.Param, "").At(m.Path, 0, 0)
	})
	ext := c.externalFromManifest(m, true)
	if c.o.AssumeTargetGrants {
		c.run = c.run.Union(RequiredPermissions(m).Rebase(m.Dir))
	}
	var plan *Plan
	if m.Implementation.Type == manifest.ImplPipeline {
		if c.o.Batch != nil && !c.o.BatchIfDeclared {
			c.add(errs.New(errs.Param, "batch settings were given for %s, but a composite pipe does not declare batch mode", m.ID).At(m.Path, 0, 0).
				WithHint("only a pipe that declares `batch` in its manifest receives slices; address a node of the composite: `--batch <node>=<maxItems>`"))
		}
		c.checkRequires(m, m.Path, "requires")
		need := RequiredPermissions(m)
		if miss := c.run.Missing(need, m.Dir); len(miss) > 0 {
			c.add(permissionError(m.ID, miss).At(m.Path, 0, 0).WithPath("permissions"))
		}
		f, path := c.loadSub(m, m.Path, "implementation.path")
		if f == nil {
			return nil
		}
		c.stack = append(c.stack, path)
		plan = c.file(f, ext, params, c.run, false, "", 0)
	} else {
		id := nodeIDFor(m)
		def := &NodeDef{ID: id, Pipe: target, Inputs: map[string][]Source{}, Outputs: map[string]OutputControl{},
			Parameters: map[string]Binding{}, manifest: m, Batch: c.o.Batch}
		if c.o.BatchIfDeclared && m.Batch == nil {
			def.Batch = nil
		}
		f := &File{Path: m.Path, Dir: c.o.BaseDir, Spec: Spec, doc: &safeyaml.Doc{File: m.Path}}
		for _, name := range m.InputOrder {
			if ext.inputs[name].enabled {
				def.Inputs[name] = []Source{{Raw: "inputs." + name, Port: name}}
				def.InputOrder = append(def.InputOrder, name)
			}
		}
		for _, name := range m.OutputOrder {
			f.Outputs = append(f.Outputs, &OutputDef{Name: name, From: Source{Raw: id + ".outputs." + name, Node: id, Port: name}})
		}
		for name := range params {
			def.Parameters[name] = Binding{Kind: BindParam, Name: name}
		}
		f.Nodes = []*NodeDef{def}
		plan = c.file(f, ext, params, c.run, false, "", 0)
		if plan != nil && len(plan.Nodes) == 1 {
			plan.Nodes[0].Resolved = location
		}
	}
	if plan != nil {
		plan.Target = target
		plan.Pipe = &PipeInfo{ID: m.ID, Version: m.Version}
	}
	return plan
}

type extPort struct {
	port    *manifest.Port
	enabled bool
}

type external struct {
	inputs, outputs   map[string]*extPort
	inOrder, outOrder []string
	inferred          bool
}

func (c *compiler) externalFromManifest(m *manifest.Manifest, top bool) *external {
	ext := &external{inputs: map[string]*extPort{}, outputs: map[string]*extPort{}, inOrder: m.InputOrder, outOrder: m.OutputOrder}
	for name, p := range m.Inputs {
		ext.inputs[name] = &extPort{port: p, enabled: true}
	}
	for name, p := range m.Outputs {
		ext.outputs[name] = &extPort{port: p, enabled: true}
	}
	if top {
		c.applyTopPorts(ext, m.Path)
	}
	return ext
}

// applyTopPorts applies Options.DisabledOutputs / DisconnectedInputs.
func (c *compiler) applyTopPorts(ext *external, file string) {
	for _, name := range c.o.DisabledOutputs {
		p, ok := ext.outputs[name]
		switch {
		case !ok:
			c.add(errs.New(errs.Ref, "cannot disable unknown output %q", name).At(file, 0, 0).WithHint("%s", errs.DidYouMean(name, sortedKeys(ext.outputs))))
		case p.port.Required:
			c.add(errs.New(errs.Unconnected, "output %q is required and cannot be disabled", name).At(file, 0, 0).
				WithHint("bind it (`--output %s=<path>`) or mark the port `required: false` in the manifest", name))
		default:
			p.enabled = false
		}
	}
	for _, name := range c.o.DisconnectedInputs {
		p, ok := ext.inputs[name]
		switch {
		case !ok:
			c.add(errs.New(errs.Ref, "cannot disconnect unknown input %q", name).At(file, 0, 0).WithHint("%s", errs.DidYouMean(name, sortedKeys(ext.inputs))))
		case p.port.Required:
			c.add(errs.New(errs.Unconnected, "input %q is required and cannot be left disconnected", name).At(file, 0, 0).
				WithHint("bind it with `--input %s=<path>`", name))
		default:
			p.enabled = false
		}
	}
}

func (c *compiler) checkRequires(m *manifest.Manifest, file, path string) {
	for _, feat := range m.Requires {
		if !c.o.Registry.HasFeature(feat) {
			c.add(errs.New(errs.Unsupported, "pipe %q requires feature %q, which this runner does not support", m.ID, feat).At(file, 0, 0).WithPath(path).
				WithHint("run `openflange version --capabilities` to list supported features"))
		}
	}
}

// RequiredPermissions returns the permissions a pipe needs: what it declares
// plus what its implementation type implies (executable and non-Starlark
// scripts need `subprocess`; http needs `network` and `remoteData` for its
// host).
func RequiredPermissions(m *manifest.Manifest) manifest.Permissions {
	need := m.Permissions
	im := m.Implementation
	switch im.Type {
	case manifest.ImplExecutable:
		need.Subprocess = true
	case manifest.ImplScript:
		if _, sugar := manifest.ScriptInterpreters[im.Language]; sugar {
			need.Subprocess = true
		}
	case manifest.ImplHTTP:
		if u, err := url.Parse(im.URL); err == nil && u.Host != "" {
			host := u.Host
			if u.Port() == "" {
				if u.Scheme == "https" {
					host += ":443"
				} else {
					host += ":80"
				}
			}
			need = need.Union(manifest.Permissions{Network: []string{host}, RemoteData: []string{u.Hostname()}})
		}
	}
	return need
}

func permissionError(pipe string, miss []string) *errs.Error {
	e := errs.New(errs.Permission, "pipe %q needs permissions that were not granted: %s", pipe, strings.Join(miss, "; "))
	var flags []string
	for _, m := range miss {
		k, v, _ := strings.Cut(m, ": ")
		switch k {
		case "subprocess":
			flags = append(flags, "--grant subprocess")
		case "network":
			flags = append(flags, "--grant network="+grantVal(v))
		case "remoteData":
			flags = append(flags, "--grant remoteData="+grantVal(v))
		case "filesystem.read":
			flags = append(flags, "--grant filesystem.read="+grantVal(v))
		case "filesystem.write":
			flags = append(flags, "--grant filesystem.write="+grantVal(v))
		case "environment":
			flags = append(flags, "--grant environment="+v)
		case "secrets":
			flags = append(flags, "--grant secrets="+v)
		}
	}
	return e.WithHint("grant it with `%s` (or `grants:` on the node), or run with `--trusted`", strings.Join(flags, " "))
}

func grantVal(v string) string {
	if strings.HasPrefix(v, "(") {
		return "<value>"
	}
	return v
}

func (c *compiler) loadSub(m *manifest.Manifest, file, yamlPath string) (*File, string) {
	path, err := m.ResolvePath(m.Implementation.Path)
	if err != nil {
		c.add(errs.As(err, errs.Path).At(m.Path, 0, 0).WithPath("implementation.path"))
		return nil, ""
	}
	abs, _ := filepath.Abs(path)
	for i, s := range c.stack {
		if s == abs {
			chain := append(append([]string{}, c.stack[i:]...), abs)
			for j := range chain {
				chain[j] = filepath.Base(filepath.Dir(chain[j])) + "/" + filepath.Base(chain[j])
			}
			c.add(errs.New(errs.Cycle, "composite pipelines include each other in a cycle: %s", strings.Join(chain, " → ")).At(file, 0, 0).WithPath(yamlPath).
				WithHint("a pipeline cannot (transitively) contain itself; break the cycle"))
			return nil, ""
		}
	}
	if len(c.stack) >= c.o.MaxDepth {
		c.add(errs.New(errs.Resource, "composite nesting exceeds %d levels", c.o.MaxDepth).At(file, 0, 0).WithPath(yamlPath))
		return nil, ""
	}
	f, perr := Load(abs)
	c.errs = append(c.errs, errs.Flatten(perr, errs.Manifest)...)
	if f == nil || errs.Flatten(perr, errs.Manifest).Has(errs.Manifest) {
		return nil, ""
	}
	if len(f.Parameters) > 0 {
		c.add(f.doc.Errf(errs.Param, "parameters", "a pipeline referenced by a manifest uses the manifest's parameters").
			WithHint("declare the parameters in %s and remove this section", filepath.Base(m.Path)))
	}
	return f, abs
}

type nodeState struct {
	def    *NodeDef
	m      *manifest.Manifest
	res    *Resolved
	ad     adapter.Adapter
	path   string // yaml path nodes.<id>
	node   *Node
	deps   []string
	inDone map[string]bool
}

type pendingEdge struct {
	from, to Endpoint
	path     string
}

// file compiles one pipeline file. ext == nil means standalone (external
// ports are inferred). ceiling is what this pipeline's nodes may be granted;
// unlimited marks a top-level standalone pipeline whose own `grants:` are
// authoritative.
func (c *compiler) file(f *File, ext *external, params map[string]any, ceiling manifest.Permissions, unlimited bool, prefix string, depth int) *Plan {
	doc := f.doc
	if doc == nil {
		doc = &safeyaml.Doc{File: f.Path}
	}
	errf := func(code errs.Code, path, format string, args ...any) *errs.Error {
		return doc.Errf(code, path, format, args...)
	}
	if ext == nil {
		ext = &external{inputs: map[string]*extPort{}, outputs: map[string]*extPort{}, inferred: true}
	}
	plan := &Plan{Parameters: params, Edges: []*Edge{}, Conversions: []Conversion{}, Inputs: []*ExternalPort{}, Outputs: []*ExternalPort{}, Nodes: []*Node{}}
	states := map[string]*nodeState{}
	var order []*nodeState
	nodeIDs := []string{}
	for _, def := range f.Nodes {
		nodeIDs = append(nodeIDs, def.ID)
	}

	// 1. resolve references
	for _, def := range f.Nodes {
		st := &nodeState{def: def, path: safeyaml.Join("nodes", def.ID), inDone: map[string]bool{}}
		states[def.ID] = st
		order = append(order, st)
		if def.Pipe == "" && def.manifest == nil {
			continue
		}
		pp := safeyaml.Join(st.path, "pipe")
		if def.manifest != nil {
			st.m, st.res = def.manifest, &Resolved{Manifest: def.manifest, Location: def.manifest.Path}
		} else {
			res, err := c.o.Resolver.Resolve(c.ctx, def.Pipe, f.Dir)
			if err != nil {
				for _, e := range errs.Flatten(err, errs.Ref) {
					if e.File == "" {
						le := errf(e.Code, pp, "%s", e.Message)
						le.Hint, le.Details = e.Hint, e.Details
						e = le
					}
					c.add(e.WithNode(prefix + def.ID))
				}
				continue
			}
			st.m, st.res = res.Manifest, res
		}
		c.checkRequires(st.m, doc.File, pp)
		ad, err := c.o.Registry.Lookup(&st.m.Implementation)
		if err != nil {
			e := errs.As(err, errs.Unsupported)
			le := errf(e.Code, pp, "node %q: %s", def.ID, e.Message)
			le.Hint = e.Hint
			c.add(le.WithNode(prefix + def.ID))
			st.m = nil
			continue
		}
		st.ad = ad
	}

	// 2. consumer-side input mappings → pending edges
	var pend []pendingEdge
	consumers := map[string][]pendingEdge{} // producer key → edges
	checkSource := func(src Source, consumer *manifest.Port) (Endpoint, bool) {
		if src.bad != nil {
			return Endpoint{}, false
		}
		if src.Node == "" {
			if _, ok := ext.inputs[src.Port]; !ok {
				if ext.inferred {
					// spec (pipeline 3.6): an inferred input is a required,
					// untyped input of kind records
					p := &manifest.Port{Name: src.Port, Kind: stream.Records, Required: true}
					ext.inputs[src.Port] = &extPort{port: p, enabled: true}
					ext.inOrder = append(ext.inOrder, src.Port)
				} else {
					e := errf(errs.Ref, src.path, "unknown pipeline input %q", src.Port)
					if h := errs.Nearest(src.Port, sortedKeys(ext.inputs)); h != "" {
						e = e.WithHint("did you mean `inputs.%s`?", h)
					} else {
						e = e.WithHint("the manifest declares inputs: %s", listOrNone(sortedKeys(ext.inputs)))
					}
					c.add(e)
					return Endpoint{}, false
				}
			}
			return Endpoint{Dir: "inputs", Port: src.Port}, true
		}
		ps, ok := states[src.Node]
		if !ok {
			e := errf(errs.Ref, src.path, "unknown node %q in source %q", src.Node, src.Raw)
			if h := errs.Nearest(src.Node, nodeIDs); h != "" {
				e = e.WithHint("did you mean `%s.outputs.%s`?", h, src.Port)
			} else {
				e = e.WithHint("nodes in this pipeline: %s", listOrNone(nodeIDs))
			}
			c.add(e)
			return Endpoint{}, false
		}
		if ps.m != nil {
			if _, ok := ps.m.Outputs[src.Port]; !ok {
				e := errf(errs.Ref, src.path, "node %q (pipe %s) has no output %q", src.Node, ps.m.ID, src.Port)
				if _, isIn := ps.m.Inputs[src.Port]; isIn {
					e = errf(errs.Direction, src.path, "%q is an input of node %q, not an output", src.Port, src.Node)
				}
				if h := errs.Nearest(src.Port, ps.m.OutputOrder); h != "" {
					e = e.WithHint("did you mean `%s.outputs.%s`?", src.Node, h)
				} else {
					e = e.WithHint("outputs of %s: %s", ps.m.ID, listOrNone(ps.m.OutputOrder))
				}
				c.add(e)
				return Endpoint{}, false
			}
		}
		return Endpoint{Node: src.Node, Dir: "outputs", Port: src.Port}, true
	}
	for _, st := range order {
		def := st.def
		for _, port := range def.InputOrder {
			srcs := def.Inputs[port]
			ip := safeyaml.Join(safeyaml.Join(st.path, "inputs"), port)
			var decl *manifest.Port
			if st.m != nil {
				decl = st.m.Inputs[port]
				if decl == nil {
					e := errf(errs.Ref, ip, "node %q (pipe %s) has no input %q", def.ID, st.m.ID, port)
					if h := errs.DidYouMean(port, st.m.InputOrder); h != "" {
						e = e.WithHint("%s", h)
					} else {
						e = e.WithHint("inputs of %s: %s", st.m.ID, listOrNone(st.m.InputOrder))
					}
					c.add(e)
					continue
				}
				if len(srcs) > 1 && !decl.Variadic {
					c.add(errf(errs.Duplicate, ip, "input %q of node %q has %d producers; a non-variadic input has exactly one", port, def.ID, len(srcs)).
						WithHint("combine the producers with an explicit `std:merge` node and connect its output here"))
					continue
				}
				seenSrc := map[string]bool{}
				dupSrc := false
				for _, src := range srcs {
					if src.bad == nil && seenSrc[src.Raw] {
						c.add(errf(errs.Duplicate, ip, "input %q of node %q lists the producer `%s` twice", port, def.ID, src.Raw).
							WithHint("list each producer once; to read a stream twice, broadcast it to two different inputs"))
						dupSrc = true
					}
					seenSrc[src.Raw] = true
				}
				if dupSrc {
					continue
				}
			}
			for i, src := range srcs {
				from, ok := checkSource(src, decl)
				if !ok {
					continue
				}
				st.inDone[port] = true
				if from.Node != "" {
					st.deps = append(st.deps, from.Node)
				}
				pe := pendingEdge{from: from, to: Endpoint{Node: def.ID, Dir: "inputs", Port: port, Index: i}, path: src.path}
				pend = append(pend, pe)
				consumers[from.Key()] = append(consumers[from.Key()], pe)
			}
			if len(srcs) == 0 {
				st.inDone[port] = false
			}
		}
		// 3. required inputs need a producer
		if st.m != nil {
			for _, port := range st.m.InputOrder {
				if _, mapped := def.Inputs[port]; !mapped && st.m.Inputs[port].Required {
					c.add(errf(errs.Unconnected, st.path, "required input `%s` of node `%s` has no producer", port, def.ID).
						WithHint("add `inputs: {%s: {from: …}}` to the node (a source is `inputs.<name>` or `<node>.outputs.<port>`)", port).
						WithNode(prefix + def.ID).WithPort(port))
				}
			}
		}
	}

	// 4. pipeline outputs are consumers
	outFrom := map[string]Endpoint{}
	for _, od := range f.Outputs {
		op := safeyaml.Join("outputs", od.Name)
		var declared *manifest.Port
		if !ext.inferred {
			ep, ok := ext.outputs[od.Name]
			if !ok {
				e := errf(errs.Ref, op, "pipeline output %q is not declared in the manifest", od.Name)
				if h := errs.DidYouMean(od.Name, sortedKeys(ext.outputs)); h != "" {
					e = e.WithHint("%s", h)
				} else {
					e = e.WithHint("the manifest declares outputs: %s", listOrNone(sortedKeys(ext.outputs)))
				}
				c.add(e)
				continue
			}
			declared = ep.port
		}
		from, ok := checkSource(od.From, declared)
		if !ok {
			continue
		}
		if ext.inferred {
			p := &manifest.Port{Name: od.Name, Kind: stream.Records, Required: true}
			if src := c.producerPort(from, states, ext); src != nil {
				cp := *src
				cp.Name, cp.Variadic, cp.Description = od.Name, false, ""
				p = &cp
			}
			ext.outputs[od.Name] = &extPort{port: p, enabled: true}
			ext.outOrder = append(ext.outOrder, od.Name)
		}
		outFrom[od.Name] = from
		pe := pendingEdge{from: from, to: Endpoint{Dir: "outputs", Port: od.Name}, path: od.From.path}
		pend = append(pend, pe)
		consumers[from.Key()] = append(consumers[from.Key()], pe)
	}
	if ext.inferred && prefix == "" {
		c.applyTopPorts(ext, doc.File)
	}
	if !ext.inferred {
		for _, name := range sortedKeys(ext.outputs) {
			if _, ok := outFrom[name]; !ok && ext.outputs[name].port.Required {
				c.add(errf(errs.Unconnected, "outputs", "required output `%s` declared in the manifest is not produced by the pipeline", name).
					WithHint("add `outputs: {%s: {from: <node>.outputs.<port>}}`", name).WithPort(name))
			}
		}
	}

	// 5. output enablement per node
	for _, st := range order {
		if st.m == nil {
			continue
		}
		n := &Node{ID: st.def.ID, Pipe: st.def.Pipe, Resolved: st.res.Location, PipeID: st.m.ID, Version: st.m.Version,
			Adapter: st.ad.Name(), Implementation: st.m.Implementation.Type, Language: st.m.Implementation.Language,
			Location: st.ad.Location(&st.m.Implementation), Inputs: map[string]*NodePort{}, Outputs: map[string]*NodePort{},
			Manifest: st.m, Impl: st.ad}
		st.node = n
		for name, p := range st.m.Inputs {
			n.Inputs[name] = &NodePort{Kind: p.Kind, Required: p.Required, Enabled: st.inDone[name], Producers: len(st.def.Inputs[name])}
		}
		for port := range st.def.Outputs {
			if _, ok := st.m.Outputs[port]; !ok {
				e := errf(errs.Ref, safeyaml.Join(safeyaml.Join(st.path, "outputs"), port), "node %q (pipe %s) has no output %q", st.def.ID, st.m.ID, port)
				c.add(e.WithHint("%s", errs.DidYouMean(port, st.m.OutputOrder)))
			}
		}
		for _, name := range st.m.OutputOrder {
			p := st.m.Outputs[name]
			np := &NodePort{Kind: p.Kind, Required: p.Required, MediaType: p.Media()[0]}
			n.Outputs[name] = np
			ctrl := st.def.Outputs[name]
			key := Endpoint{Node: st.def.ID, Dir: "outputs", Port: name}.Key()
			cons := consumers[key]
			active := 0
			for _, pe := range cons {
				if pe.to.Node != "" || ext.outputs[pe.to.Port] == nil || ext.outputs[pe.to.Port].enabled {
					active++
				}
			}
			cp := safeyaml.Join(safeyaml.Join(st.path, "outputs"), name)
			switch {
			case ctrl.Disabled:
				if p.Required {
					c.add(errf(errs.Unconnected, cp, "output `%s` of node `%s` is required and cannot be disabled", name, st.def.ID).
						WithHint("use `{discard: true}` to consume and drop it explicitly"))
				} else if len(cons) > 0 {
					c.add(errf(errs.Ref, cp, "output `%s` of node `%s` is disabled but consumed by %s", name, st.def.ID, cons[0].to))
				}
			case ctrl.Discard:
				if len(cons) > 0 {
					c.add(errf(errs.Manifest, cp, "output `%s` of node `%s` is discarded but also consumed by %s", name, st.def.ID, cons[0].to).
						WithHint("remove `discard: true`; broadcast already delivers the stream to every consumer"))
				}
				np.Enabled, np.Discard = true, true
			case active > 0:
				np.Enabled, np.Consumers = true, active
			case len(cons) > 0: // only disabled pipeline outputs consume it
				if p.Required {
					np.Enabled, np.Discard = true, true
				}
			case p.Required:
				c.add(errf(errs.Unconnected, st.path, "required output `%s` of node `%s` has no consumer", name, st.def.ID).
					WithHint("connect it (`from: %s.outputs.%s`) or discard it explicitly: `outputs: {%s: {discard: true}}`", st.def.ID, name, name).
					WithNode(prefix + st.def.ID).WithPort(name))
			}
		}
	}

	// 6. cycles and topological order
	sorted, cyc := topo(order)
	if cyc != nil {
		st := states[cyc[0]]
		c.add(errf(errs.Cycle, st.path, "the pipeline has a cycle: %s", strings.Join(append(cyc, cyc[0]), " → ")).
			WithHint("pipelines are acyclic; remove one of these connections"))
	}

	// 7. edges: kinds, media types, schemas
	for _, pe := range pend {
		prod := c.producerPort(pe.from, states, ext)
		var cons *manifest.Port
		if pe.to.Node == "" {
			if ep := ext.outputs[pe.to.Port]; ep != nil {
				if !ep.enabled {
					continue
				}
				cons = ep.port
			}
		} else if st := states[pe.to.Node]; st.m != nil {
			cons = st.m.Inputs[pe.to.Port]
		}
		if prod == nil || cons == nil {
			continue
		}
		chk := CheckEdge(prod, cons)
		if chk.Err != nil {
			e := errf(chk.Err.Code, pe.path, "%s → %s: %s", pe.from, pe.to, chk.Err.Message)
			e.Hint = chk.Err.Hint
			if ext.inferred && pe.from.Node == "" && pe.to.Node != "" && chk.Err.Code == errs.Schema && cons.Kind != stream.Records && cons.Kind != stream.Values {
				// Inserting a conversion cannot help: there is nothing in
				// front of an external input to convert.
				e.Hint = fmt.Sprintf("the inputs of a standalone pipeline file are always `records` (pipeline specification 3.6). To feed it `%s` — a CSV file, for example — "+
					"make the pipeline a composite pipe: an OPENFLANGE.md next to it with `implementation: {type: pipeline, path: <this file>}` that declares the input as `kind: %s`", cons.Kind, cons.Kind)
			}
			c.add(e)
			continue
		}
		if chk.Warn != nil {
			w := errf(chk.Warn.Code, pe.path, "%s → %s: %s", pe.from, pe.to, chk.Warn.Message)
			c.warns = append(c.warns, w)
		}
		plan.Edges = append(plan.Edges, &Edge{From: pe.from, To: pe.to, MediaType: chk.MediaType, Conversion: chk.Conversion})
		if chk.Conversion != "" {
			plan.Conversions = append(plan.Conversions, Conversion{From: pe.from, To: pe.to, Conversion: chk.Conversion, MediaType: chk.MediaType})
		}
		if pe.to.Node != "" {
			if st := states[pe.to.Node]; st.node != nil && st.node.Inputs[pe.to.Port] != nil && st.node.Inputs[pe.to.Port].MediaType == "" {
				st.node.Inputs[pe.to.Port].MediaType = chk.MediaType
			}
		}
	}

	// external ports
	for _, name := range ext.inOrder {
		ep := ext.inputs[name]
		plan.Inputs = append(plan.Inputs, &ExternalPort{Name: name, Kind: ep.port.Kind, Required: ep.port.Required, Enabled: ep.enabled,
			MediaType: ep.port.Media()[0], Port: ep.port})
	}
	for _, name := range ext.outOrder {
		ep := ext.outputs[name]
		xp := &ExternalPort{Name: name, Kind: ep.port.Kind, Required: ep.port.Required, Enabled: ep.enabled, MediaType: ep.port.Media()[0], Port: ep.port}
		if from, ok := outFrom[name]; ok {
			f := from
			xp.From = &f
		}
		plan.Outputs = append(plan.Outputs, xp)
	}

	// 8. parameters, grants, secrets, adapter checks, nested plans
	for _, st := range sorted {
		if st.m == nil || st.node == nil {
			continue
		}
		n, m := st.node, st.m
		fullID := prefix + n.ID
		n.Parameters = c.nodeParams(st, params, f, errf)
		// grants
		// Relative filesystem grants are accepted relative to the pipeline
		// file and, mirroring the pipe's own declaration, relative to the
		// pipe's manifest.
		own := st.def.Grants.Rebase(f.Dir).Union(st.def.Grants.Rebase(m.Dir))
		if !unlimited {
			if over := own.Exceeds(ceiling.Union(c.run)); len(over) > 0 {
				c.add(errf(errs.Permission, safeyaml.Join(st.path, "grants"), "node %q is granted more than its enclosing pipe was granted: %s", n.ID, strings.Join(over, "; ")).
					WithHint("composite children cannot exceed the parent's grants; grant these to the composite pipe instead").WithNode(fullID))
			}
		}
		eff := own.Union(c.run)
		if !unlimited {
			// children additionally inherit what the parent was granted
			eff = eff.Union(ceiling)
		}
		n.Grants = eff
		need := RequiredPermissions(m)
		if pd, ok := st.ad.(adapter.PermissionDeriver); ok {
			need = need.Union(pd.DerivedPermissions(m, adapter.Params(n.Parameters), f.Dir))
		}
		if miss := eff.Missing(need, m.Dir); len(miss) > 0 {
			e := permissionError(m.ID, miss)
			le := errf(e.Code, st.path, "node %q: %s", n.ID, e.Message)
			le.Hint = e.Hint
			c.add(le.WithNode(fullID))
		}
		usedGrants := grantSubset(eff, need)
		n.Grants = usedGrants
		// secrets
		secrets := map[string]string{}
		for name := range st.def.Secrets {
			if !manifest.NameAllowed(m.Permissions.Secrets, name) {
				e := errf(errs.Param, safeyaml.Join(safeyaml.Join(st.path, "secrets"), name), "pipe %s does not declare a secret named %q", m.ID, name)
				c.add(e.WithHint("declared secrets: %s", listOrNone(m.Permissions.Secrets)))
			}
		}
		for _, name := range m.Permissions.Secrets {
			if name == manifest.Wildcard || !manifest.NameAllowed(eff.Secrets, name) {
				continue
			}
			ref := name
			if r, ok := st.def.Secrets[name]; ok {
				ref = r
			}
			v, ok := c.o.Secrets(ref)
			if !ok {
				if !c.o.ValidateOnly {
					c.add(errf(errs.Param, st.path, "secret %q for node %q is not available from the secret provider", ref, n.ID).
						WithHint("export it in the runner's environment; the value is never written to files, arguments or logs").WithNode(fullID))
				}
				continue
			}
			secrets[name] = v
			if n.Secrets == nil {
				n.Secrets = map[string]string{}
			}
			n.Secrets[name] = "***"
		}
		spec := &adapter.Node{ID: fullID, Manifest: m, Params: adapter.Params(n.Parameters), Secrets: secrets, Grants: eff, BaseDir: f.Dir,
			Inputs: map[string]adapter.PortInfo{}, Outputs: map[string]adapter.PortInfo{}}
		for name, p := range n.Inputs {
			spec.Inputs[name] = adapter.PortInfo{Kind: p.Kind, Enabled: p.Enabled, MediaType: p.MediaType, Producers: p.Producers}
		}
		for name, p := range n.Outputs {
			spec.Outputs[name] = adapter.PortInfo{Kind: p.Kind, Enabled: p.Enabled, MediaType: p.MediaType}
		}
		// batch mode: effective settings, tighten-only, adapter support
		bp := safeyaml.Join(st.path, "batch")
		switch {
		case m.Batch == nil && st.def.Batch != nil:
			c.add(errf(errs.Param, bp, "node %q sets `batch`, but pipe %s does not declare batch mode", n.ID, m.ID).
				WithHint("only a pipe that declares `batch` in its manifest receives slices; remove `batch` from the node (to group records with meaning use std:window)").WithNode(fullID))
		case m.Batch != nil:
			eff, berrs := m.Batch.Tighten(st.def.Batch, m.ID)
			for _, e := range berrs {
				le := errf(e.Code, safeyaml.Join(bp, e.Path), "node %q: %s", n.ID, e.Message)
				le.Hint = e.Hint
				c.add(le.WithNode(fullID))
			}
			if ba, ok := st.ad.(adapter.BatchAdapter); !ok || !ba.SupportsBatch(&m.Implementation) {
				what := fmt.Sprintf("%q", m.Implementation.Type)
				if m.Implementation.Language != "" {
					what += fmt.Sprintf(" (%s)", m.Implementation.Language)
				}
				c.add(errf(errs.Unsupported, safeyaml.Join(st.path, "pipe"), "node %q: pipe %s declares batch mode, which this runner does not support for implementation type %s", n.ID, m.ID, what).
					WithHint("the adapter for this implementation does not support batch mode (see `openflange version --capabilities`)").WithNode(fullID))
			}
			if ob := c.o.NodeBatch[fullID]; ob != nil {
				// command-line settings come last and tighten what the node runs with
				holder := m.ID + " declares"
				if st.def.Batch != nil {
					holder = fmt.Sprintf("node %q sets", n.ID)
				}
				cli, cerrs := eff.TightenFrom(ob, holder)
				for _, e := range cerrs {
					le := errs.New(e.Code, "--batch %s: %s", fullID, e.Message).WithNode(fullID)
					le.Hint = e.Hint
					c.add(le)
				}
				eff = cli
			}
			n.Batch = &eff
			spec.Batch = &eff
		}
		if m.Batch == nil && c.o.NodeBatch[fullID] != nil {
			c.add(errs.New(errs.Param, "--batch %s: pipe %s does not declare batch mode", fullID, m.ID).WithNode(fullID).
				WithHint("only a pipe that declares `batch` in its manifest receives slices; `openflange validate --plan` shows which nodes are in batch mode"))
		}
		n.Spec = spec
		before := len(c.errs)
		if m.Implementation.Type == manifest.ImplPipeline {
			sub, path := c.loadSub(m, doc.File, safeyaml.Join(st.path, "pipe"))
			if sub != nil {
				subExt := c.externalFromManifest(m, false)
				for name, ep := range subExt.inputs {
					ep.enabled = n.Inputs[name].Enabled
				}
				for name, ep := range subExt.outputs {
					ep.enabled = n.Outputs[name].Enabled
				}
				c.stack = append(c.stack, path)
				n.Sub = c.file(sub, subExt, n.Parameters, eff, false, fullID+"/", depth+1)
				c.stack = c.stack[:len(c.stack)-1]
				spec.Sub = n.Sub
			}
		}
		if len(c.errs) == before && !c.o.PortsOnly {
			if err := st.ad.Check(c.ctx, spec); err != nil {
				for _, e := range errs.Flatten(err, errs.Runtime) {
					if e.File == "" {
						le := errf(e.Code, st.path, "node %q: %s", n.ID, e.Message)
						le.Hint, le.Details, le.Port = e.Hint, e.Details, e.Port
						e = le
					}
					c.add(e.WithNode(fullID))
				}
			}
		}
		plan.Nodes = append(plan.Nodes, n)
	}
	for _, st := range concatStalls(plan) {
		c.add(errf(errs.Unsupported, safeyaml.Join(safeyaml.Join("nodes."+st.node, "inputs"), "in"),
			"node %q concatenates two branches of the same stream: `%s` and `%s` both descend from %s, so the second branch can only be read after the first has ended while their common source cannot proceed without it being read — the pipeline would stall once the stream exceeds the bounded buffers",
			st.node, st.first, st.second, st.source).WithNode(prefix + st.node).
			WithHint("use `mode: interleave`, or materialise one branch first (for example write it with std:file-sink and concatenate in a second run); OpenFlange never buffers a stream without bound"))
	}
	return plan
}

type concatStall struct{ node, first, second, source string }

// concatStalls finds the `std:merge` nodes in concat mode whose producers
// share an upstream source. Concatenation reads its producers one after the
// other; when two of them are fed by the same node (a broadcast output, or
// two outputs of one node) or the same pipeline input, the common source
// blocks on the branch that is not being read yet as soon as the bounded
// buffers are full, and the first branch never ends: a deadlock. Each such
// node is reported once.
func concatStalls(plan *Plan) []concatStall {
	producers := map[string][]*Edge{} // consumer node → incoming edges
	for _, e := range plan.Edges {
		if e.To.Node != "" {
			producers[e.To.Node] = append(producers[e.To.Node], e)
		}
	}
	// sources returns everything upstream of an endpoint: node ids, and
	// pipeline inputs as "inputs.<name>".
	memo := map[string]map[string]bool{}
	var upstream func(node string) map[string]bool
	upstream = func(node string) map[string]bool {
		if m, ok := memo[node]; ok {
			return m
		}
		m := map[string]bool{node: true}
		memo[node] = m
		for _, e := range producers[node] {
			if e.From.Node == "" {
				m["inputs."+e.From.Port] = true
				continue
			}
			for k := range upstream(e.From.Node) {
				m[k] = true
			}
		}
		return m
	}
	of := func(e *Edge) map[string]bool {
		if e.From.Node == "" {
			return map[string]bool{"inputs." + e.From.Port: true}
		}
		return upstream(e.From.Node)
	}
	describe := func(k string) string {
		if strings.HasPrefix(k, "inputs.") {
			return "pipeline input `" + strings.TrimPrefix(k, "inputs.") + "`"
		}
		return "node `" + k + "`"
	}
	var out []concatStall
	for _, n := range plan.Nodes {
		if n.Resolved == "" || n.Manifest == nil || n.Manifest.Implementation.Name != "std:merge" {
			continue
		}
		if mode, _ := n.Parameters["mode"].(string); mode != "concat" {
			continue
		}
		var ins []*Edge
		for _, e := range producers[n.ID] {
			if e.To.Port == "in" {
				ins = append(ins, e)
			}
		}
		sort.Slice(ins, func(i, j int) bool { return ins[i].To.Index < ins[j].To.Index })
	search:
		for j := 1; j < len(ins); j++ {
			later := of(ins[j])
			for i := 0; i < j; i++ {
				var shared []string
				for k := range of(ins[i]) {
					if later[k] {
						shared = append(shared, k)
					}
				}
				if len(shared) > 0 {
					sort.Strings(shared)
					out = append(out, concatStall{n.ID, ins[i].From.String(), ins[j].From.String(), describe(shared[0])})
					break search
				}
			}
		}
	}
	return out
}

func listOrNone(l []string) string {
	if len(l) == 0 {
		return "(none)"
	}
	return strings.Join(l, ", ")
}

// grantSubset keeps only the part of the effective grant that the pipe
// actually needs, so that plans show (and adapters receive) least privilege
// for name-based classes while path/host lists stay as granted.
func grantSubset(eff, need manifest.Permissions) manifest.Permissions {
	var out manifest.Permissions
	out.Subprocess = eff.Subprocess && need.Subprocess
	if len(need.Network) > 0 {
		out.Network = eff.Network
	}
	if len(need.RemoteData) > 0 {
		out.RemoteData = eff.RemoteData
	}
	if len(need.Filesystem.Read) > 0 {
		out.Filesystem.Read = eff.Filesystem.Read
	}
	if len(need.Filesystem.Write) > 0 {
		out.Filesystem.Write = eff.Filesystem.Write
	}
	for _, e := range need.Environment {
		if manifest.NameAllowed(eff.Environment, e) {
			out.Environment = append(out.Environment, e)
		}
	}
	for _, s := range need.Secrets {
		if manifest.NameAllowed(eff.Secrets, s) {
			out.Secrets = append(out.Secrets, s)
		}
	}
	return out
}

func (c *compiler) producerPort(from Endpoint, states map[string]*nodeState, ext *external) *manifest.Port {
	if from.Node == "" {
		if ep := ext.inputs[from.Port]; ep != nil {
			return ep.port
		}
		return nil
	}
	if st := states[from.Node]; st != nil && st.m != nil {
		return st.m.Outputs[from.Port]
	}
	return nil
}

// topo returns the nodes in a stable topological order, or a cycle.
func topo(order []*nodeState) ([]*nodeState, []string) {
	const (
		white = iota
		grey
		black
	)
	color := map[string]int{}
	byID := map[string]*nodeState{}
	for _, st := range order {
		byID[st.def.ID] = st
	}
	var out []*nodeState
	var stack []string
	var cycle []string
	var visit func(st *nodeState)
	visit = func(st *nodeState) {
		if cycle != nil {
			return
		}
		color[st.def.ID] = grey
		stack = append(stack, st.def.ID)
		for _, dep := range st.deps {
			d := byID[dep]
			if d == nil {
				continue
			}
			switch color[dep] {
			case white:
				visit(d)
			case grey:
				for i, id := range stack {
					if id == dep {
						cycle = append([]string{}, stack[i:]...)
						// reverse into data-flow order
						for l, r := 0, len(cycle)-1; l < r; l, r = l+1, r-1 {
							cycle[l], cycle[r] = cycle[r], cycle[l]
						}
						return
					}
				}
			}
			if cycle != nil {
				return
			}
		}
		stack = stack[:len(stack)-1]
		color[st.def.ID] = black
		out = append(out, st)
	}
	for _, st := range order {
		if color[st.def.ID] == white {
			visit(st)
		}
		if cycle != nil {
			return order, cycle
		}
	}
	return out, nil
}

// nodeParams resolves a node's parameter bindings against its manifest.
func (c *compiler) nodeParams(st *nodeState, enclosing map[string]any, f *File,
	errf func(errs.Code, string, string, ...any) *errs.Error) map[string]any {
	m := st.m
	out := map[string]any{}
	pp := safeyaml.Join(st.path, "parameters")
	for _, name := range sortedKeys(st.def.Parameters) {
		b := st.def.Parameters[name]
		if b.bad {
			continue
		}
		at := safeyaml.Join(pp, name)
		decl, ok := m.Parameters[name]
		if !ok {
			e := errf(errs.Param, at, "pipe %s has no parameter %q", m.ID, name)
			if h := errs.DidYouMean(name, m.ParameterOrder); h != "" {
				e = e.WithHint("%s", h)
			} else {
				e = e.WithHint("parameters of %s: %s", m.ID, listOrNone(m.ParameterOrder))
			}
			c.add(e)
			continue
		}
		var v any
		set := true
		switch b.Kind {
		case BindLiteral:
			v = b.Value
		case BindParam:
			ev, ok := enclosing[b.Name]
			if !ok {
				if _, declared := c.enclosingDecl(f, b.Name); declared || st.def.manifest != nil {
					set = false // optional enclosing parameter without a value
					break
				}
				e := errf(errs.Param, at, "`$param: %s` refers to a parameter the enclosing pipeline does not declare", b.Name)
				c.add(e.WithHint("%s", orElse(errs.DidYouMean(b.Name, sortedKeys(enclosing)), "declare it under the pipeline's (or manifest's) `parameters:`")))
				continue
			}
			v = ev
		case BindEnv:
			if !manifest.NameAllowed(st.def.Grants.Union(c.run).Environment, b.Name) {
				c.add(errf(errs.Permission, at, "`$env: %s` needs the `environment` grant for %s", b.Name, b.Name).
					WithHint("add `grants: {environment: [%s]}` to the node or run with `--grant environment=%s`", b.Name, b.Name))
				continue
			}
			s, ok := c.o.Env(b.Name)
			if !ok {
				c.add(errf(errs.Param, at, "environment variable %s is not set", b.Name))
				continue
			}
			v = s
		case BindExpr:
			if c.o.EvalExpr == nil {
				c.add(errf(errs.Unsupported, at, "`$expr` bindings need a Starlark evaluator, which this runner was built without"))
				continue
			}
			ev, err := c.o.EvalExpr(c.ctx, b.Name, enclosing)
			if err != nil {
				c.add(errf(errs.Param, at, "`$expr` for parameter %q failed: %s", name, errs.As(err, errs.Param).Message))
				continue
			}
			v = ev
		}
		if !set {
			continue
		}
		if b.Kind == BindEnv {
			v = coerce(decl, v)
		}
		nv, perr := decl.Check(v)
		if perr != nil {
			c.add(errf(errs.Param, at, "parameter %q of %s: %s", name, m.ID, perr.Message))
			continue
		}
		out[name] = nv
	}
	for _, name := range m.ParameterOrder {
		if _, ok := out[name]; ok {
			continue
		}
		if _, bound := st.def.Parameters[name]; bound && st.def.Parameters[name].Kind != BindParam {
			continue // an error was already reported
		}
		decl := m.Parameters[name]
		if decl.HasDefault {
			out[name] = decl.Default
		} else if decl.Required && st.def.manifest == nil {
			c.add(errf(errs.Param, st.path, "node %q: missing required parameter %q (%s) of %s", st.def.ID, name, decl.Type, m.ID).
				WithHint("add `parameters: {%s: <value>}` to the node", name))
		}
	}
	return out
}

func orElse(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func (c *compiler) enclosingDecl(f *File, name string) (*manifest.Parameter, bool) {
	p, ok := f.Parameters[name]
	return p, ok
}
