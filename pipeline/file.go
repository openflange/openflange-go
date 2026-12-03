// Package pipeline parses pipeline files (pipeline.yaml), validates them
// against the pipe manifests they reference and compiles them into an explicit
// execution Plan: nodes, edges, enabled ports, inserted conversions, resolved
// parameters, grants, adapter and execution location per node.
package pipeline

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safeyaml"
	"github.com/openflange/openflange-go/manifest"
)

// Spec identifiers.
const (
	Spec       = "openflange.org/pipeline/v0.1"
	LayoutSpec = "openflange.org/layout/v0.1"
	// FileName is the conventional pipeline file name.
	FileName = "pipeline.yaml"
)

var nodeIDRe = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

// ReservedNodeIDs cannot be used as node ids.
var ReservedNodeIDs = []string{"inputs", "outputs", "params", "env", "std", "builtin"}

// ValidNodeID reports whether s is a syntactically valid, non-reserved node id.
func ValidNodeID(s string) bool {
	if !nodeIDRe.MatchString(s) {
		return false
	}
	for _, r := range ReservedNodeIDs {
		if s == r {
			return false
		}
	}
	return true
}

// File is a parsed pipeline file (syntax only; see Compile for semantics).
type File struct {
	Path string // "" for in-memory files
	Dir  string
	Spec string
	// Parameters are the pipeline's own parameters (standalone pipelines).
	Parameters     map[string]*manifest.Parameter
	ParameterOrder []string
	Nodes          []*NodeDef
	Outputs        []*OutputDef

	doc *safeyaml.Doc
}

// NodeDef is one node instance as written.
type NodeDef struct {
	ID         string
	Pipe       string              // reference, baseline §4
	Inputs     map[string][]Source // consumer-side mappings
	InputOrder []string
	Outputs    map[string]OutputControl
	Parameters map[string]Binding
	Secrets    map[string]string // declared secret name → provider reference
	Grants     manifest.Permissions
	// Batch holds the node's batch settings, which may only tighten what the
	// pipe declares (pipeline/v0.1 section 3.8). Nil when not written.
	Batch *manifest.BatchOverride

	manifest *manifest.Manifest // pre-resolved (synthetic single-pipe plans)
}

// OutputControl is a consumer-side control of a node output.
type OutputControl struct {
	Discard  bool
	Disabled bool // enabled: false
}

// OutputDef maps a pipeline output to its producer.
type OutputDef struct {
	Name string
	From Source
}

// Source is a parsed `<source>`: `inputs.<name>` or `<nodeId>.outputs.<port>`.
type Source struct {
	Raw  string
	Node string // "" = pipeline input
	Port string
	path string // YAML path of the source string
	bad  *errs.Error
}

// BindingKind discriminates parameter bindings.
type BindingKind int

// Parameter binding kinds.
const (
	BindLiteral BindingKind = iota
	BindParam               // {$param: name}
	BindEnv                 // {$env: NAME}
	BindExpr                // {$expr: "<starlark>"}
)

// Binding is a parameter binding as written on a node.
type Binding struct {
	Kind  BindingKind
	Value any    // literal value
	Name  string // parameter name, env name or expression
	bad   bool   // malformed; an error was reported at parse time
}

// ParseSource parses the `<source>` grammar. Errors are E_REF or E_DIRECTION.
func ParseSource(s string) (Source, *errs.Error) {
	src := Source{Raw: s}
	parts := strings.Split(s, ".")
	switch {
	case len(parts) == 2 && parts[0] == "inputs" && manifest.ValidPortName(parts[1]):
		src.Port = parts[1]
		return src, nil
	case len(parts) == 3 && parts[1] == "outputs" && parts[0] != "" && manifest.ValidPortName(parts[2]):
		// the node id is checked against the declared nodes by the compiler
		src.Node, src.Port = parts[0], parts[2]
		return src, nil
	case len(parts) == 3 && parts[1] == "inputs":
		return src, errs.New(errs.Direction, "%q is an input, and inputs cannot be used as a source", s).
			WithHint("a source is `inputs.<name>` (a pipeline input) or `<node>.outputs.<port>`; did you mean `%s.outputs.<port>`?", parts[0])
	case len(parts) == 2 && parts[0] == "outputs":
		return src, errs.New(errs.Direction, "%q is a pipeline output, and outputs cannot be used as a source", s).
			WithHint("a source is `inputs.<name>` (a pipeline input) or `<node>.outputs.<port>`")
	}
	e := errs.New(errs.Ref, "invalid source %q", s)
	if len(parts) == 2 && nodeIDRe.MatchString(parts[0]) {
		return src, e.WithHint("did you mean `%s.outputs.%s`?", parts[0], parts[1])
	}
	return src, e.WithHint("a source is `inputs.<name>` (a pipeline input) or `<node>.outputs.<port>`")
}

// MaxFileSize bounds a pipeline file.
const MaxFileSize = safeyaml.MaxSize

// Load reads and parses a pipeline file.
func Load(path string) (*File, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, errs.List{errs.New(errs.Manifest, "pipeline file %s does not exist", path).At(path, 0, 0)}
	}
	if st.IsDir() {
		return nil, errs.List{errs.New(errs.Manifest, "%s is a directory, not a pipeline file", path).At(path, 0, 0)}
	}
	if st.Size() > MaxFileSize {
		return nil, errs.List{errs.New(errs.Manifest, "pipeline file is %d bytes; the limit is %d", st.Size(), MaxFileSize).At(path, 0, 0)}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errs.List{errs.New(errs.Manifest, "cannot read pipeline file").At(path, 0, 0)}
	}
	f, perr := Parse(data, path)
	if f != nil {
		abs, _ := filepath.Abs(path)
		f.Path = abs
		f.Dir = filepath.Dir(abs)
	}
	return f, perr
}

// Parse parses pipeline file content. All syntax problems are reported
// together as an errs.List; the File is returned whenever the YAML itself
// could be read, so that callers can continue validating.
func Parse(data []byte, file string) (*File, error) {
	doc, err := safeyaml.Parse(data, safeyaml.Options{File: file})
	if err != nil {
		return nil, errs.Flatten(err, errs.Manifest)
	}
	d := &safeyaml.Decoder{Doc: doc, Code: errs.Manifest}
	root, ok := doc.Value.(map[string]any)
	if !ok {
		return nil, errs.List{errs.New(errs.Manifest, "a pipeline file must be a YAML mapping with `nodes`").At(file, 1, 1)}
	}
	f := &File{Path: file, doc: doc}
	if _, has := root["layout"]; has {
		d.Errs = append(d.Errs, doc.Errf(errs.Manifest, "layout", "`layout` is not allowed in a pipeline file").
			WithHint("move visual coordinates to pipeline.layout.yaml next to this file (spec: %s); runners ignore it", LayoutSpec))
		delete(root, "layout")
	}
	if _, has := root["connections"]; has {
		d.Errs = append(d.Errs, doc.Errf(errs.Manifest, "connections", "there is no `connections` section").
			WithHint("connect ports on the consumer side: `nodes.<id>.inputs.<port>: {from: <node>.outputs.<port>}`"))
		delete(root, "connections")
	}
	d.Known(root, "", true, "spec", "parameters", "nodes", "outputs")
	f.Spec = d.Str(root, "", "spec")
	if f.Spec != "" && f.Spec != Spec {
		d.Errf(errs.Manifest, "spec", "unsupported spec %q; this implementation supports %q", f.Spec, Spec)
	}
	if pv, ok := root["parameters"]; ok && pv != nil {
		params, order, perr := manifest.ParametersFromValue(pv, doc.Keys("parameters"))
		f.Parameters, f.ParameterOrder = params, order
		for _, e := range errs.Flatten(perr, errs.Manifest) {
			ne := doc.Errf(e.Code, safeyaml.Join("parameters", e.Path), "%s", e.Message)
			ne.Hint = e.Hint
			d.Errs = append(d.Errs, ne)
		}
	}
	nodes := d.Map(root["nodes"], "nodes")
	if _, has := root["nodes"]; !has {
		d.Errf(errs.Manifest, "", "missing required key %q", "nodes")
	} else if len(nodes) == 0 {
		d.Errf(errs.Manifest, "nodes", "a pipeline needs at least one node")
	}
	for _, id := range doc.Keys("nodes") {
		np := safeyaml.Join("nodes", id)
		for _, r := range ReservedNodeIDs {
			if id == r {
				d.Errs = append(d.Errs, doc.Errf(errs.Reserved, np, "node id %q is reserved", id).
					WithHint("reserved ids: %s; pick another name such as `%s-step`", strings.Join(ReservedNodeIDs, ", "), id))
			}
		}
		if !nodeIDRe.MatchString(id) {
			d.Errf(errs.Manifest, np, "invalid node id %q: start with a lower-case letter, then lower-case letters, digits, `_` or `-` (max 64)", id)
		}
		f.Nodes = append(f.Nodes, parseNode(d, id, nodes[id], np))
	}
	outs := d.Map(root["outputs"], "outputs")
	for _, name := range doc.Keys("outputs") {
		op := safeyaml.Join("outputs", name)
		if !manifest.ValidPortName(name) {
			d.Errf(errs.Manifest, op, "invalid output name %q", name)
		}
		srcs := parseFrom(d, outs[name], op)
		if len(srcs) != 1 {
			if len(srcs) > 1 {
				d.Errs = append(d.Errs, doc.Errf(errs.Duplicate, op, "pipeline output %q has %d producers; an output has exactly one", name, len(srcs)).
					WithHint("combine them with an explicit `std:merge` node"))
			}
			continue
		}
		f.Outputs = append(f.Outputs, &OutputDef{Name: name, From: srcs[0]})
	}
	if len(d.Errs) > 0 {
		return f, d.Errs
	}
	return f, nil
}

func parseFrom(d *safeyaml.Decoder, v any, path string) []Source {
	one := func(s string, p string) Source {
		src, e := ParseSource(s)
		src.path = p
		if e != nil {
			le := d.Doc.Errf(e.Code, p, "%s", e.Message)
			le.Hint = e.Hint
			src.bad = le
			d.Errs = append(d.Errs, le)
		}
		return src
	}
	switch t := v.(type) {
	case string:
		return []Source{one(t, path)}
	case map[string]any:
		d.Known(t, path, false, "from")
		fp := safeyaml.Join(path, "from")
		switch ft := t["from"].(type) {
		case string:
			return []Source{one(ft, fp)}
		case []any:
			var out []Source
			for i, e := range ft {
				s, ok := e.(string)
				if !ok {
					d.Errf(errs.Manifest, safeyaml.Index(fp, i), "expected a source string, got %s", safeyaml.TypeName(e))
					continue
				}
				out = append(out, one(s, safeyaml.Index(fp, i)))
			}
			if len(out) == 0 {
				d.Errf(errs.Manifest, fp, "`from` list is empty")
			}
			return out
		case nil:
			d.Errf(errs.Manifest, path, "missing `from`")
		default:
			d.Errf(errs.Manifest, fp, "`from` must be a source string or a list of sources, got %s", safeyaml.TypeName(ft))
		}
	default:
		d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "expected `{from: <source>}` or a source string, got %s", safeyaml.TypeName(v)).
			WithHint("for example `{from: inputs.email}` or `{from: lowercase.outputs.text}`"))
	}
	return nil
}

func parseNode(d *safeyaml.Decoder, id string, v any, np string) *NodeDef {
	n := &NodeDef{ID: id, Inputs: map[string][]Source{}, Outputs: map[string]OutputControl{}, Parameters: map[string]Binding{}}
	m := d.Map(v, np)
	d.Known(m, np, true, "pipe", "inputs", "outputs", "parameters", "grants", "secrets", "batch")
	n.Pipe = d.ReqStr(m, np, "pipe")
	ip := safeyaml.Join(np, "inputs")
	ins := d.Map(m["inputs"], ip)
	for _, port := range d.Doc.Keys(ip) {
		srcs := parseFrom(d, ins[port], safeyaml.Join(ip, port))
		n.Inputs[port] = srcs
		n.InputOrder = append(n.InputOrder, port)
	}
	op := safeyaml.Join(np, "outputs")
	outs := d.Map(m["outputs"], op)
	for _, port := range d.Doc.Keys(op) {
		pp := safeyaml.Join(op, port)
		om := d.Map(outs[port], pp)
		d.Known(om, pp, false, "discard", "enabled")
		oc := OutputControl{Discard: d.Bool(om, pp, "discard", false), Disabled: !d.Bool(om, pp, "enabled", true)}
		if oc.Discard && oc.Disabled {
			d.Errf(errs.Manifest, pp, "output %q cannot be both discarded and disabled", port)
		}
		n.Outputs[port] = oc
	}
	pp := safeyaml.Join(np, "parameters")
	params := d.Map(m["parameters"], pp)
	for _, name := range d.Doc.Keys(pp) {
		n.Parameters[name] = parseBinding(d, params[name], safeyaml.Join(pp, name))
	}
	if gv, ok := m["grants"]; ok && gv != nil {
		g, gerr := manifest.PermissionsFromValue(gv)
		for _, e := range errs.Flatten(gerr, errs.Manifest) {
			ne := d.Doc.Errf(e.Code, safeyaml.Join(safeyaml.Join(np, "grants"), e.Path), "%s", e.Message)
			ne.Hint = e.Hint
			d.Errs = append(d.Errs, ne)
		}
		n.Grants = g
	}
	if bv, ok := m["batch"]; ok {
		b, berr := manifest.BatchOverrideFromValue(bv)
		for _, e := range errs.Flatten(berr, errs.Manifest) {
			ne := d.Doc.Errf(e.Code, safeyaml.Join(safeyaml.Join(np, "batch"), e.Path), "%s", e.Message)
			ne.Hint = e.Hint
			d.Errs = append(d.Errs, ne)
		}
		n.Batch = b
	}
	sp := safeyaml.Join(np, "secrets")
	secrets := d.Map(m["secrets"], sp)
	for _, name := range d.Doc.Keys(sp) {
		sm, ok := secrets[name].(map[string]any)
		ref, isStr := sm["$secret"].(string)
		if !ok || len(sm) != 1 || !isStr || ref == "" {
			d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, safeyaml.Join(sp, name), "a secret must be written as `{$secret: REF}`").
				WithHint("secret values never appear in files; REF names an entry of the runner's secret provider (an environment variable by default)"))
			continue
		}
		if n.Secrets == nil {
			n.Secrets = map[string]string{}
		}
		n.Secrets[name] = ref
	}
	return n
}

func parseBinding(d *safeyaml.Decoder, v any, path string) Binding {
	m, ok := v.(map[string]any)
	if !ok {
		return Binding{Kind: BindLiteral, Value: v}
	}
	if len(m) != 1 {
		for k := range m {
			if strings.HasPrefix(k, "$") {
				d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "an object with the `$`-prefixed key %q is not a valid parameter value", k).
					WithHint("a binding is an object with exactly one key: `$param`, `$env` or `$expr`"))
				return Binding{Kind: BindLiteral, Value: nil, bad: true}
			}
		}
		return Binding{Kind: BindLiteral, Value: v}
	}
	for k, bv := range m {
		if !strings.HasPrefix(k, "$") {
			break
		}
		s, isStr := bv.(string)
		kind, known := map[string]BindingKind{"$param": BindParam, "$env": BindEnv, "$expr": BindExpr}[k]
		switch {
		case k == "$secret":
			d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "secrets are never parameters").
				WithHint("declare it under the node's `secrets:` as `{$secret: REF}`; it is delivered out of band"))
		case !known:
			d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "unknown parameter binding %q", k).
				WithHint("bindings are `{$param: name}`, `{$env: NAME}` and `{$expr: \"<starlark>\"}`"))
		case !isStr || s == "":
			d.Errf(errs.Manifest, path, "%s needs a non-empty string", k)
		default:
			return Binding{Kind: kind, Name: s}
		}
		return Binding{Kind: BindLiteral, Value: nil, bad: true}
	}
	return Binding{Kind: BindLiteral, Value: v}
}
