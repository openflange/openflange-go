// Package manifest parses and validates OpenFlange pipe manifests
// (OPENFLANGE.md: YAML frontmatter + Markdown body) and discovers the pipes of
// a package directory. Manifests are untrusted input: YAML is parsed under a
// safe profile, relative paths cannot escape the package root, and every
// problem is reported as an *errs.Error carrying a baseline E_* code and a
// source location.
package manifest

import (
	"encoding/json"
	"regexp"

	"github.com/openflange/openflange-go/stream"
)

// Spec identifiers.
const (
	Spec        = "openflange.org/pipe/v0.1"
	PackageSpec = "openflange.org/package/v0.1"
	FileName    = "OPENFLANGE.md"
	IndexName   = "openflange.yaml"
	// AttributionURL is the hyperlink target every manifest body must contain.
	AttributionURL = "https://openflange.org/"
)

// Implementation types.
const (
	ImplBuiltin    = "builtin"
	ImplExpression = "expression"
	ImplScript     = "script"
	ImplExecutable = "executable"
	ImplHTTP       = "http"
	ImplPipeline   = "pipeline"
)

var (
	idRe   = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)
	portRe = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,63}$`)
)

// ValidID reports whether s is a valid pipe id.
func ValidID(s string) bool { return idRe.MatchString(s) }

// ValidPortName reports whether s is a valid port (or parameter) name.
func ValidPortName(s string) bool { return portRe.MatchString(s) }

// Manifest is a parsed pipe manifest. The frontmatter fields marshal to the
// JSON "definition" form used by the HTTP Pipe Protocol.
type Manifest struct {
	Spec          string   `json:"spec"`
	ID            string   `json:"id"`
	Version       string   `json:"version"`
	Title         string   `json:"title,omitempty"`
	Description   string   `json:"description,omitempty"`
	License       string   `json:"license,omitempty"`
	Keywords      []string `json:"keywords,omitempty"`
	Maturity      string   `json:"maturity,omitempty"`
	Scope         string   `json:"scope,omitempty"`
	Requires      []string `json:"requires,omitempty"`
	Cardinality   string   `json:"cardinality,omitempty"` // one-to-one | any (default any)
	Deterministic bool     `json:"deterministic,omitempty"`
	// Batch is non-nil when the pipe declares batch mode (section 5.7).
	Batch          *Batch                `json:"batch,omitempty"`
	Inputs         map[string]*Port      `json:"inputs,omitempty"`
	Outputs        map[string]*Port      `json:"outputs,omitempty"`
	Parameters     map[string]*Parameter `json:"parameters,omitempty"`
	Implementation Implementation        `json:"implementation"`
	Permissions    Permissions           `json:"permissions,omitzero"`
	Extensions     map[string]any        `json:"-"`

	// InputOrder, OutputOrder and ParameterOrder keep declaration order.
	InputOrder     []string `json:"-"`
	OutputOrder    []string `json:"-"`
	ParameterOrder []string `json:"-"`

	// Path is the manifest file ("" for in-memory manifests), Dir its
	// directory and Root the package root that relative paths may not escape.
	Path string `json:"-"`
	Dir  string `json:"-"`
	Root string `json:"-"`
	// Body is the Markdown documentation after the frontmatter.
	Body string `json:"-"`
	// Raw is the complete manifest file content.
	Raw []byte `json:"-"`
}

// Kind of pipe by its ports.
const (
	KindSource = "source"
	KindSink   = "sink"
	KindPipe   = "pipe"
)

// PipeKind returns source, sink or pipe.
func (m *Manifest) PipeKind() string {
	switch {
	case len(m.Inputs) == 0:
		return KindSource
	case len(m.Outputs) == 0:
		return KindSink
	}
	return KindPipe
}

// Cardinality values.
const (
	CardinalityAny      = "any"
	CardinalityOneToOne = "one-to-one"
)

// OneToOne reports whether every input item yields exactly one output item:
// declared `cardinality: one-to-one`, or an expression implementation (which
// is one-to-one by construction) with one input and one output.
func (m *Manifest) OneToOne() bool {
	return m.Cardinality == CardinalityOneToOne ||
		(m.Implementation.Type == ImplExpression && len(m.Inputs) == 1 && len(m.Outputs) == 1)
}

// IsFunctionLike reports whether hosts may call the pipe as a scalar
// function: exactly one input, exactly one output, scope record, cardinality
// one-to-one and deterministic.
func (m *Manifest) IsFunctionLike() bool {
	return len(m.Inputs) == 1 && len(m.Outputs) == 1 && (m.Scope == "" || m.Scope == "record") &&
		m.Cardinality == CardinalityOneToOne && m.Deterministic
}

// StdStreams returns the ports a subprocess implementation binds to standard
// input and standard output ("" = none), following the CLI specification
// (section 3) and the pipe specification (sections 8.3 and 8.4):
//   - an `executable` binds the ports its `stdin` and `stdout` name, by
//     default the sole input and the sole output; with several ports and no
//     binding, none is bound to that stream;
//   - a `script` in r, python or node binds its first-declared input and its
//     first-declared output.
//
// Every other enabled port is reached through the loopback endpoints, and the
// configuration document names each port's transport. For other
// implementation types both results are "".
func (m *Manifest) StdStreams() (stdin, stdout string) {
	im := m.Implementation
	script := false
	switch im.Type {
	case ImplExecutable:
		stdin, stdout = im.Stdin, im.Stdout
	case ImplScript:
		if _, sub := ScriptInterpreters[im.Language]; !sub {
			return "", ""
		}
		script = true
	default:
		return "", ""
	}
	if stdin == "" && len(m.InputOrder) > 0 && (len(m.InputOrder) == 1 || script) {
		stdin = m.InputOrder[0]
	}
	if stdout == "" && len(m.OutputOrder) > 0 && (len(m.OutputOrder) == 1 || script) {
		stdout = m.OutputOrder[0]
	}
	return stdin, stdout
}

// Port describes a named input or output.
type Port struct {
	Name        string      `json:"-"`
	Kind        stream.Kind `json:"kind"`
	Required    bool        `json:"required"`
	Variadic    bool        `json:"variadic,omitempty"`
	Description string      `json:"description,omitempty"`
	Schema      *Schema     `json:"schema,omitempty"`
	MediaTypes  []string    `json:"mediaTypes,omitempty"`
}

// Media returns the port's media types (declared, or the default by kind).
func (p *Port) Media() []string {
	if len(p.MediaTypes) > 0 {
		return p.MediaTypes
	}
	return []string{stream.DefaultMediaType(p.Kind)}
}

// Schema formats.
const (
	SchemaJSON  = "json-schema"
	SchemaArrow = "arrow"
)

// Schema is a port schema: an inline definition or a relative file.
type Schema struct {
	Format     string `json:"format"`
	Definition any    `json:"definition,omitempty"`
	Path       string `json:"path,omitempty"`
}

// Parameter declares one pipe parameter.
type Parameter struct {
	Name        string   `json:"-"`
	Type        string   `json:"type"`
	Default     any      `json:"default,omitempty"`
	HasDefault  bool     `json:"-"`
	Required    bool     `json:"required,omitempty"`
	Description string   `json:"description,omitempty"`
	Enum        []any    `json:"enum,omitempty"`
	Minimum     *float64 `json:"minimum,omitempty"`
	Maximum     *float64 `json:"maximum,omitempty"`
	// MinLength and MaxLength bound string values, in Unicode code points;
	// Pattern is an RE2 regular expression the string must match.
	MinLength *int   `json:"minLength,omitempty"`
	MaxLength *int   `json:"maxLength,omitempty"`
	Pattern   string `json:"pattern,omitempty"`
	pattern   *regexp.Regexp
}

// Implementation is the discriminated implementation binding.
type Implementation struct {
	Type       string            `json:"type"`
	Name       string            `json:"name,omitempty"`       // builtin
	Language   string            `json:"language,omitempty"`   // expression, script
	Expression string            `json:"expression,omitempty"` // expression
	Path       string            `json:"path,omitempty"`       // script, pipeline
	Entrypoint string            `json:"entrypoint,omitempty"` // script
	Command    []string          `json:"command,omitempty"`    // executable
	Stdin      string            `json:"stdin,omitempty"`      // executable
	Stdout     string            `json:"stdout,omitempty"`     // executable
	Env        map[string]string `json:"env,omitempty"`        // executable
	// Usage opts a subprocess implementation (executable, or script in r,
	// python or node) into the usage-reporting endpoint of the CLI protocol
	// (cli/v0.1 section 5.3): the runner then offers `usage.url` in the
	// configuration document. Experimental.
	Usage bool   `json:"usage,omitempty"`
	URL   string `json:"url,omitempty"`  // http
	Pipe  string `json:"pipe,omitempty"` // http
}

// Permissions is both what a pipe declares it needs and what a consumer
// grants.
type Permissions struct {
	Network     []string   `json:"network,omitempty"`
	Filesystem  Filesystem `json:"filesystem,omitzero"`
	Subprocess  bool       `json:"subprocess,omitempty"`
	Environment []string   `json:"environment,omitempty"`
	Secrets     []string   `json:"secrets,omitempty"`
	RemoteData  []string   `json:"remoteData,omitempty"`
}

// Filesystem lists readable and writable paths.
type Filesystem struct {
	Read  []string `json:"read,omitempty"`
	Write []string `json:"write,omitempty"`
}

// IsZero reports whether no filesystem access is listed.
func (f Filesystem) IsZero() bool { return len(f.Read) == 0 && len(f.Write) == 0 }

// IsZero reports whether no permission is listed.
func (p Permissions) IsZero() bool {
	return len(p.Network) == 0 && p.Filesystem.IsZero() && !p.Subprocess &&
		len(p.Environment) == 0 && len(p.Secrets) == 0 && len(p.RemoteData) == 0
}

// Definition returns the manifest as generic JSON (frontmatter as JSON).
func (m *Manifest) Definition() (map[string]any, error) {
	b, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	for k, v := range m.Extensions {
		out[k] = v
	}
	return out, nil
}
