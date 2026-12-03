package pipeline

import (
	"strconv"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

// Endpoint names one side of an edge.
type Endpoint struct {
	Node  string // "" = the pipeline itself
	Dir   string // "inputs" or "outputs"
	Port  string
	Index int // position among the producers of a variadic input
}

// String renders `inputs.email`, `lowercase.outputs.text`, `mask.inputs.email`
// or `outputs.masked` (with `[i]` for variadic positions > 0).
func (e Endpoint) String() string {
	s := e.Dir + "." + e.Port
	if e.Node != "" {
		s = e.Node + "." + s
	}
	if e.Index > 0 {
		s += "[" + strconv.Itoa(e.Index) + "]"
	}
	return s
}

// MarshalText implements encoding.TextMarshaler.
func (e Endpoint) MarshalText() ([]byte, error) { return []byte(e.String()), nil }

// Key returns the endpoint without the variadic index (identifies a port).
func (e Endpoint) Key() string {
	e.Index = 0
	return e.String()
}

// Plan is the explicit execution plan produced by Compile. It marshals to the
// JSON printed by `openflange validate --plan --json`. A Plan is immutable
// and may be executed any number of times, also concurrently.
type Plan struct {
	// Target is the file or reference the plan was compiled from.
	Target string `json:"target"`
	// Pipe identifies the manifest when the target is a pipe.
	Pipe *PipeInfo `json:"pipe,omitempty"`
	// Inputs and Outputs are the external ports, in declaration order.
	Inputs  []*ExternalPort `json:"inputs"`
	Outputs []*ExternalPort `json:"outputs"`
	// Parameters are the resolved pipeline-level parameters.
	Parameters map[string]any `json:"parameters,omitempty"`
	// Nodes in a topological order.
	Nodes []*Node `json:"nodes"`
	// Edges are the internal connections compiled from consumer-side mappings.
	Edges []*Edge `json:"edges"`
	// Conversions lists every conversion the planner inserted (lossless only).
	Conversions []Conversion `json:"conversions"`
	// Warnings are non-fatal findings such as W_SCHEMA.
	Warnings errs.List `json:"warnings,omitempty"`
}

// PipeInfo identifies a pipe contract.
type PipeInfo struct {
	ID      string `json:"id"`
	Version string `json:"version"`
}

// ExternalPort is a pipeline-level input or output.
type ExternalPort struct {
	Name      string      `json:"name"`
	Kind      stream.Kind `json:"kind"`
	Required  bool        `json:"required"`
	Enabled   bool        `json:"enabled"`
	MediaType string      `json:"mediaType"`
	// From is the producer of a pipeline output (nil for inputs and for
	// declared outputs the pipeline never produces).
	From *Endpoint `json:"from,omitempty"`
	// Port is the full declaration (schema, description).
	Port *manifest.Port `json:"-"`
}

// Node is one planned node execution.
type Node struct {
	ID             string               `json:"id"`
	Pipe           string               `json:"pipe"`               // reference as written
	Resolved       string               `json:"resolved,omitempty"` // exact location
	PipeID         string               `json:"pipeId"`
	Version        string               `json:"version"`
	Adapter        string               `json:"adapter"`
	Implementation string               `json:"implementation"`
	Language       string               `json:"language,omitempty"`
	Location       adapter.Location     `json:"location"`
	Inputs         map[string]*NodePort `json:"inputs"`
	Outputs        map[string]*NodePort `json:"outputs"`
	Parameters     map[string]any       `json:"parameters,omitempty"`
	// Secrets lists the secret names delivered to the node; values are never
	// part of a plan.
	Secrets map[string]string    `json:"secrets,omitempty"`
	Grants  manifest.Permissions `json:"grants,omitzero"`
	// Batch holds the effective batch settings of a node whose pipe declares
	// batch mode: the declared values with the node's `batch` applied. Nil
	// for every other node.
	Batch *manifest.Batch `json:"batch,omitempty"`
	// Sub is the nested plan of a composite node.
	Sub *Plan `json:"plan,omitempty"`

	// Manifest, Impl and Spec are the runtime handles used by the runner.
	Manifest *manifest.Manifest `json:"-"`
	Impl     adapter.Adapter    `json:"-"`
	Spec     *adapter.Node      `json:"-"`
}

// NodePort is the planned state of one node port.
type NodePort struct {
	Kind      stream.Kind `json:"kind"`
	Required  bool        `json:"required"`
	Enabled   bool        `json:"enabled"`
	Discard   bool        `json:"discard,omitempty"` // outputs: drained by the runner
	MediaType string      `json:"mediaType,omitempty"`
	Producers int         `json:"producers,omitempty"` // inputs
	Consumers int         `json:"consumers,omitempty"` // outputs
}

// Edge is one internal connection.
type Edge struct {
	From       Endpoint `json:"from"`
	To         Endpoint `json:"to"`
	MediaType  string   `json:"mediaType"`
	Conversion string   `json:"conversion,omitempty"`
}

// Conversion records a planner-inserted lossless conversion.
type Conversion struct {
	From       Endpoint `json:"from"`
	To         Endpoint `json:"to"`
	Conversion string   `json:"conversion"`
	MediaType  string   `json:"mediaType"`
}

// Input returns the external input with the given name.
func (p *Plan) Input(name string) *ExternalPort {
	for _, e := range p.Inputs {
		if e.Name == name {
			return e
		}
	}
	return nil
}

// Output returns the external output with the given name.
func (p *Plan) Output(name string) *ExternalPort {
	for _, e := range p.Outputs {
		if e.Name == name {
			return e
		}
	}
	return nil
}

// Node returns the node with the given id (top level only).
func (p *Plan) Node(id string) *Node {
	for _, n := range p.Nodes {
		if n.ID == id {
			return n
		}
	}
	return nil
}

// Walk calls fn for every node of the plan and its nested plans, with the
// node's full path ("outer/inner").
func (p *Plan) Walk(fn func(path string, n *Node)) { p.walk("", fn) }

func (p *Plan) walk(prefix string, fn func(string, *Node)) {
	for _, n := range p.Nodes {
		fn(prefix+n.ID, n)
		if n.Sub != nil {
			n.Sub.walk(prefix+n.ID+"/", fn)
		}
	}
}
