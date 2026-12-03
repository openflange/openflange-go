package pipeline

import (
	"encoding/json"
	"sort"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
)

// planJSON is the plan shape of the Pipeline specification, section 6.5
// (schemas/plan-v0.1.schema.json; `batch` holds a node's effective batch
// settings), with additional members: `target`,
// `pipe`, `order` (node ids in execution order), `conversions`, and per node
// `pipeId`, `implementation`, `language`, `grants`, `secrets` and `plan`
// (the nested plan of a composite node).
type planJSON struct {
	Spec        string                   `json:"spec"`
	Target      string                   `json:"target,omitempty"`
	Pipe        *PipeInfo                `json:"pipe,omitempty"`
	Inputs      map[string]*ExternalPort `json:"inputs"`
	Outputs     map[string]*ExternalPort `json:"outputs"`
	Parameters  map[string]any           `json:"parameters,omitempty"`
	Order       []string                 `json:"order"`
	Nodes       map[string]*nodeJSON     `json:"nodes"`
	Edges       []edgeJSON               `json:"edges"`
	Conversions []Conversion             `json:"conversions,omitempty"`
	Warnings    errs.List                `json:"warnings"`
}

type nodeJSON struct {
	Pipe             string                `json:"pipe"`
	Resolved         string                `json:"resolved,omitempty"`
	PipeID           string                `json:"pipeId,omitempty"`
	Version          string                `json:"version,omitempty"`
	Adapter          string                `json:"adapter"`
	Implementation   string                `json:"implementation,omitempty"`
	Language         string                `json:"language,omitempty"`
	Location         string                `json:"location"`
	Parameters       map[string]any        `json:"parameters"`
	EnabledInputs    []string              `json:"enabledInputs"`
	EnabledOutputs   []string              `json:"enabledOutputs"`
	DiscardedOutputs []string              `json:"discardedOutputs,omitempty"`
	Secrets          map[string]string     `json:"secrets,omitempty"`
	Grants           *manifest.Permissions `json:"grants,omitempty"`
	Batch            *manifest.Batch       `json:"batch,omitempty"`
	Sub              *Plan                 `json:"plan,omitempty"`
}

type edgeJSON struct {
	From       string  `json:"from"`
	To         string  `json:"to"`
	MediaType  string  `json:"mediaType"`
	Conversion *string `json:"conversion"`
}

// MarshalJSON renders the plan in the shape of the Pipeline specification
// (section 6.5). Secret values are never part of a plan; bindings appear as
// "<redacted>".
func (p *Plan) MarshalJSON() ([]byte, error) {
	out := planJSON{Spec: Spec, Target: p.Target, Pipe: p.Pipe, Parameters: p.Parameters,
		Inputs: map[string]*ExternalPort{}, Outputs: map[string]*ExternalPort{}, Nodes: map[string]*nodeJSON{},
		Order: []string{}, Edges: []edgeJSON{}, Conversions: p.Conversions, Warnings: p.Warnings}
	if out.Warnings == nil {
		out.Warnings = errs.List{}
	}
	for _, e := range p.Inputs {
		out.Inputs[e.Name] = e
	}
	for _, e := range p.Outputs {
		out.Outputs[e.Name] = e
	}
	for _, n := range p.Nodes {
		nj := &nodeJSON{Pipe: n.Pipe, Resolved: n.Resolved, PipeID: n.PipeID, Version: n.Version, Adapter: n.Adapter,
			Implementation: n.Implementation, Language: n.Language, Location: string(n.Location), Parameters: n.Parameters,
			EnabledInputs: []string{}, EnabledOutputs: []string{}, Batch: n.Batch, Sub: n.Sub}
		if nj.Parameters == nil {
			nj.Parameters = map[string]any{}
		}
		for name, port := range n.Inputs {
			if port.Enabled {
				nj.EnabledInputs = append(nj.EnabledInputs, name)
			}
		}
		for name, port := range n.Outputs {
			if port.Enabled {
				nj.EnabledOutputs = append(nj.EnabledOutputs, name)
			}
			if port.Discard {
				nj.DiscardedOutputs = append(nj.DiscardedOutputs, name)
			}
		}
		sort.Strings(nj.EnabledInputs)
		sort.Strings(nj.EnabledOutputs)
		sort.Strings(nj.DiscardedOutputs)
		if len(n.Secrets) > 0 {
			nj.Secrets = map[string]string{}
			for name := range n.Secrets {
				nj.Secrets[name] = "<redacted>"
			}
		}
		if !n.Grants.IsZero() {
			g := n.Grants
			nj.Grants = &g
		}
		out.Nodes[n.ID] = nj
		out.Order = append(out.Order, n.ID)
	}
	for _, e := range p.Edges {
		ej := edgeJSON{From: e.From.String(), To: e.To.String(), MediaType: e.MediaType}
		if e.Conversion != "" {
			c := e.Conversion
			ej.Conversion = &c
		}
		out.Edges = append(out.Edges, ej)
	}
	return json.Marshal(out)
}
