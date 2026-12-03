package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
)

var cmdInspect = &command{
	name: "inspect", summary: "Show a pipe's contract",
	usage: "openflange inspect <pipe> [--json]",
	long: `Prints a contract card: what the pipe is, its input and output ports (kind,
schema, required or optional), parameters with defaults, implementation,
the permissions it needs and a one-line command to run it.

<pipe> is a directory containing OPENFLANGE.md, a manifest file, or a
reference such as std:window.`,
	flags: resolveFlags,
	examples: []string{
		"openflange inspect ./examples/email/pipes/mask-email",
		"openflange inspect std:filter",
		"openflange inspect ./examples/email/pipes/lowercase --json | jq .inputs",
	},
	run: runInspect,
}

// inspectJSON is the stable --json shape of `inspect`: the manifest
// definition plus derived facts.
type inspectJSON struct {
	*manifest.Manifest
	Kind          string               `json:"pipeKind"` // pipe | source | sink
	FunctionLike  bool                 `json:"functionLike"`
	InputOrder    []string             `json:"inputOrder"`
	OutputOrder   []string             `json:"outputOrder"`
	Required      manifest.Permissions `json:"requiredPermissions"`
	Location      string               `json:"location,omitempty"`
	RunCommand    string               `json:"run"`
	CardinalityEf string               `json:"effectiveCardinality"`
}

func runInspect(a *app, p *parsed) int {
	u := a.ui
	if len(p.pos) != 1 {
		return u.usageError("inspect", "inspect needs one pipe (a directory, manifest or reference such as std:filter), got %d", len(p.pos))
	}
	target := p.pos[0]
	ctx := context.Background()
	res, err := a.resolver(resolverOpts{target: target, locked: p.bools["locked"], offline: p.bools["offline"], registry: p.str("registry"), credentials: p.vals["credential"]})
	if err != nil {
		return a.fail("inspect", err)
	}
	var m *manifest.Manifest
	location := ""
	kind, path, derr := pipeline.Detect(target)
	switch {
	case derr == nil && kind == pipeline.TargetPipeline:
		return u.usageError("inspect", "%s is a pipeline file without a manifest; use `openflange validate %s --plan` to see its ports and nodes", target, target)
	case derr == nil:
		m, err = manifest.Load(path, manifest.LoadOptions{})
		location = path
	default:
		var r *pipeline.Resolved
		r, err = res.Resolve(ctx, target, u.cwd)
		if r != nil {
			m, location = r.Manifest, r.Location
		}
	}
	if err != nil {
		return a.fail("inspect", err)
	}
	need := pipeline.RequiredPermissions(m)
	runCmd := runLine(m, target)
	if u.jsonOut {
		card := inspectJSON{Manifest: m, Kind: m.PipeKind(), FunctionLike: m.IsFunctionLike(), InputOrder: m.InputOrder, OutputOrder: m.OutputOrder,
			Required: need, Location: location, RunCommand: runCmd, CardinalityEf: cardinality(m)}
		if card.InputOrder == nil {
			card.InputOrder = []string{}
		}
		if card.OutputOrder == nil {
			card.OutputOrder = []string{}
		}
		u.printJSON(u.out, card)
		return 0
	}
	printCard(u, u.out, m, need, location, runCmd)
	return 0
}

func cardinality(m *manifest.Manifest) string {
	if m.OneToOne() {
		return "one-to-one"
	}
	return "any"
}

func printCard(u *ui, w io.Writer, m *manifest.Manifest, need manifest.Permissions, location, runCmd string) {
	bold := func(s string) string {
		if u.outTTY && u.color {
			return cBold + s + cReset
		}
		return s
	}
	title := m.Title
	if title == "" {
		title = m.ID
	}
	fmt.Fprintf(w, "%s  %s@%s", bold(title), m.ID, m.Version)
	tags := []string{m.PipeKind()}
	if m.Maturity != "" {
		tags = append(tags, m.Maturity)
	}
	if m.License != "" {
		tags = append(tags, m.License)
	}
	fmt.Fprintf(w, "  [%s]\n", strings.Join(tags, ", "))
	if m.Description != "" {
		fmt.Fprintf(w, "%s\n", m.Description)
	}
	fmt.Fprintln(w)
	ports := func(label string, order []string, set map[string]*manifest.Port) {
		fmt.Fprintf(w, "%s\n", bold(label))
		if len(order) == 0 {
			fmt.Fprintf(w, "  (none)\n")
			return
		}
		width := 0
		for _, n := range order {
			if len(n) > width {
				width = len(n)
			}
		}
		for _, name := range order {
			pt := set[name]
			req := "required"
			if !pt.Required {
				req = "optional"
			}
			if pt.Variadic {
				req += ", variadic"
			}
			line := fmt.Sprintf("  %-*s  %-7s  %-8s  %s", width, name, pt.Kind, req, schemaSummary(pt.Schema))
			fmt.Fprintln(w, strings.TrimRight(line, " "))
			if pt.Description != "" {
				fmt.Fprintf(w, "  %-*s  %s\n", width, "", pt.Description)
			}
			if len(pt.MediaTypes) > 0 {
				fmt.Fprintf(w, "  %-*s  media types: %s\n", width, "", strings.Join(pt.MediaTypes, ", "))
			}
		}
	}
	ports("INPUTS", m.InputOrder, m.Inputs)
	ports("OUTPUTS", m.OutputOrder, m.Outputs)
	fmt.Fprintf(w, "%s\n", bold("PARAMETERS"))
	if len(m.ParameterOrder) == 0 {
		fmt.Fprintf(w, "  (none)\n")
	}
	width := 0
	for _, n := range m.ParameterOrder {
		if len(n) > width {
			width = len(n)
		}
	}
	for _, name := range m.ParameterOrder {
		pr := m.Parameters[name]
		var facts []string
		switch {
		case pr.HasDefault:
			facts = append(facts, "default "+compactJSON(pr.Default))
		case pr.Required:
			facts = append(facts, "required")
		default:
			facts = append(facts, "optional")
		}
		if pr.Minimum != nil && pr.Maximum != nil {
			facts = append(facts, fmt.Sprintf("%v..%v", *pr.Minimum, *pr.Maximum))
		} else if pr.Minimum != nil {
			facts = append(facts, fmt.Sprintf(">= %v", *pr.Minimum))
		} else if pr.Maximum != nil {
			facts = append(facts, fmt.Sprintf("<= %v", *pr.Maximum))
		}
		if len(pr.Enum) > 0 {
			facts = append(facts, "one of "+compactJSON(pr.Enum))
		}
		fmt.Fprintf(w, "  %-*s  %-7s  %s\n", width, name, pr.Type, strings.Join(facts, ", "))
		if pr.Description != "" {
			fmt.Fprintf(w, "  %-*s  %s\n", width, "", pr.Description)
		}
	}
	fmt.Fprintf(w, "%s\n", bold("BEHAVIOUR"))
	scope := m.Scope
	if scope == "" {
		scope = "record"
	}
	fmt.Fprintf(w, "  scope %s, cardinality %s, %s", scope, cardinality(m), map[bool]string{true: "deterministic", false: "not declared deterministic"}[m.Deterministic])
	if m.IsFunctionLike() {
		fmt.Fprintf(w, " — function-like (usable as a scalar function)")
	}
	fmt.Fprintln(w)
	if b := m.Batch; b != nil {
		how := "one call of `" + m.Implementation.Entrypoint + "` per batch"
		if m.Implementation.Type != manifest.ImplScript || m.Implementation.Language != "starlark" {
			how = "delivery lines: one JSON array per line on stdin, one per line on stdout"
			if in, _, _ := manifest.BatchPlaceholders(m.Implementation.Command); b.File() && in {
				how = "delivery file: the command is started once per batch with an NDJSON file ({batch.input})"
			} else if b.File() {
				how = "delivery file: one NDJSON file per batch, announced on stdin, acknowledged on stdout"
			}
		}
		fmt.Fprintf(w, "  batch mode: %s\n    %s\n", b.String(), how)
	}
	if len(m.Requires) > 0 {
		fmt.Fprintf(w, "  requires features: %s\n", strings.Join(m.Requires, ", "))
	}
	fmt.Fprintf(w, "%s\n", bold("IMPLEMENTATION"))
	im := m.Implementation
	switch im.Type {
	case manifest.ImplBuiltin:
		fmt.Fprintf(w, "  builtin %s (runs in-process)\n", im.Name)
	case manifest.ImplExpression:
		fmt.Fprintf(w, "  %s expression (runs in-process): %s\n", im.Language, clipLine(im.Expression, 100))
	case manifest.ImplScript:
		where := "runs in-process"
		if im.Language != "starlark" {
			where = "runs as a subprocess"
		}
		fmt.Fprintf(w, "  %s script %s (%s)\n", im.Language, im.Path, where)
	case manifest.ImplExecutable:
		fmt.Fprintf(w, "  executable: %s (runs as a subprocess)\n", strings.Join(im.Command, " "))
	case manifest.ImplHTTP:
		fmt.Fprintf(w, "  remote HTTP pipe %s at %s\n", im.Pipe, im.URL)
	case manifest.ImplPipeline:
		fmt.Fprintf(w, "  composite pipeline %s\n", im.Path)
	default:
		fmt.Fprintf(w, "  %s\n", im.Type)
	}
	if line := streamBinding(m); line != "" {
		fmt.Fprintf(w, "  %s\n", line)
	}
	fmt.Fprintf(w, "%s\n", bold("PERMISSIONS NEEDED"))
	perms := permLines(need)
	if len(perms) == 0 {
		fmt.Fprintf(w, "  none\n")
	}
	for _, l := range perms {
		fmt.Fprintf(w, "  %s\n", l)
	}
	if location != "" {
		fmt.Fprintf(w, "%s\n  %s\n", bold("LOCATION"), u.rel(location))
	}
	fmt.Fprintf(w, "%s\n  %s\n", bold("RUN IT"), runCmd)
}

func permLines(p manifest.Permissions) []string {
	var out []string
	star := func(l []string) string {
		for i, v := range l {
			if v == manifest.Wildcard {
				l = append(append([]string{}, l[:i]...), append([]string{"(determined by parameters)"}, l[i+1:]...)...)
			}
		}
		return strings.Join(l, ", ")
	}
	if p.Subprocess {
		out = append(out, "subprocess             --grant subprocess")
	}
	add := func(label, flag string, l []string) {
		if len(l) > 0 {
			out = append(out, fmt.Sprintf("%-22s --grant %s=<value>   %s", label, flag, star(l)))
		}
	}
	add("network", "network", p.Network)
	add("remoteData", "remoteData", p.RemoteData)
	add("filesystem.read", "filesystem.read", p.Filesystem.Read)
	add("filesystem.write", "filesystem.write", p.Filesystem.Write)
	add("environment", "environment", p.Environment)
	add("secrets", "secrets", p.Secrets)
	return out
}

// runLine builds a copy-paste command that runs the pipe.
func runLine(m *manifest.Manifest, target string) string {
	var b strings.Builder
	b.WriteString("openflange run " + shellQuote(target))
	for _, name := range m.ParameterOrder {
		if pr := m.Parameters[name]; pr.Required && !pr.HasDefault {
			b.WriteString(fmt.Sprintf(" --param %s=<%s>", name, pr.Type))
		}
	}
	need := pipeline.RequiredPermissions(m)
	if !need.IsZero() {
		if need.Subprocess && len(permLines(need)) == 1 {
			b.WriteString(" --grant subprocess")
		} else {
			b.WriteString(" --trusted")
		}
	}
	if requiredCount(m.Inputs) > 1 {
		for _, n := range m.InputOrder {
			if m.Inputs[n].Required {
				b.WriteString(fmt.Sprintf(" --input %s=%s%s", n, n, extFor(m.Inputs[n])))
			}
		}
	}
	reqIn, reqOut := 0, 0
	for _, n := range m.InputOrder {
		if m.Inputs[n].Required {
			reqIn++
		}
	}
	for _, n := range m.OutputOrder {
		if m.Outputs[n].Required {
			reqOut++
		}
	}
	if reqOut > 1 {
		for _, n := range m.OutputOrder {
			if m.Outputs[n].Required {
				b.WriteString(fmt.Sprintf(" --output %s=%s%s", n, n, extFor(m.Outputs[n])))
			}
		}
	}
	if len(m.InputOrder) == 1 || reqIn == 1 {
		for _, n := range m.InputOrder {
			if m.Inputs[n].Required || len(m.InputOrder) == 1 {
				b.WriteString(" < input" + extFor(m.Inputs[n]))
				break
			}
		}
	}
	return b.String()
}

func extFor(p *manifest.Port) string {
	switch p.Kind {
	case "text":
		return ".txt"
	case "binary", "batches":
		return ".bin"
	}
	return ".ndjson"
}

func shellQuote(s string) string {
	if strings.ContainsAny(s, " '\"$`\\*?[]{}()<>|&;!~#") {
		return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
	}
	return s
}

func schemaSummary(s *manifest.Schema) string {
	if s == nil {
		return "untyped"
	}
	if s.Path != "" {
		return s.Format + " " + filepath.Base(s.Path)
	}
	if s.Format == "json-schema" {
		if d, ok := s.Definition.(map[string]any); ok {
			if t, ok := d["type"].(string); ok {
				if t == "object" {
					if props, ok := d["properties"].(map[string]any); ok && len(props) > 0 {
						keys := make([]string, 0, len(props))
						for k := range props {
							keys = append(keys, k)
						}
						sortStrings(keys)
						return "object {" + clipLine(strings.Join(keys, ", "), 60) + "}"
					}
				}
				return t
			}
		}
	}
	return s.Format + " " + clipLine(compactJSON(s.Definition), 60)
}

func compactJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

func requiredCount(ports map[string]*manifest.Port) int {
	n := 0
	for _, p := range ports {
		if p.Required {
			n++
		}
	}
	return n
}

// streamBinding describes which ports of a subprocess implementation use the
// standard streams and which the loopback endpoints, e.g. "stdin ← records,
// stdout → kept; loopback endpoints: lookup, dropped". It is "" for
// implementations that do not run as a process.
func streamBinding(m *manifest.Manifest) string {
	stdin, stdout := m.StdStreams()
	im := m.Implementation
	if im.Type != manifest.ImplExecutable && (im.Type != manifest.ImplScript || im.Language == "starlark") {
		return ""
	}
	var parts []string
	if len(m.InputOrder) > 0 {
		if stdin == "" {
			parts = append(parts, "stdin: no port (several inputs, no `stdin` binding)")
		} else {
			parts = append(parts, "stdin ← "+stdin)
		}
	}
	if len(m.OutputOrder) > 0 {
		if stdout == "" {
			parts = append(parts, "stdout: no port (several outputs, no `stdout` binding)")
		} else {
			parts = append(parts, "stdout → "+stdout)
		}
	}
	var rest []string
	for _, n := range m.InputOrder {
		if n != stdin {
			rest = append(rest, n)
		}
	}
	for _, n := range m.OutputOrder {
		if n != stdout {
			rest = append(rest, n)
		}
	}
	s := strings.Join(parts, ", ")
	if len(rest) > 0 {
		s += "; over loopback endpoints: " + strings.Join(rest, ", ")
	}
	return s
}
