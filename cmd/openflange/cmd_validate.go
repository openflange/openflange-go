package main

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/pipeline"
)

var cmdValidate = &command{
	name: "validate", summary: "Check a pipe or pipeline without running it",
	usage: "openflange validate [pipe|pipeline] [--plan] [--json] [flags]",
	long: `Compiles the target (default: the current directory) and reports every error
and warning in one pass, each with its code, location and a suggestion.
Nothing is executed.

A pipeline is validated under the grants given with --grant/--trusted, so
without them nodes that rely on run-level grants report E_PERMISSION. A single
pipe is validated on its own, assuming its consumer grants what it declares.

--json prints {"valid": bool, "errors": [...], "warnings": [...], "plan": {...}}
on stdout (plan only with --plan). Exit status: 0 valid, 2 invalid.`,
	flags: append(append([]flagDef{
		{name: "plan", help: "print the execution plan: nodes, adapters, edges, media types, conversions"},
		{name: "param", arg: "k=v", repeat: true, help: "set a parameter of the target"},
		batchFlag,
	}, grantFlags...), resolveFlags...),
	examples: []string{
		"openflange validate ./examples/email/normalize-and-mask-email",
		"openflange validate ./examples/email/normalize-and-mask-email-branching --plan",
		"openflange validate ./pipeline.yaml --plan --json | jq .edges",
		"openflange validate ./pipeline.yaml --grant subprocess --grant network=api.example.com:443",
		"openflange validate ./examples/batch-python --plan --batch 50",
	},
	run: runValidate,
}

// validateJSON is the stable --json shape of `validate`.
type validateJSON struct {
	Valid    bool           `json:"valid"`
	Errors   []*errs.Error  `json:"errors"`
	Warnings []*errs.Error  `json:"warnings"`
	Plan     *pipeline.Plan `json:"plan,omitempty"`
}

func runValidate(a *app, p *parsed) int {
	u := a.ui
	target := "."
	if len(p.pos) > 1 {
		return u.usageError("validate", "validate takes one target, got %d", len(p.pos))
	}
	if len(p.pos) == 1 {
		target = p.pos[0]
	}
	grants, err := parseGrants(p)
	if err != nil {
		return a.fail("validate", err)
	}
	params, err := parseParams(p)
	if err != nil {
		return a.fail("validate", err)
	}
	batchSelf, batchNodes, err := parseBatch(p)
	if err != nil {
		return a.fail("validate", err)
	}
	trusted := p.bools["trusted"]
	if trusted {
		a.trustedNotice()
	}
	ctx := context.Background()
	finish := func(plan *pipeline.Plan, err error, notes []string) int {
		list := errs.Flatten(err, errs.Manifest)
		var warns errs.List
		if plan != nil {
			warns = plan.Warnings
		}
		if u.jsonOut {
			out := validateJSON{Valid: len(list) == 0, Errors: list, Warnings: warns}
			if out.Errors == nil {
				out.Errors = errs.List{}
			}
			if out.Warnings == nil {
				out.Warnings = errs.List{}
			}
			if p.bools["plan"] && len(list) == 0 {
				out.Plan = plan
			}
			u.printJSON(u.out, out)
		} else {
			if len(warns) > 0 && !u.quiet {
				u.printDiagnostics(warns, "warning")
			}
			if len(list) > 0 {
				u.printDiagnostics(list, "error")
				files := map[string]bool{}
				for _, e := range list {
					files[e.File] = true
				}
				u.errf("%s\n", u.c(cBold+cRed, fmt.Sprintf("invalid: %d %s in %d %s", len(list), plural(len(list), "error", "errors"), len(files), plural(len(files), "file", "files"))))
			} else {
				if p.bools["plan"] {
					printPlan(u, u.out, plan, "")
				}
				for _, n := range notes {
					u.infof("%s %s\n", u.c(cDim, "note:"), n)
				}
				nodes := 0
				plan.Walk(func(string, *pipeline.Node) { nodes++ })
				msg := fmt.Sprintf("%s %s (%d %s, %d %s", u.c(cBold+cGreen, u.sym("✓ valid:", "valid:")), target, nodes, plural(nodes, "node", "nodes"), len(plan.Edges), plural(len(plan.Edges), "edge", "edges"))
				if len(warns) > 0 {
					msg += fmt.Sprintf(", %d %s", len(warns), plural(len(warns), "warning", "warnings"))
				}
				u.infof("%s)\n", msg)
			}
		}
		if len(list) > 0 {
			return 2
		}
		return 0
	}
	res, err := a.resolver(resolverOpts{target: target, locked: p.bools["locked"], offline: p.bools["offline"], registry: p.str("registry"), credentials: p.vals["credential"]})
	if err != nil {
		return finish(nil, err, nil)
	}
	if p.bools["locked"] {
		if err := res.Verify(ctx, []string{target}); err != nil {
			return finish(nil, err, nil)
		}
	}
	kind, _, _ := pipeline.Detect(target)
	isPipe := kind != pipeline.TargetPipeline
	copts := openflange.CompileOptions{Params: params, CoerceParams: true, Grants: grants, Trusted: trusted, ValidateOnly: true,
		AssumeTargetGrants: isPipe && !trusted, Batch: batchSelf, NodeBatch: batchNodes}
	plan, err := a.engine().Compile(ctx, target, copts)
	// A pipe is valid even when its required parameters have no value yet.
	var notes []string
	if err != nil && isPipe {
		var rest errs.List
		var missing []string
		for _, e := range errs.Flatten(err, errs.Manifest) {
			if name, ok := e.Details["missingParameter"].(string); ok {
				missing = append(missing, name)
				continue
			}
			rest = append(rest, e)
		}
		if len(missing) > 0 {
			// without the value the implementation's own parameter checks
			// cannot succeed either; those are consequences, not findings
			kept := rest[:0]
			for _, e := range rest {
				if e.Code != errs.Param {
					kept = append(kept, e)
				}
			}
			rest = kept
		}
		if len(missing) > 0 {
			if len(rest) == 0 {
				// re-validate the manifest alone
				err = nil
				notes = append(notes, fmt.Sprintf("required %s %s not set, so the implementation was not checked with values; pass --param to validate fully",
					plural(len(missing), "parameter", "parameters"), "`"+strings.Join(missing, "`, `")+"`"))
				plan = &pipeline.Plan{Target: target}
			} else {
				err = rest
			}
		}
	}
	return finish(plan, err, notes)
}

// printPlan renders a plan as a readable text DAG.
func printPlan(u *ui, w io.Writer, plan *pipeline.Plan, indent string) {
	if indent == "" {
		head := "PLAN " + plan.Target
		if plan.Pipe != nil {
			head += fmt.Sprintf("  (pipe %s@%s)", plan.Pipe.ID, plan.Pipe.Version)
		}
		fmt.Fprintln(w, head)
	}
	port := func(e *pipeline.ExternalPort) string {
		s := fmt.Sprintf("%s  %s", e.Name, e.Kind)
		if !e.Required {
			s += "  optional"
		}
		if !e.Enabled {
			s += "  (not connected)"
		}
		if e.From != nil {
			s += "  <- " + e.From.String()
		}
		return s
	}
	fmt.Fprintf(w, "%sINPUTS\n", indent)
	for _, e := range plan.Inputs {
		fmt.Fprintf(w, "%s  %s\n", indent, port(e))
	}
	if len(plan.Inputs) == 0 {
		fmt.Fprintf(w, "%s  (none)\n", indent)
	}
	fmt.Fprintf(w, "%sNODES (execution order)\n", indent)
	consumers := map[string][]string{}
	producers := map[string][]string{}
	for _, e := range plan.Edges {
		label := e.To.String()
		if e.Conversion != "" {
			label += " [" + e.Conversion + "]"
		}
		consumers[e.From.Key()] = append(consumers[e.From.Key()], label)
		producers[e.To.Key()] = append(producers[e.To.Key()], e.From.String())
	}
	for i, n := range plan.Nodes {
		ref := n.Pipe
		id := n.PipeID
		if n.Version != "" {
			id += "@" + n.Version
		}
		fmt.Fprintf(w, "%s  %d. %s  %s  [%s, %s]\n", indent, i+1, n.ID, ref, n.Adapter, n.Location)
		if id != "" && id != ref {
			fmt.Fprintf(w, "%s       pipe    %s\n", indent, id)
		}
		if len(n.Parameters) > 0 {
			keys := make([]string, 0, len(n.Parameters))
			for k := range n.Parameters {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			var kvs []string
			for _, k := range keys {
				kvs = append(kvs, fmt.Sprintf("%s=%s", k, compactJSON(n.Parameters[k])))
			}
			fmt.Fprintf(w, "%s       params  %s\n", indent, strings.Join(kvs, " "))
		}
		if n.Batch != nil {
			fmt.Fprintf(w, "%s       batch   %s\n", indent, n.Batch.String())
		}
		for _, name := range sortedPortNames(n.Inputs) {
			np := n.Inputs[name]
			key := pipeline.Endpoint{Node: n.ID, Dir: "inputs", Port: name}.Key()
			src := strings.Join(producers[key], ", ")
			if !np.Enabled {
				src = "(not connected)"
			}
			fmt.Fprintf(w, "%s       in      %s <- %s\n", indent, name, src)
		}
		for _, name := range sortedPortNames(n.Outputs) {
			np := n.Outputs[name]
			key := pipeline.Endpoint{Node: n.ID, Dir: "outputs", Port: name}.Key()
			dst := strings.Join(consumers[key], ", ")
			switch {
			case !np.Enabled:
				dst = "(not connected)"
			case np.Discard && dst == "":
				dst = "(discarded by the runner)"
			}
			fmt.Fprintf(w, "%s       out     %s -> %s\n", indent, name, dst)
		}
		if n.Sub != nil {
			printPlan(u, w, n.Sub, indent+"       | ")
		}
	}
	fmt.Fprintf(w, "%sOUTPUTS\n", indent)
	for _, e := range plan.Outputs {
		fmt.Fprintf(w, "%s  %s\n", indent, port(e))
	}
	if indent == "" {
		fmt.Fprintf(w, "EDGES\n")
		for _, e := range plan.Edges {
			conv := ""
			if e.Conversion != "" {
				conv = "  conversion: " + e.Conversion
			}
			fmt.Fprintf(w, "  %s -> %s  %s%s\n", e.From, e.To, e.MediaType, conv)
		}
		if len(plan.Conversions) == 0 {
			fmt.Fprintf(w, "CONVERSIONS\n  (none)\n")
		}
	}
}

func sortedPortNames(m map[string]*pipeline.NodePort) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
