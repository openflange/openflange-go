package main

import (
	"fmt"
	"strings"

	"github.com/openflange/openflange-go/errs"
)

// flagDef describes one command-line flag. Flags may appear before or after
// positional arguments; `--name=value` and `--name value` are both accepted.
type flagDef struct {
	name   string // long name without dashes
	short  string // optional one-letter alias
	arg    string // value placeholder; "" = boolean
	def    string // default shown in help
	help   string
	repeat bool
}

type command struct {
	name     string
	summary  string
	usage    string
	long     string
	flags    []flagDef
	examples []string
	hidden   bool
	run      func(a *app, p *parsed) int
}

type parsed struct {
	pos   []string
	vals  map[string][]string
	bools map[string]bool
}

func (p *parsed) str(name string) string {
	if v := p.vals[name]; len(v) > 0 {
		return v[len(v)-1]
	}
	return ""
}

func (p *parsed) has(name string) bool { return p.bools[name] || len(p.vals[name]) > 0 }

// globalFlags are accepted by every command, with the same meaning.
var globalFlags = []flagDef{
	{name: "json", help: "machine-readable JSON on stdout (stable shape)"},
	{name: "quiet", short: "q", help: "print errors only"},
	{name: "verbose", short: "v", help: "print debug diagnostics"},
	{name: "no-color", help: "disable colour and symbols (also: NO_COLOR)"},
	{name: "help", short: "h", help: "show help for the command"},
}

func (c *command) allFlags() []flagDef {
	return append(append([]flagDef{}, c.flags...), globalFlags...)
}

type usageErr struct{ msg string }

func (e *usageErr) Error() string { return e.msg }

// parseArgs parses args against the command's flags. Unknown flags produce a
// usage error with the nearest match.
func (c *command) parseArgs(args []string) (*parsed, error) {
	p := &parsed{vals: map[string][]string{}, bools: map[string]bool{}}
	defs := c.allFlags()
	find := func(name string, short bool) *flagDef {
		for i := range defs {
			if (!short && defs[i].name == name) || (short && defs[i].short == name) {
				return &defs[i]
			}
		}
		return nil
	}
	names := make([]string, 0, len(defs))
	for _, d := range defs {
		names = append(names, "--"+d.name)
	}
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			p.pos = append(p.pos, args[i+1:]...)
			break
		}
		if a == "-" || !strings.HasPrefix(a, "-") {
			p.pos = append(p.pos, a)
			continue
		}
		var d *flagDef
		name, val, hasVal := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if strings.HasPrefix(a, "--") {
			d = find(name, false)
		} else {
			d = find(name, true)
			if d == nil {
				d = find(name, false) // tolerate -json style
			}
		}
		if d == nil {
			msg := fmt.Sprintf("unknown flag %s for `openflange %s`", strings.SplitN(a, "=", 2)[0], c.name)
			if n := errs.Nearest("--"+name, names); n != "" {
				msg += fmt.Sprintf(" — did you mean %s?", n)
			}
			return nil, &usageErr{msg}
		}
		if d.arg == "" {
			if hasVal && val != "true" && val != "false" {
				return nil, &usageErr{fmt.Sprintf("flag --%s takes no value", d.name)}
			}
			p.bools[d.name] = !hasVal || val == "true"
			continue
		}
		if !hasVal {
			if i+1 >= len(args) {
				return nil, &usageErr{fmt.Sprintf("flag --%s needs a value: --%s %s", d.name, d.name, d.arg)}
			}
			i++
			val = args[i]
		}
		if !d.repeat && len(p.vals[d.name]) > 0 {
			return nil, &usageErr{fmt.Sprintf("flag --%s was given more than once", d.name)}
		}
		p.vals[d.name] = append(p.vals[d.name], val)
	}
	return p, nil
}

// kv splits repeated `name=value` flag values.
func kv(flag string, vals []string) ([][2]string, error) {
	var out [][2]string
	seen := map[string]bool{}
	for _, v := range vals {
		k, val, ok := strings.Cut(v, "=")
		if !ok || k == "" {
			return nil, &usageErr{fmt.Sprintf("--%s expects name=value, got %q", flag, v)}
		}
		if seen[k] {
			return nil, &usageErr{fmt.Sprintf("--%s %s was given more than once", flag, k)}
		}
		seen[k] = true
		out = append(out, [2]string{k, val})
	}
	return out, nil
}
