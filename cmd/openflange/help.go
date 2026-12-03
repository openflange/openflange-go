package main

import (
	"fmt"
	"io"
	"strings"
)

func printOverview(u *ui, w io.Writer) {
	b := func(s string) string {
		if w == u.err {
			return u.c(cBold, s)
		}
		return s
	}
	fmt.Fprintf(w, `%s — run, validate and test OpenFlange pipes and pipelines

%s
  openflange <command> [arguments] [flags]

%s
  run         Execute a pipe or pipeline (stdin → stdout by default)
  validate    Check a pipe or pipeline without running it; --plan shows the DAG
  inspect     Show a pipe's contract: ports, parameters, permissions
  test        Run portable tests (tests/*.test.yaml)
  init        Scaffold a new, working pipe
  search      Search the registry index
  resolve     Resolve references and write openflange.lock.yaml
  update      Re-resolve all references, or one
  serve       Serve pipes over the HTTP Pipe Protocol (curl-friendly)
  version     Print the version; --capabilities lists what this runner supports
  completion  Print a shell completion script (bash, zsh, fish)
  help        Show help for a command

%s
  printf '"Alice@Example.COM"\n' | openflange run ./examples/email/normalize-and-mask-email
  openflange validate ./examples/email/normalize-and-mask-email --plan
  openflange inspect ./examples/email/pipes/mask-email
  openflange test ./examples/email
  openflange init ./my-pipe

Data goes to stdout, diagnostics to stderr. Every reporting command accepts
--json. Run `+"`openflange help <command>`"+` for flags and more examples.
`, b("openflange"), b("USAGE"), b("COMMANDS"), b("EXAMPLES"))
}

func printCommandHelp(u *ui, w io.Writer, c *command) {
	fmt.Fprintf(w, "%s\n\nUSAGE\n  %s\n", c.summary, c.usage)
	if c.long != "" {
		fmt.Fprintf(w, "\n%s\n", strings.TrimSpace(c.long))
	}
	writeFlags := func(title string, defs []flagDef) {
		if len(defs) == 0 {
			return
		}
		fmt.Fprintf(w, "\n%s\n", title)
		width := 0
		labels := make([]string, len(defs))
		for i, d := range defs {
			l := "--" + d.name
			if d.short != "" {
				l = "-" + d.short + ", " + l
			} else {
				l = "    " + l
			}
			if d.arg != "" {
				l += " " + d.arg
			}
			labels[i] = l
			if len(l) > width {
				width = len(l)
			}
		}
		for i, d := range defs {
			h := d.help
			if d.def != "" {
				h += " (default: " + d.def + ")"
			}
			if d.repeat {
				h += " (repeatable)"
			}
			fmt.Fprintf(w, "  %-*s  %s\n", width, labels[i], h)
		}
	}
	writeFlags("FLAGS", c.flags)
	writeFlags("GLOBAL FLAGS", globalFlags)
	if len(c.examples) > 0 {
		fmt.Fprintf(w, "\nEXAMPLES\n")
		for _, e := range c.examples {
			fmt.Fprintf(w, "  %s\n", e)
		}
	}
}
