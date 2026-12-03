package main

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/registry"
	"github.com/openflange/openflange-go/resolve"
)

func sortStrings(s []string) { sort.Strings(s) }

// ---------------------------------------------------------------- version

var cmdVersion = &command{
	name: "version", summary: "Print the version", usage: "openflange version [--capabilities] [--json]",
	long: `With --capabilities, lists the supported specification versions, adapters and
languages (with availability on this machine), standard pipes and features.`,
	flags:    []flagDef{{name: "capabilities", help: "list what this runner supports"}},
	examples: []string{"openflange version", "openflange version --capabilities", "openflange version --capabilities --json | jq .features"},
	run: func(a *app, p *parsed) int {
		u := a.ui
		type versionJSON struct {
			Version      string `json:"version"`
			Go           string `json:"go"`
			OS           string `json:"os"`
			Arch         string `json:"arch"`
			Capabilities any    `json:"capabilities,omitempty"`
		}
		v := versionJSON{Version: openflange.Version, Go: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH}
		if !p.bools["capabilities"] {
			if u.jsonOut {
				u.printJSON(u.out, v)
			} else {
				fmt.Fprintf(u.out, "openflange %s (%s %s/%s)\n", v.Version, v.Go, v.OS, v.Arch)
			}
			return 0
		}
		caps := a.engine().Capabilities()
		if u.jsonOut {
			v.Capabilities = caps
			u.printJSON(u.out, v)
			return 0
		}
		fmt.Fprintf(u.out, "openflange %s (%s %s/%s)\n\nSPECIFICATIONS\n", v.Version, v.Go, v.OS, v.Arch)
		for _, s := range caps.Specs {
			fmt.Fprintf(u.out, "  %s\n", s)
		}
		fmt.Fprintf(u.out, "ADAPTERS\n")
		tw := tabwriter.NewWriter(u.out, 0, 4, 2, ' ', 0)
		for _, c := range caps.Adapters {
			avail := "available"
			if !c.Available {
				avail = "unavailable"
			}
			what := c.Type
			if c.Language != "" {
				what += " (" + c.Language + ")"
			}
			fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\n", c.Adapter, what, c.Location, avail, c.Detail)
		}
		tw.Flush()
		fmt.Fprintf(u.out, "FEATURES\n")
		feats := make([]string, 0, len(caps.Features))
		for f := range caps.Features {
			feats = append(feats, f)
		}
		sort.Strings(feats)
		for _, f := range feats {
			fmt.Fprintf(u.out, "  %-26s %s\n", f, map[bool]string{true: "yes", false: "no"}[caps.Features[f]])
		}
		fmt.Fprintf(u.out, "STANDARD PIPES (%d)\n  %s\n", len(caps.Std), wrap(strings.Join(caps.Std, ", "), 76, "  "))
		return 0
	},
}

func wrap(s string, width int, indent string) string {
	var b strings.Builder
	col := 0
	for i, w := range strings.Fields(s) {
		if i > 0 {
			if col+1+len(w) > width {
				b.WriteString("\n" + indent)
				col = 0
			} else {
				b.WriteByte(' ')
				col++
			}
		}
		b.WriteString(w)
		col += len(w)
	}
	return b.String()
}

// ------------------------------------------------------------------ serve

var cmdServe = &command{
	name: "serve", summary: "Serve over the HTTP Pipe Protocol (not yet implemented)",
	usage: "openflange serve <pipe|pipeline|dir> [--addr 127.0.0.1:8080]",
	long: `Planned: serve the target with the HTTP Pipe Protocol
(https://openflange.org/http/v0.1). This build does not include the server.
When it does, the bearer token is read from OPENFLANGE_SERVE_TOKEN (preferred,
because command-line arguments are visible to other local users) or --token.`,
	flags: []flagDef{
		{name: "addr", arg: "host:port", def: "127.0.0.1:8080", help: "listen address"},
		{name: "token", arg: "token", help: "bearer token (prefer the OPENFLANGE_SERVE_TOKEN environment variable)"},
	},
	run: func(a *app, p *parsed) int {
		if a.ui.jsonOut {
			a.ui.printJSON(a.ui.out, jsonErrors{Errors: errs.List{errs.New(errs.Unsupported, "openflange serve is not yet implemented")}})
			return 2
		}
		a.ui.errf("openflange serve: not yet implemented\n  %s the HTTP Pipe Protocol server is planned; use `openflange run` to execute pipes locally\n", a.ui.c(cBold+cCyan, "hint:"))
		return 2
	},
}

// ----------------------------------------------------------------- search

var cmdSearch = &command{
	name: "search", summary: "Search the registry index", usage: "openflange search <query> [--registry url|path] [--json]",
	long: `Searches names, keywords, titles and descriptions of the registry index.
The default registry (` + registry.DefaultURL + `) is not live yet: pass
--registry or set OPENFLANGE_REGISTRY to a local index.json to search offline.`,
	flags: []flagDef{
		{name: "registry", arg: "url|path", def: "$OPENFLANGE_REGISTRY", help: "registry index to search"},
		{name: "limit", arg: "n", def: "20", help: "maximum number of results"},
		{name: "language", arg: "name", help: "only pipes implemented in this language"},
		{name: "license", arg: "spdx", help: "only pipes with this licence"},
		{name: "include-deprecated", help: "include deprecated pipes"},
	},
	examples: []string{"openflange search email --registry ./registry/index.json", "openflange search mask --language starlark --json"},
	run: func(a *app, p *parsed) int {
		u := a.ui
		limit := 20
		if s := p.str("limit"); s != "" {
			n, err := strconv.Atoi(s)
			if err != nil || n < 1 {
				return u.usageError("search", "--limit expects a positive number, got %q", s)
			}
			limit = n
		}
		loc := registry.Location(p.str("registry"))
		idx, err := registry.Load(context.Background(), loc)
		if err != nil {
			return a.fail("search", err)
		}
		res := idx.Search(registry.Query{Text: strings.Join(p.pos, " "), Language: p.str("language"), License: p.str("license"),
			IncludeDeprecated: p.bools["include-deprecated"], Limit: limit})
		if u.jsonOut {
			if res == nil {
				res = []registry.Result{}
			}
			u.printJSON(u.out, struct {
				Registry string            `json:"registry"`
				Query    string            `json:"query"`
				Results  []registry.Result `json:"results"`
			}{loc, strings.Join(p.pos, " "), res})
			return 0
		}
		if len(res) == 0 {
			u.infof("no pipes match %q in %s\n", strings.Join(p.pos, " "), loc)
			return 0
		}
		tw := tabwriter.NewWriter(u.out, 0, 4, 2, ' ', 0)
		fmt.Fprintf(tw, "PIPE\tVERSION\tLICENSE\tDESCRIPTION\n")
		for _, r := range res {
			desc := r.Description
			if desc == "" {
				desc = r.Title
			}
			fmt.Fprintf(tw, "%s/%s\t%s\t%s\t%s\n", r.Publisher, r.Name, r.Latest, r.License, clipLine(desc, 70))
		}
		tw.Flush()
		u.infof("%d %s; inspect one with `openflange inspect <publisher>/<name> --registry %s`\n", len(res), plural(len(res), "result", "results"), loc)
		return 0
	},
}

// --------------------------------------------------------- resolve/update

var cmdResolve = &command{
	name: "resolve", summary: "Resolve references and write openflange.lock.yaml",
	usage: "openflange resolve [pipe|pipeline|dir]... [--json]",
	long: `Resolves every pipe reference of the targets (default: every pipe and pipeline
of the project in the current directory), transitively, and creates or
completes openflange.lock.yaml in the project root. Existing entries stay
pinned; use ` + "`openflange update`" + ` to move them. Nothing is executed.`,
	flags:    []flagDef{resolveFlags[1], resolveFlags[2]},
	examples: []string{"openflange resolve", "openflange resolve ./pipeline.yaml", "openflange run ./pipeline.yaml --locked"},
	run:      func(a *app, p *parsed) int { return runLock(a, p, "resolve") },
}

var cmdUpdate = &command{
	name: "update", summary: "Re-resolve all references, or one",
	usage: "openflange update [ref]... [--json]",
	long: `Re-resolves the references of the project to the newest versions they allow
and rewrites openflange.lock.yaml. With arguments, only those references (as
written in a pipeline file, or as lock keys) and what they reach are moved.`,
	flags:    []flagDef{resolveFlags[1], resolveFlags[2]},
	examples: []string{"openflange update", "openflange update npm:@acme/pipes"},
	run:      func(a *app, p *parsed) int { return runLock(a, p, "update") },
}

// projectTargets lists the manifests and standalone pipeline files of a
// project directory.
func projectTargets(root string) []string {
	var out []string
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if name := d.Name(); path != root && (strings.HasPrefix(name, ".") || name == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		switch d.Name() {
		case manifest.FileName:
			out = append(out, filepath.Dir(path))
		case pipeline.FileName:
			if !pathExists(filepath.Join(filepath.Dir(path), manifest.FileName)) {
				out = append(out, path)
			}
		}
		return nil
	})
	sort.Strings(out)
	return out
}

func runLock(a *app, p *parsed, name string) int {
	u := a.ui
	ctx := context.Background()
	var targets, refs []string
	if name == "resolve" {
		targets = p.pos
	} else {
		refs = p.pos
	}
	anchor := u.cwd
	if len(targets) > 0 {
		anchor = targets[0]
		for _, t := range targets {
			if !pathExists(t) {
				return u.usageError(name, "%s does not exist", t)
			}
		}
	}
	r, err := a.resolver(resolverOpts{target: anchor, offline: p.bools["offline"], registry: p.str("registry")})
	if err != nil {
		return a.fail(name, err)
	}
	if len(targets) == 0 {
		targets = projectTargets(r.Root)
		if len(targets) == 0 {
			return u.usageError(name, "no OPENFLANGE.md or pipeline.yaml found under %s; run this in a project directory or name a target", u.rel(r.Root))
		}
	}
	before := map[string]string{}
	if r.Lock != nil {
		for k, d := range r.Lock.Dependencies {
			before[k] = d.Resolved + "|" + d.Version + "|" + d.Integrity
		}
	}
	var lock *resolve.Lockfile
	if name == "resolve" {
		lock, err = r.LockAll(ctx, targets)
	} else {
		lock, err = r.Update(ctx, targets, refs...)
	}
	if err != nil {
		return a.fail(name, err)
	}
	if lock.Path == "" {
		lock.Path = filepath.Join(r.Root, resolve.LockFileName)
	}
	if err := lock.Save(); err != nil {
		return a.fail(name, errs.New(errs.Lock, "cannot write %s: %s", u.rel(lock.Path), osReason(err)))
	}
	added, changed := 0, 0
	keys := make([]string, 0, len(lock.Dependencies))
	for k, d := range lock.Dependencies {
		keys = append(keys, k)
		if old, ok := before[k]; !ok {
			added++
		} else if old != d.Resolved+"|"+d.Version+"|"+d.Integrity {
			changed++
		}
	}
	sort.Strings(keys)
	if u.jsonOut {
		type dep struct {
			Ref       string `json:"ref"`
			Resolved  string `json:"resolved"`
			Version   string `json:"version"`
			Integrity string `json:"integrity"`
		}
		deps := []dep{}
		for _, k := range keys {
			d := lock.Dependencies[k]
			deps = append(deps, dep{k, d.Resolved, d.Version, d.Integrity})
		}
		u.printJSON(u.out, struct {
			Lockfile     string `json:"lockfile"`
			Added        int    `json:"added"`
			Changed      int    `json:"changed"`
			Dependencies []dep  `json:"dependencies"`
		}{lock.Path, added, changed, deps})
		return 0
	}
	if u.verbose {
		for _, k := range keys {
			d := lock.Dependencies[k]
			u.errf("  %-40s %s  %s\n", k, d.Version, d.Resolved)
		}
	}
	u.infof("%s %d %s locked in %s (%d added, %d changed)\n", u.c(cBold+cGreen, u.sym("✓", "ok:")), len(keys), plural(len(keys), "reference", "references"), u.rel(lock.Path), added, changed)
	return 0
}

// ------------------------------------------------------------------- init

var idRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

var cmdInit = &command{
	name: "init", summary: "Scaffold a new, working pipe",
	usage: "openflange init [dir]",
	long: `Creates a minimal pipe in dir (default: the current directory): OPENFLANGE.md
with a Starlark expression and the attribution link, and a test file. Existing
files are never overwritten. The directory name becomes the pipe id.`,
	examples: []string{"openflange init ./shout", "openflange test ./shout", `printf '"hello"\n' | openflange run ./shout`},
	run: func(a *app, p *parsed) int {
		u := a.ui
		dir := "."
		if len(p.pos) > 1 {
			return u.usageError("init", "init takes one directory, got %d", len(p.pos))
		}
		if len(p.pos) == 1 {
			dir = p.pos[0]
		}
		abs, err := filepath.Abs(dir)
		if err != nil {
			return u.usageError("init", "invalid directory %q", dir)
		}
		id := strings.ToLower(filepath.Base(abs))
		id = strings.Trim(regexp.MustCompile(`[^a-z0-9-]+`).ReplaceAllString(id, "-"), "-")
		if !idRe.MatchString(id) {
			id = "my-pipe"
		}
		mpath := filepath.Join(abs, manifest.FileName)
		tpath := filepath.Join(abs, "tests", id+".test.yaml")
		for _, f := range []string{mpath, tpath} {
			if pathExists(f) {
				u.errf("%s %s already exists; nothing was written\n  %s choose another directory: `openflange init ./<name>`\n", u.c(cBold+cRed, "error:"), u.rel(f), u.c(cBold+cCyan, "hint:"))
				return 2
			}
		}
		if err := os.MkdirAll(filepath.Join(abs, "tests"), 0o755); err != nil {
			return a.fail("init", errs.New(errs.Runtime, "cannot create %s: %s", u.rel(abs), osReason(err)))
		}
		title := strings.ToUpper(id[:1]) + strings.ReplaceAll(id[1:], "-", " ")
		man := fmt.Sprintf(initManifest, id, title, title)
		test := initTest
		for path, content := range map[string]string{mpath: man, tpath: test} {
			f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
			if err != nil {
				return a.fail("init", errs.New(errs.Runtime, "cannot write %s: %s", u.rel(path), osReason(err)))
			}
			_, werr := f.WriteString(content)
			if cerr := f.Close(); werr != nil || cerr != nil {
				return a.fail("init", errs.New(errs.Runtime, "cannot write %s", u.rel(path)))
			}
		}
		shown := shellQuote(dir)
		if u.jsonOut {
			u.printJSON(u.out, map[string]any{"id": id, "created": []string{mpath, tpath}})
			return 0
		}
		u.infof("%s created pipe %q\n  %s\n  %s\n\nNext:\n  openflange test %s\n  printf '\"hello\"\\n' | openflange run %s\n",
			u.c(cBold+cGreen, u.sym("✓", "ok:")), id, u.rel(mpath), u.rel(tpath), shown, shown)
		return 0
	},
}

const initManifest = `---
spec: openflange.org/pipe/v0.1
id: %s
version: 0.1.0
title: %s
description: Upper-cases each string. Replace the expression with your own logic.
license: Apache-2.0
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
inputs:
  text:
    schema: {format: json-schema, definition: {type: string}}
outputs:
  text:
    schema: {format: json-schema, definition: {type: string}}
implementation:
  type: expression
  language: starlark
  expression: text.upper()
---
# %s

Upper-cases each string of the input stream.

` + "```sh" + `
printf '"hello"\n' | openflange run .
# "HELLO"
` + "```" + `

The expression is Starlark; the input item is bound to the name of the input
port (` + "`text`" + `). For logic that needs several statements, parameters or more
than one output, switch to ` + "`type: script`" + ` with a ` + "`.star`" + ` file.

Implements the [OpenFlange](https://openflange.org/) specification.
`

const initTest = `spec: openflange.org/test/v0.1
tests:
  - name: upper-cases strings
    inputs:
      text: {values: ["hello", "Wörld"]}
    expect:
      outputs:
        text: {values: ["HELLO", "WÖRLD"]}
  - name: an empty stream stays empty
    inputs:
      text: {values: []}
    expect:
      outputs:
        text: {count: 0}
`

// ------------------------------------------------------------- completion

var cmdCompletion = &command{
	name: "completion", summary: "Print a shell completion script", usage: "openflange completion bash|zsh|fish",
	examples: []string{
		"source <(openflange completion bash)",
		"openflange completion zsh > \"${fpath[1]}/_openflange\"",
		"openflange completion fish > ~/.config/fish/completions/openflange.fish",
	},
	run: func(a *app, p *parsed) int {
		u := a.ui
		if len(p.pos) != 1 {
			return u.usageError("completion", "completion needs a shell: bash, zsh or fish")
		}
		var names []string
		for _, c := range commands {
			names = append(names, c.name)
		}
		flagsOf := func(c *command) string {
			var fl []string
			for _, d := range c.allFlags() {
				fl = append(fl, "--"+d.name)
			}
			return strings.Join(fl, " ")
		}
		switch p.pos[0] {
		case "bash":
			fmt.Fprintf(u.out, "# bash completion for openflange\n_openflange() {\n  local cur=\"${COMP_WORDS[COMP_CWORD]}\" cmd=\"${COMP_WORDS[1]}\"\n  if [ \"$COMP_CWORD\" -eq 1 ]; then\n    COMPREPLY=($(compgen -W \"%s\" -- \"$cur\")); return\n  fi\n  case \"$cmd\" in\n", strings.Join(names, " "))
			for _, c := range commands {
				fmt.Fprintf(u.out, "    %s) local flags=\"%s\" ;;\n", c.name, flagsOf(c))
			}
			fmt.Fprintf(u.out, "    *) local flags=\"\" ;;\n  esac\n  if [[ \"$cur\" == -* ]]; then\n    COMPREPLY=($(compgen -W \"$flags\" -- \"$cur\"))\n  elif [ \"$cmd\" = help ]; then\n    COMPREPLY=($(compgen -W \"%s\" -- \"$cur\"))\n  else\n    COMPREPLY=($(compgen -f -- \"$cur\"))\n  fi\n}\ncomplete -o filenames -F _openflange openflange\n", strings.Join(names, " "))
		case "zsh":
			fmt.Fprintf(u.out, "#compdef openflange\n_openflange() {\n  local -a cmds\n  cmds=(\n")
			for _, c := range commands {
				fmt.Fprintf(u.out, "    '%s:%s'\n", c.name, strings.ReplaceAll(c.summary, "'", ""))
			}
			fmt.Fprintf(u.out, "  )\n  if (( CURRENT == 2 )); then\n    _describe 'command' cmds\n    return\n  fi\n  case \"$words[2]\" in\n")
			for _, c := range commands {
				fmt.Fprintf(u.out, "    %s) _arguments '*:file:_files' %s ;;\n", c.name, zshFlags(c))
			}
			fmt.Fprintf(u.out, "  esac\n}\n_openflange \"$@\"\n")
		case "fish":
			fmt.Fprintf(u.out, "# fish completion for openflange\n")
			for _, c := range commands {
				fmt.Fprintf(u.out, "complete -c openflange -n '__fish_use_subcommand' -a %s -d '%s'\n", c.name, strings.ReplaceAll(c.summary, "'", ""))
				for _, d := range c.allFlags() {
					req := ""
					if d.arg != "" {
						req = " -r"
					}
					fmt.Fprintf(u.out, "complete -c openflange -n '__fish_seen_subcommand_from %s' -l %s%s -d '%s'\n", c.name, d.name, req, strings.ReplaceAll(clipLine(d.help, 60), "'", ""))
				}
			}
		default:
			msg := fmt.Sprintf("unsupported shell %q", p.pos[0])
			if n := errs.Nearest(p.pos[0], []string{"bash", "zsh", "fish"}); n != "" {
				msg += fmt.Sprintf(" — did you mean %s?", n)
			}
			return u.usageError("completion", "%s (supported: bash, zsh, fish)", msg)
		}
		return 0
	},
}

func zshFlags(c *command) string {
	var parts []string
	for _, d := range c.allFlags() {
		h := strings.NewReplacer("'", "", "[", "(", "]", ")", ":", " ").Replace(clipLine(d.help, 60))
		if d.arg != "" {
			parts = append(parts, fmt.Sprintf("'*--%s=[%s]:value:'", d.name, h))
		} else {
			parts = append(parts, fmt.Sprintf("'--%s[%s]'", d.name, h))
		}
	}
	return strings.Join(parts, " ")
}
