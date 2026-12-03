package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/openflange/openflange-go/errs"
)

// ui carries the output discipline of one invocation: data goes to out
// (stdout), human diagnostics to err (stderr); colour and symbols only when
// stderr is a terminal and neither NO_COLOR nor --no-color is set.
type ui struct {
	out, err  io.Writer
	color     bool
	errTTY    bool
	outTTY    bool
	quiet     bool
	verbose   bool
	jsonOut   bool
	cwd       string
	fileCache map[string][]string
}

func isTTY(f *os.File) bool {
	st, err := f.Stat()
	return err == nil && st.Mode()&os.ModeCharDevice != 0
}

func newUI(noColor bool) *ui {
	u := &ui{out: os.Stdout, err: os.Stderr, errTTY: isTTY(os.Stderr), outTTY: isTTY(os.Stdout), fileCache: map[string][]string{}}
	u.cwd, _ = os.Getwd()
	_, noColorEnv := os.LookupEnv("NO_COLOR")
	u.color = u.errTTY && !noColor && !noColorEnv && os.Getenv("TERM") != "dumb"
	return u
}

const (
	cReset  = "\x1b[0m"
	cBold   = "\x1b[1m"
	cDim    = "\x1b[2m"
	cRed    = "\x1b[31m"
	cGreen  = "\x1b[32m"
	cYellow = "\x1b[33m"
	cBlue   = "\x1b[34m"
	cCyan   = "\x1b[36m"
)

func (u *ui) c(code, s string) string {
	if !u.color {
		return s
	}
	return code + s + cReset
}

// sym picks a Unicode symbol on a colour terminal and a plain word otherwise
// (stable, greppable output when piped).
func (u *ui) sym(fancy, plain string) string {
	if u.color {
		return fancy
	}
	return plain
}

func (u *ui) errf(format string, args ...any) { fmt.Fprintf(u.err, format, args...) }

func (u *ui) infof(format string, args ...any) {
	if !u.quiet {
		fmt.Fprintf(u.err, format, args...)
	}
}

func (u *ui) debugf(format string, args ...any) {
	if u.verbose && !u.quiet {
		fmt.Fprintf(u.err, format, args...)
	}
}

func (u *ui) printJSON(w io.Writer, v any) {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func (u *ui) rel(path string) string {
	if path == "" {
		return ""
	}
	if rel, err := filepath.Rel(u.cwd, path); err == nil && !strings.HasPrefix(rel, ".."+string(filepath.Separator)+".."+string(filepath.Separator)+"..") {
		return rel
	}
	return path
}

func (u *ui) lines(file string) []string {
	if l, ok := u.fileCache[file]; ok {
		return l
	}
	var lines []string
	if st, err := os.Stat(file); err == nil && st.Size() < 4<<20 {
		if f, err := os.Open(file); err == nil {
			sc := bufio.NewScanner(f)
			sc.Buffer(make([]byte, 64<<10), 1<<20)
			for sc.Scan() {
				lines = append(lines, sc.Text())
			}
			f.Close()
		}
	}
	u.fileCache[file] = lines
	return lines
}

// jsonErrors is the stable JSON shape for failures of every command:
// {"ok": false, "errors": [{code, message, file?, line?, column?, path?,
// node?, port?, hint?, details?}], "warnings": [...]}.
type jsonErrors struct {
	OK       bool          `json:"ok"`
	Errors   []*errs.Error `json:"errors"`
	Warnings []*errs.Error `json:"warnings,omitempty"`
}

// reportErrors prints every error in one pass, grouped by file, each with its
// code, location, a source snippet with a caret where line information
// exists, and a suggestion when there is one. No Go error chains or stack
// traces are ever shown.
func (u *ui) reportErrors(err error) {
	list := errs.Flatten(err, errs.Runtime)
	if u.jsonOut {
		u.printJSON(u.out, jsonErrors{Errors: list})
		return
	}
	u.printDiagnostics(list, "error")
	files := map[string]bool{}
	for _, e := range list {
		files[e.File] = true
	}
	if len(list) > 1 {
		u.errf("%s\n", u.c(cBold, fmt.Sprintf("%d errors in %d %s", len(list), len(files), plural(len(files), "file", "files"))))
	}
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func (u *ui) printDiagnostics(list errs.List, label string) {
	groups := map[string]errs.List{}
	var order []string
	for _, e := range list {
		if _, ok := groups[e.File]; !ok {
			order = append(order, e.File)
		}
		groups[e.File] = append(groups[e.File], e)
	}
	sort.SliceStable(order, func(i, j int) bool { return order[i] != "" && order[j] == "" })
	for gi, file := range order {
		g := groups[file]
		sort.SliceStable(g, func(i, j int) bool { return g[i].Line < g[j].Line })
		if len(order) > 1 && file != "" {
			u.errf("%s\n", u.c(cBold+cBlue, u.rel(file)))
		}
		for _, e := range g {
			u.printOne(e, label)
		}
		if gi < len(order)-1 {
			u.errf("\n")
		}
	}
}

func (u *ui) printOne(e *errs.Error, label string) {
	col := cRed
	if e.IsWarning() {
		label, col = "warning", cYellow
	}
	var where []string
	if e.File != "" {
		loc := u.rel(e.File)
		if e.Line > 0 {
			loc += fmt.Sprintf(":%d", e.Line)
			if e.Column > 0 {
				loc += fmt.Sprintf(":%d", e.Column)
			}
		}
		where = append(where, loc)
	}
	if e.Path != "" {
		where = append(where, "at "+e.Path)
	}
	if e.Node != "" && !strings.Contains(e.Path, "nodes."+e.Node) {
		where = append(where, "node "+e.Node)
	}
	if e.Port != "" {
		where = append(where, "port "+e.Port)
	}
	if !u.color {
		// plain, stable, greppable: `CODE: message (location)`
		line := fmt.Sprintf("%s: %s", e.Code, e.Message)
		if len(where) > 0 {
			line += " (" + strings.Join(where, ", ") + ")"
		}
		u.errf("%s\n", line)
	} else {
		u.errf("%s %s\n", u.c(cBold+col, fmt.Sprintf("%s[%s]:", label, e.Code)), u.c(cBold, e.Message))
		if len(where) > 0 {
			u.errf("  %s %s\n", u.c(cBlue, "-->"), strings.Join(where, ", "))
		}
	}
	if e.File != "" && e.Line > 0 {
		if lines := u.lines(e.File); e.Line <= len(lines) {
			src := strings.ReplaceAll(lines[e.Line-1], "\t", " ")
			num := fmt.Sprintf("%d", e.Line)
			pad := strings.Repeat(" ", len(num))
			if len(src) > 160 {
				src = src[:160] + "…"
			}
			u.errf("  %s %s\n", u.c(cBlue, pad+" |"), "")
			u.errf("  %s %s\n", u.c(cBlue, num+" |"), src)
			if e.Column > 0 && e.Column <= len(src)+1 {
				u.errf("  %s %s%s\n", u.c(cBlue, pad+" |"), strings.Repeat(" ", e.Column-1), u.c(cBold+col, "^"))
			}
		}
	}
	if s, ok := e.Details["stderr"].(string); ok && s != "" {
		for _, l := range strings.Split(s, "\n") {
			u.errf("  %s %s\n", u.c(cDim, "stderr:"), l)
		}
	}
	if at, ok := e.Details["at"].(string); ok && at != "" {
		u.errf("  %s %s\n", u.c(cDim, "at:"), at)
	}
	if e.Hint != "" {
		u.errf("  %s %s\n", u.c(cBold+cCyan, "hint:"), e.Hint)
	}
}

// usageError prints a usage problem (exit code 2).
func (u *ui) usageError(cmd string, format string, args ...any) int {
	msg := fmt.Sprintf(format, args...)
	if u.jsonOut {
		u.printJSON(u.out, jsonErrors{Errors: errs.List{errs.New("E_USAGE", "%s", msg)}})
		return 2
	}
	u.errf("%s %s\n", u.c(cBold+cRed, "error:"), msg)
	if cmd != "" {
		u.errf("  %s run `openflange help %s` for usage\n", u.c(cBold+cCyan, "hint:"), cmd)
	} else {
		u.errf("  %s run `openflange help` for usage\n", u.c(cBold+cCyan, "hint:"))
	}
	return 2
}
