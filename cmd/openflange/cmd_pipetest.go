package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipetest"
)

var cmdTest = &command{
	name: "test", summary: "Run portable tests",
	usage: "openflange test [pipe|dir|file.test.yaml]... [--json]",
	long: `Runs the portable tests (openflange.org/test/v0.1) of a pipe — the files
tests/*.test.yaml beside its OPENFLANGE.md — or every *.test.yaml under a
directory (default: the current directory). Each test is one independent run;
a failing assertion prints the expected and the actual values.

--batch 16 runs the pipes under test that declare batch mode with at most 16
items per batch: a quick check that a pipe's output does not depend on how
its input is cut. Tests that pin their own "batch" and pipes that are not in
batch mode are unaffected.

--json prints {"passed", "failed", "files", "results": [...]} on stdout.
Exit status: 0 all passed, 1 at least one failed, 2 a test file is invalid.`,
	flags: append([]flagDef{
		{name: "timeout", arg: "duration", def: "60s", help: "time limit for one test"},
		{name: "allow-trusted", help: "permit tests that ask for trusted mode (NOT sandbox-enforced)"},
		{name: "batch", arg: "maxItems[,maxWaitMs]", help: "run every pipe under test that declares batch mode with these tighter batch settings (a test that pins its own `batch` keeps it)"},
	}, resolveFlags...),
	examples: []string{
		"openflange test ./examples/email/pipes/mask-email",
		"openflange test ./examples",
		"openflange test ./examples/batch-python --batch 3",
		"openflange test ./pipes/lowercase --json | jq '.results[] | select(.passed | not)'",
	},
	run: runTest,
}

func runTest(a *app, p *parsed) int {
	u := a.ui
	targets := p.pos
	if len(targets) == 0 {
		targets = []string{"."}
	}
	timeout := 60 * time.Second
	if s := p.str("timeout"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil || d <= 0 {
			return u.usageError("test", "--timeout expects a duration such as 30s or 2m, got %q", s)
		}
		timeout = d
	}
	var batch *manifest.BatchOverride
	if v := p.str("batch"); v != "" {
		node, o, err := manifest.ParseBatchFlag(v)
		if err != nil {
			return u.usageError("test", "%s", err.Error())
		}
		if node != "." {
			return u.usageError("test", "--batch %s: `openflange test` takes settings for the pipes under test only: --batch <maxItems>[,<maxWaitMs>]", v)
		}
		batch = o
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	total := &pipetest.Summary{Results: []pipetest.Result{}}
	var loadErrs errs.List
	lastFile := ""
	start := time.Now()
	for _, target := range targets {
		if !pathExists(target) {
			return u.usageError("test", "%s does not exist; pass a pipe directory, a directory of tests or a .test.yaml file", target)
		}
		if _, err := a.resolver(resolverOpts{target: target, locked: p.bools["locked"], offline: p.bools["offline"], registry: p.str("registry"), credentials: p.vals["credential"]}); err != nil {
			return a.fail("test", err)
		}
		eng := a.engine()
		opts := pipetest.Options{Registry: eng.Registry, Resolver: eng.Resolver, EvalExpr: openflange.EvalExpr, Timeout: timeout, AllowTrusted: p.bools["allow-trusted"], Batch: batch}
		if !u.jsonOut {
			opts.OnResult = func(r pipetest.Result) {
				if r.File != lastFile {
					lastFile = r.File
					if !u.quiet {
						fmt.Fprintf(u.out, "%s\n", u.rel(r.File))
					}
				}
				printResult(u, r)
			}
		}
		sum, err := pipetest.Run(ctx, target, opts)
		if sum != nil {
			total.Passed += sum.Passed
			total.Failed += sum.Failed
			total.Files += sum.Files
			total.Results = append(total.Results, sum.Results...)
		}
		loadErrs = append(loadErrs, errs.Flatten(err, errs.Manifest)...)
	}
	if u.jsonOut {
		out := struct {
			*pipetest.Summary
			Errors errs.List `json:"errors,omitempty"`
		}{total, loadErrs}
		u.printJSON(u.out, out)
	} else {
		if len(loadErrs) > 0 {
			u.printDiagnostics(loadErrs, "error")
		}
		n := total.Passed + total.Failed
		switch {
		case n == 0 && len(loadErrs) == 0:
			u.errf("no tests found in %s\n  %s add tests/<name>.test.yaml beside OPENFLANGE.md (see `openflange init`)\n", strings.Join(targets, ", "), u.c(cBold+cCyan, "hint:"))
			return 2
		case total.Failed == 0 && len(loadErrs) == 0:
			fmt.Fprintf(u.out, "%s %d %s passed in %d %s (%s)\n", u.c2(cBold+cGreen, "ok"), n, plural(n, "test", "tests"), total.Files, plural(total.Files, "file", "files"), fmtDuration(time.Since(start)))
		default:
			fmt.Fprintf(u.out, "%s %d of %d %s failed", u.c2(cBold+cRed, "FAILED"), total.Failed, n, plural(n, "test", "tests"))
			if len(loadErrs) > 0 {
				fmt.Fprintf(u.out, "; %d invalid test %s", len(loadErrs), plural(len(loadErrs), "file error", "file errors"))
			}
			fmt.Fprintf(u.out, " (%s)\n", fmtDuration(time.Since(start)))
		}
	}
	switch {
	case len(loadErrs) > 0:
		return 2
	case total.Failed > 0:
		return 1
	case ctx.Err() != nil:
		return 1
	}
	return 0
}

// c2 colours text written to stdout (only when stdout is a terminal).
func (u *ui) c2(code, s string) string {
	if u.color && u.outTTY {
		return code + s + cReset
	}
	return s
}

func printResult(u *ui, r pipetest.Result) {
	if r.Passed {
		if !u.quiet {
			fmt.Fprintf(u.out, "  %s  %s\n", u.c2(cGreen, "ok  "), r.Name)
		}
		return
	}
	loc := ""
	if r.Line > 0 {
		loc = fmt.Sprintf("  (%s:%d)", u.rel(r.File), r.Line)
	}
	fmt.Fprintf(u.out, "  %s  %s%s\n", u.c2(cBold+cRed, "FAIL"), r.Name, loc)
	for _, f := range r.Failures {
		where := ""
		if f.Port != "" {
			where = "output " + f.Port + ": "
		}
		fmt.Fprintf(u.out, "        %s%s\n", where, f.Message)
		if f.Diff != "" {
			for _, l := range strings.Split(strings.TrimRight(f.Diff, "\n"), "\n") {
				col := ""
				t := strings.TrimSpace(l)
				switch {
				case strings.HasPrefix(t, "expected"):
					col = cGreen
				case strings.HasPrefix(t, "actual"):
					col = cRed
				}
				if col != "" {
					l = u.c2(col, l)
				}
				fmt.Fprintf(u.out, "        %s\n", l)
			}
		}
	}
}
