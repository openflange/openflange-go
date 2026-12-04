// Package conformance runs the portable OpenFlange conformance fixtures of
// the specification repository against this implementation.
//
//	go test ./conformance -spec-dir ../../spec/conformance -v
//
// The path is relative to this package's directory (go test runs there), so
// from the repository root it is ../../spec/conformance, not ../spec/….
//
// The default fixture directory is ../../spec/conformance relative to this
// package (a sibling checkout of the spec repository); when it is absent the
// tests are skipped with a message. OPENFLANGE_CONFORMANCE_DIR overrides the
// default too. A directory given explicitly (-spec-dir or
// OPENFLANGE_CONFORMANCE_DIR) that does not exist fails the tests instead,
// and so does a fixture directory that yields no cases or only skipped
// cases: a wrong path must never pass as a skip.
package conformance

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"text/tabwriter"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safeyaml"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/pipetest"
)

var specDir = flag.String("spec-dir", "", "path to the spec repository's conformance directory")

func fixtureDir(t *testing.T) string {
	dir := *specDir
	if dir == "" {
		dir = os.Getenv("OPENFLANGE_CONFORMANCE_DIR")
	}
	explicit := dir != ""
	if !explicit {
		dir = filepath.Join("..", "..", "spec", "conformance")
	}
	if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		if explicit {
			wd, _ := os.Getwd()
			t.Fatalf("conformance fixtures not found at %s (relative to %s, the package directory go test runs in)", dir, wd)
		}
		t.Skipf("conformance fixtures not found at %s; pass -spec-dir <path> (the spec repository's conformance directory)", dir)
	}
	abs, _ := filepath.Abs(dir)
	return abs
}

type expectation struct {
	Errors   []string
	Warnings []string
	HasWarn  bool
}

func loadExpect(t *testing.T, dir string) (expectation, bool) {
	raw, err := os.ReadFile(filepath.Join(dir, "expect.yaml"))
	if err != nil {
		return expectation{}, false
	}
	doc, err := safeyaml.Parse(raw, safeyaml.Options{File: "expect.yaml"})
	if err != nil {
		t.Fatalf("%s/expect.yaml: %v", dir, err)
	}
	m, _ := doc.Value.(map[string]any)
	var e expectation
	for _, v := range toList(m["errors"]) {
		e.Errors = append(e.Errors, v)
	}
	if w, ok := m["warnings"]; ok {
		e.HasWarn = true
		e.Warnings = toList(w)
	}
	return e, true
}

func toList(v any) []string {
	l, _ := v.([]any)
	out := []string{}
	for _, e := range l {
		if s, ok := e.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func codeSet(l errs.List) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, e := range l {
		if !seen[string(e.Code)] {
			seen[string(e.Code)] = true
			out = append(out, string(e.Code))
		}
	}
	sort.Strings(out)
	return out
}

func sameSet(a, b []string) bool {
	a, b = append([]string{}, a...), append([]string{}, b...)
	sort.Strings(a)
	sort.Strings(b)
	return strings.Join(a, ",") == strings.Join(b, ",")
}

type tally struct {
	name                    string
	pass, fail, skip, total int
	failures                []string
}

var tallies []*tally

func cases(t *testing.T, dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out
}

// requireCases fails the test when a fixture directory yielded no cases, or
// when every case was skipped: either way nothing was checked.
func requireCases(t *testing.T, ty *tally, root string) {
	t.Helper()
	if ty.total == 0 {
		t.Fatalf("no %s conformance cases found under %s: wrong -spec-dir?", ty.name, root)
	}
	if ty.skip == ty.total {
		t.Fatalf("all %d %s conformance cases under %s were skipped: nothing was checked", ty.total, ty.name, root)
	}
}

func TestManifests(t *testing.T) {
	root := fixtureDir(t)
	ty := &tally{name: "manifests"}
	tallies = append(tallies, ty)
	eng := openflange.New()
	for _, group := range []string{"valid", "invalid"} {
		for _, name := range cases(t, filepath.Join(root, "manifests", group)) {
			dir := filepath.Join(root, "manifests", group, name)
			id := group + "/" + name
			ty.total++
			t.Run(id, func(t *testing.T) {
				exp, has := loadExpect(t, dir)
				_, err := manifest.Load(filepath.Join(dir, manifest.FileName), manifest.LoadOptions{})
				got := codeSet(errs.Flatten(err, errs.Manifest))
				if err == nil {
					// full validation: requires, adapter availability, script compilation
					var cerr error
					_, cerr = eng.Compile(context.Background(), dir, openflange.CompileOptions{ValidateOnly: true, AssumeTargetGrants: true})
					got = codeSet(errs.Flatten(cerr, errs.Manifest))
					got = without(got, "E_PARAM") // required parameters without values are not a manifest defect
					err = cerr
				}
				want := []string{}
				if has {
					want = exp.Errors
				}
				if group == "valid" && len(got) == 1 && got[0] == "E_UNSUPPORTED" {
					ty.skip++
					t.Skipf("requires a capability this runner lacks: %v", errs.Flatten(err, errs.Manifest))
				}
				if !sameSet(got, want) {
					ty.fail++
					ty.failures = append(ty.failures, fmt.Sprintf("%s: want %v got %v", id, want, got))
					t.Errorf("want codes %v, got %v", want, got)
					return
				}
				ty.pass++
			})
		}
	}
	requireCases(t, ty, root)
}

func without(l []string, code string) []string {
	out := []string{}
	for _, c := range l {
		if c != code {
			out = append(out, c)
		}
	}
	return out
}

func TestPipelines(t *testing.T) {
	root := fixtureDir(t)
	ty := &tally{name: "pipelines"}
	tallies = append(tallies, ty)
	eng := openflange.New()
	for _, group := range []string{"valid", "invalid"} {
		for _, name := range cases(t, filepath.Join(root, "pipelines", group)) {
			dir := filepath.Join(root, "pipelines", group, name)
			id := group + "/" + name
			ty.total++
			t.Run(id, func(t *testing.T) {
				exp, _ := loadExpect(t, dir)
				entry := filepath.Join(dir, manifest.FileName)
				if _, err := os.Stat(entry); err != nil {
					entry = filepath.Join(dir, pipeline.FileName)
				}
				eng.Resolver = &pipeline.BasicResolver{Registry: eng.Registry, Root: dir}
				plan, err := eng.Compile(context.Background(), entry, openflange.CompileOptions{ValidateOnly: true,
					Env: func(string) (string, bool) { return "x", true }})
				got := codeSet(errs.Flatten(err, errs.Manifest))
				var warns []string
				if plan != nil {
					warns = codeSet(plan.Warnings)
				}
				if group == "valid" && len(got) == 1 && got[0] == "E_UNSUPPORTED" && len(exp.Errors) == 0 {
					ty.skip++
					t.Skipf("requires a capability this runner lacks: %v", err)
				}
				ok := sameSet(got, exp.Errors)
				if ok && exp.HasWarn && !sameSet(warns, exp.Warnings) {
					ok = false
				}
				if !ok {
					ty.fail++
					ty.failures = append(ty.failures, fmt.Sprintf("%s: want %v/%v got %v/%v", id, exp.Errors, exp.Warnings, got, warns))
					t.Errorf("want errors %v warnings %v, got errors %v warnings %v\n%v", exp.Errors, exp.Warnings, got, warns, err)
					return
				}
				ty.pass++
			})
		}
	}
	requireCases(t, ty, root)
}

func TestRuns(t *testing.T) {
	root := fixtureDir(t)
	ty := &tally{name: "runs (tests)"}
	fy := &tally{name: "runs (test files)"}
	tallies = append(tallies, fy, ty)
	eng := openflange.New()
	files, err := pipetest.Discover(filepath.Join(root, "runs"))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range files {
		rel, _ := filepath.Rel(filepath.Join(root, "runs"), path)
		fy.total++
		f, err := pipetest.Load(path)
		if err != nil {
			fy.fail++
			fy.failures = append(fy.failures, fmt.Sprintf("%s: cannot load: %v", rel, err))
			t.Errorf("%s: %v", rel, err)
			continue
		}
		fileOK := true
		eng.Resolver = &pipeline.BasicResolver{Registry: eng.Registry, Root: filepath.Join(root, "runs")}
		for _, r := range pipetest.RunFile(context.Background(), f, pipetest.Options{Registry: eng.Registry, Resolver: eng.Resolver, EvalExpr: openflange.EvalExpr}) {
			ty.total++
			t.Run(rel+"/"+r.Name, func(t *testing.T) {
				if r.Passed {
					ty.pass++
					return
				}
				if r.Error == "E_UNSUPPORTED" {
					ty.skip++
					t.Skipf("requires a capability this runner lacks")
				}
				fileOK = false
				ty.fail++
				var b strings.Builder
				for _, fl := range r.Failures {
					fmt.Fprintf(&b, "\n  [%s] %s\n%s", fl.Port, fl.Message, fl.Diff)
				}
				ty.failures = append(ty.failures, fmt.Sprintf("%s › %s:%s", rel, r.Name, b.String()))
				t.Errorf("%s", b.String())
			})
		}
		if fileOK {
			fy.pass++
		} else {
			fy.fail++
		}
	}
	requireCases(t, fy, root)
	requireCases(t, ty, root)
}

func TestMain(m *testing.M) {
	flag.Parse()
	code := m.Run()
	if len(tallies) > 0 {
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "\nCONFORMANCE\tTOTAL\tPASS\tFAIL\tSKIP")
		for _, ty := range tallies {
			fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\n", ty.name, ty.total, ty.pass, ty.fail, ty.skip)
		}
		tw.Flush()
		for _, ty := range tallies {
			for _, f := range ty.failures {
				fmt.Printf("FAIL %s: %s\n", ty.name, f)
			}
		}
	}
	os.Exit(code)
}
