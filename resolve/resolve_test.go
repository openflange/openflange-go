package resolve

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/registry"
	"github.com/openflange/openflange-go/std"
)

func TestParseRef(t *testing.T) {
	sha := strings.Repeat("a", 40)
	ok := []struct {
		ref  string
		want Ref
	}{
		{"./pipes/x", Ref{Kind: Local, Path: "./pipes/x"}},
		{"../x", Ref{Kind: Local, Path: "../x"}},
		{"/abs/x", Ref{Kind: Local, Path: "/abs/x"}},
		{"std:filter", Ref{Kind: Std, Name: "filter"}},
		{"std:filter@^0.1", Ref{Kind: Std, Name: "filter", Range: "^0.1"}},
		{"std:filter@>=0.1 <0.3", Ref{Kind: Std, Name: "filter", Range: ">=0.1 <0.3"}},
		{"builtin:datatug/query", Ref{Kind: Builtin, Name: "datatug/query"}},
		{"npm:left-pipe", Ref{Kind: Npm, Name: "left-pipe"}},
		{"npm:@acme/geo@^2.3#pipes/geocode", Ref{Kind: Npm, Name: "@acme/geo", Range: "^2.3", Subpath: "pipes/geocode"}},
		{"git:https://example.com/a/b", Ref{Kind: Git, URL: "https://example.com/a/b"}},
		{"git:https://example.com/a/b#v1:pipes/x", Ref{Kind: Git, URL: "https://example.com/a/b", GitRef: "v1", Subpath: "pipes/x"}},
		{"git:https://example.com/a/b#" + sha, Ref{Kind: Git, URL: "https://example.com/a/b", GitRef: sha}},
		{"https://host.example/base/pipes/geocode", Ref{Kind: HTTP, URL: "https://host.example/base/pipes/geocode", PipeID: "geocode"}},
		{"acme/geocode", Ref{Kind: Registry, Name: "acme/geocode"}},
		{"acme/geocode@1.2.3", Ref{Kind: Registry, Name: "acme/geocode", Range: "1.2.3"}},
	}
	for _, c := range ok {
		got, err := ParseRef(c.ref)
		c.want.Raw = c.ref
		if err != nil || got != c.want {
			t.Errorf("ParseRef(%q) = %+v, %v; want %+v", c.ref, got, err, c.want)
		}
	}
	for _, k := range []string{"pypi:x", "cran:x", "oci:ghcr.io/a/b:1"} {
		if r, err := ParseRef(k); err != nil || (r.Kind != Pypi && r.Kind != Cran && r.Kind != Oci) {
			t.Errorf("ParseRef(%q) = %+v, %v", k, r, err)
		}
	}
	bad := map[string]errs.Code{
		"":                                       errs.Ref,
		"lowercase":                              errs.Ref,
		"std: filter":                            errs.Ref,
		"./a\nb":                                 errs.Ref,
		"npm:":                                   errs.Ref,
		"npm:UPPER":                              errs.Ref,
		"npm:x@^1#../../etc":                     errs.Path,
		"git:http://example.com/a":               errs.Ref,
		"git:ssh://git@example.com/a":            errs.Ref,
		"git:https://user:pw@example.com/a":      errs.Ref,
		"git:https://example.com/a#main:../../x": errs.Path,
		"git:https://example.com/a#-evil":        errs.Ref,
		"http://host/pipes/x":                    errs.Ref,
		"https://host.example/not-a-pipe":        errs.Ref,
		"ftp:whatever":                           errs.Ref,
		"a/b/c":                                  errs.Ref,
		"Acme/x":                                 errs.Ref,
		"acme/x@not a range!":                    errs.Ref,
	}
	for ref, code := range bad {
		if _, err := ParseRef(ref); errs.CodeOf(err) != code {
			t.Errorf("ParseRef(%q): got %v, want %s", ref, err, code)
		}
	}
}

// ---- fixtures ---------------------------------------------------------------

func stdRegistry(t testing.TB) *adapter.Registry {
	t.Helper()
	reg := adapter.NewRegistry()
	if err := std.Register(reg); err != nil {
		t.Fatal(err)
	}
	return reg
}

func copyTree(t testing.TB, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(dst, rel), 0o755)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), data, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// emailProject copies ../examples/email into a temp dir and returns its root.
func emailProject(t testing.TB) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	copyTree(t, filepath.Join("..", "examples", "email"), root)
	os.Remove(filepath.Join(root, LockFileName)) // the example ships its lockfile; tests start without one
	return root
}

func write(t testing.TB, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
}

func read(t testing.TB, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func hasCode(err error, code errs.Code) bool {
	for _, e := range errs.Flatten(err, "") {
		if e.Code == code {
			return true
		}
	}
	return false
}

func lockProject(t testing.TB, root string, targets ...string) (*Resolver, *Lockfile) {
	t.Helper()
	r := &Resolver{Registry: stdRegistry(t), Root: root}
	if len(targets) == 0 {
		targets = []string{filepath.Join(root, "normalize-and-mask-email"), filepath.Join(root, "normalize-and-mask-email-branching")}
	}
	l, err := r.LockAll(context.Background(), targets)
	if err != nil {
		t.Fatalf("LockAll: %v", err)
	}
	if err := l.Save(); err != nil {
		t.Fatal(err)
	}
	return r, l
}

// ---- local references, path safety -------------------------------------------

func TestLocalAndEscape(t *testing.T) {
	root := emailProject(t)
	outside, _ := filepath.EvalSymlinks(t.TempDir())
	copyTree(t, filepath.Join(root, "pipes", "lowercase"), filepath.Join(outside, "lowercase"))
	r := &Resolver{Registry: stdRegistry(t), Root: root}
	ctx := context.Background()
	from := filepath.Join(root, "normalize-and-mask-email")

	res, err := r.Resolve(ctx, "../pipes/lowercase", from)
	if err != nil || res.Manifest.ID != "lowercase" || res.Location != filepath.Join(root, "pipes", "lowercase", manifest.FileName) {
		t.Fatalf("local: %v %+v", err, res)
	}
	rel, _ := filepath.Rel(from, filepath.Join(outside, "lowercase"))
	if _, err := r.Resolve(ctx, filepath.ToSlash(rel), from); errs.CodeOf(err) != errs.Path {
		t.Errorf("escape with ..: %v", err)
	}
	if _, err := r.Resolve(ctx, filepath.Join(outside, "lowercase"), from); errs.CodeOf(err) != errs.Path {
		t.Errorf("absolute escape: %v", err)
	}
	if err := os.Symlink(filepath.Join(outside, "lowercase"), filepath.Join(root, "pipes", "sneaky")); err != nil {
		t.Skip("symlinks unavailable")
	}
	_, err = r.Resolve(ctx, "../pipes/sneaky", from)
	if e := errs.As(err, ""); e == nil || e.Code != errs.Path || !strings.Contains(e.Message, "symbolic link") {
		t.Errorf("symlink escape: %v", err)
	}
	if _, err := r.Resolve(ctx, "../pipes/nope", from); errs.CodeOf(err) != errs.Ref {
		t.Errorf("missing: %v", err)
	}
}

func TestStdAndUnsupported(t *testing.T) {
	root := emailProject(t)
	r := &Resolver{Registry: stdRegistry(t), Root: root}
	ctx := context.Background()
	res, err := r.Resolve(ctx, "std:filter@^0.1", root)
	if err != nil || res.Manifest.ID != "filter" || !strings.HasPrefix(res.Location, "std:filter@0.1") {
		t.Fatalf("std: %v %+v", err, res)
	}
	if _, err := r.Resolve(ctx, "std:filtr", root); errs.CodeOf(err) != errs.Ref {
		t.Errorf("unknown std: %v", err)
	}
	for _, ref := range []string{"pypi:somepipe", "cran:somepipe", "oci:ghcr.io/a/b:1"} {
		if _, err := r.Resolve(ctx, ref, root); errs.CodeOf(err) != errs.Unsupported {
			t.Errorf("%s: %v", ref, err)
		}
	}
	_, err = r.Resolve(ctx, "https://pipes.example.com/pipes/geocode", root)
	if e := errs.As(err, ""); e == nil || e.Code != errs.Unsupported || !strings.Contains(e.Message, "network access is disabled") {
		t.Errorf("remote: %v", err)
	}
	// registry reference without a configured index
	if _, err := r.Resolve(ctx, "acme/geocode", root); errs.CodeOf(err) != errs.Unsupported {
		t.Errorf("registry without index: %v", err)
	}
	// offline: nothing cached
	if _, err := r.Resolve(ctx, "npm:some-pipe@^1", root); errs.CodeOf(err) != errs.Unsupported {
		t.Errorf("offline npm: %v", err)
	}
	if _, err := r.Resolve(ctx, "git:https://example.com/a/b#main", root); errs.CodeOf(err) != errs.Unsupported {
		t.Errorf("offline git: %v", err)
	}
}

// ---- lockfile -----------------------------------------------------------------

func TestLockRoundTrip(t *testing.T) {
	dir := t.TempDir()
	l := &Lockfile{Path: filepath.Join(dir, LockFileName), Extra: map[string]any{"x-acme-note": "hi"}, Dependencies: map[string]*Dependency{
		"std:filter@^0.1":   {Resolved: "std:filter@0.1.0", Version: "0.1.0", Integrity: "sha256-" + strings.Repeat("0", 64)},
		"./pipes/lowercase": {Resolved: "pipes/lowercase", Version: "0.1.0", Integrity: "sha256-" + strings.Repeat("1", 64), Extra: map[string]any{"x-acme-reviewed": true}},
		"./composite": {Resolved: "composite", Version: "1.0.0", Revision: "", Integrity: "sha256-" + strings.Repeat("2", 64),
			Dependencies: []string{"std:filter@^0.1", "./pipes/lowercase"}},
		"npm:@acme/geo@>=1 <3#p": {Resolved: "npm:@acme/geo@2.3.1#p", Version: "2.0.0", Revision: "sha512-abc==", Integrity: "sha256-" + strings.Repeat("3", 64)},
	}}
	b1 := l.Bytes()
	if err := l.Save(); err != nil {
		t.Fatal(err)
	}
	l2, err := LoadLock(l.Path)
	if err != nil {
		t.Fatalf("LoadLock: %v\n%s", err, b1)
	}
	if b2 := l2.Bytes(); string(b1) != string(b2) {
		t.Errorf("not byte-identical after round trip:\n%s\n---\n%s", b1, b2)
	}
	for i := 0; i < 5; i++ {
		if string(l.Bytes()) != string(b1) {
			t.Fatal("Bytes is not deterministic")
		}
	}
	d := l2.Dependencies["./composite"]
	if d == nil || len(d.Dependencies) != 2 || d.Dependencies[0] != "./pipes/lowercase" {
		t.Errorf("dependencies: %+v", d)
	}
	if l2.Extra["x-acme-note"] != "hi" || l2.Dependencies["./pipes/lowercase"].Extra["x-acme-reviewed"] != true {
		t.Errorf("x- keys not preserved: %+v", l2)
	}
	if !strings.Contains(string(b1), "revision: null") || !strings.HasPrefix(string(b1), "#") {
		t.Errorf("format:\n%s", b1)
	}

	if _, err := LoadLock(filepath.Join(dir, "absent.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing lock must wrap os.ErrNotExist: %v", err)
	}
	for name, body := range map[string]string{
		"wrong spec":    "spec: openflange.org/lock/v9\ndependencies: {}\n",
		"no deps":       "spec: openflange.org/lock/v0.1\n",
		"bad integrity": "spec: openflange.org/lock/v0.1\ndependencies:\n  ./a: {resolved: a, version: 0.1.0, integrity: md5-xx}\n",
		"no version":    "spec: openflange.org/lock/v0.1\ndependencies:\n  ./a: {resolved: a, integrity: sha256-" + strings.Repeat("0", 64) + "}\n",
		"unknown key":   "spec: openflange.org/lock/v0.1\ndependencies: {}\nextra: 1\n",
		"dup key":       "spec: openflange.org/lock/v0.1\nspec: openflange.org/lock/v0.1\ndependencies: {}\n",
		"not yaml":      "{{{",
	} {
		p := filepath.Join(dir, "bad.yaml")
		write(t, p, body)
		if _, err := LoadLock(p); !hasCode(err, errs.Lock) {
			t.Errorf("%s: want E_LOCK, got %v", name, err)
		}
	}
}

func TestFindLockAndRoot(t *testing.T) {
	root := emailProject(t)
	deep := filepath.Join(root, "normalize-and-mask-email")
	if p := FindLock(deep); p != "" {
		t.Errorf("unexpected lock %s", p)
	}
	if got := FindRoot(filepath.Join(deep, "pipeline.yaml")); got != root {
		t.Errorf("FindRoot via openflange.yaml = %s, want %s", got, root)
	}
	write(t, filepath.Join(root, LockFileName), "spec: openflange.org/lock/v0.1\ndependencies: {}\n")
	if p := FindLock(deep); p != filepath.Join(root, LockFileName) {
		t.Errorf("FindLock = %s", p)
	}
	if got := FindRoot(deep); got != root {
		t.Errorf("FindRoot = %s", got)
	}
}

func TestIntegrity(t *testing.T) {
	root := emailProject(t)
	mp := filepath.Join(root, "pipes", "mask-email", manifest.FileName)
	load := func() *manifest.Manifest {
		m, err := manifest.Load(mp, manifest.LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	h1, err := Integrity(load())
	if err != nil || !integrityRe.MatchString(h1) {
		t.Fatalf("%q %v", h1, err)
	}
	if h, _ := Integrity(load()); h != h1 {
		t.Error("integrity is not stable")
	}
	star := filepath.Join(root, "pipes", "mask-email", "mask.star")
	orig := read(t, star)
	write(t, star, orig+"\n# changed\n")
	h2, _ := Integrity(load())
	if h2 == h1 {
		t.Error("changing a referenced file must change the integrity")
	}
	write(t, star, orig)
	write(t, mp, read(t, mp)+"\nMore prose.\n")
	if h3, _ := Integrity(load()); h3 == h1 {
		t.Error("changing the manifest must change the integrity")
	}
	// unreferenced files are not covered
	write(t, filepath.Join(root, "pipes", "mask-email", "notes.txt"), "x")
	m := load()
	h4, _ := Integrity(m)
	os.Remove(filepath.Join(root, "pipes", "mask-email", "notes.txt"))
	if h5, _ := Integrity(m); h5 != h4 {
		t.Error("unreferenced file changed the integrity")
	}
	// a missing referenced file is E_PATH, not an empty contribution
	os.Remove(star)
	if _, err := Integrity(m); errs.CodeOf(err) != errs.Path {
		t.Errorf("missing referenced file: %v", err)
	}
}

func TestLockExampleProject(t *testing.T) {
	root := emailProject(t)
	_, l := lockProject(t, root)
	for _, k := range []string{"./pipes/lowercase", "./pipes/mask-email", "./normalize-and-mask-email", "./normalize-and-mask-email-branching"} {
		d := l.Dependencies[k]
		if d == nil {
			t.Fatalf("missing lock entry %s in\n%s", k, l.Bytes())
		}
		if d.Resolved != strings.TrimPrefix(k, "./") || d.Version != "0.1.0" || !integrityRe.MatchString(d.Integrity) || d.Revision != "" {
			t.Errorf("%s: %+v", k, d)
		}
	}
	comp := l.Dependencies["./normalize-and-mask-email"]
	if strings.Join(comp.Dependencies, ",") != "./pipes/lowercase,./pipes/mask-email" {
		t.Errorf("composite dependencies: %v", comp.Dependencies)
	}
	// std references used by the branching example are locked with exact versions
	for k, d := range l.Dependencies {
		if strings.HasPrefix(k, "std:") && (!strings.HasPrefix(d.Resolved, "std:") || !strings.Contains(d.Resolved, "@"+d.Version)) {
			t.Errorf("%s: %+v", k, d)
		}
	}
	// deterministic and stable: resolving again changes nothing
	l1, err := LoadLock(filepath.Join(root, LockFileName))
	if err != nil {
		t.Fatal(err)
	}
	l1.Dependencies["./stale"] = &Dependency{Resolved: "stale", Version: "0.1.0", Integrity: "sha256-" + strings.Repeat("0", 64)}
	l1.Dependencies["./pipes/lowercase"].Extra = map[string]any{"x-acme-reviewed": "yes"}
	r2 := &Resolver{Registry: stdRegistry(t), Root: root, Lock: l1}
	l2, err := r2.LockAll(context.Background(), []string{filepath.Join(root, "normalize-and-mask-email", "pipeline.yaml"), filepath.Join(root, "normalize-and-mask-email-branching")})
	if err != nil {
		t.Fatal(err)
	}
	if l2.Dependencies["./stale"] != nil {
		t.Error("unreferenced entry was not pruned")
	}
	if l2.Dependencies["./pipes/lowercase"].Extra["x-acme-reviewed"] != "yes" {
		t.Error("x- key of an entry was not preserved")
	}
	delete(l2.Dependencies["./pipes/lowercase"].Extra, "x-acme-reviewed")
	// the first target was the pipeline file this time, so the composite itself is not an entry
	delete(l.Dependencies, "./normalize-and-mask-email")
	if string(l2.Bytes()) != string(l.Bytes()) {
		t.Errorf("re-resolution is not stable:\n%s\n---\n%s", l.Bytes(), l2.Bytes())
	}
}

func TestVerifyAndLocked(t *testing.T) {
	root := emailProject(t)
	lockProject(t, root)
	ctx := context.Background()
	targets := []string{filepath.Join(root, "normalize-and-mask-email"), filepath.Join(root, "normalize-and-mask-email-branching")}
	fresh := func() *Resolver {
		l, err := LoadLock(filepath.Join(root, LockFileName))
		if err != nil {
			t.Fatal(err)
		}
		return &Resolver{Registry: stdRegistry(t), Root: root, Lock: l, Locked: true}
	}
	if err := fresh().Verify(ctx, targets); err != nil {
		t.Fatalf("Verify on a fresh lock: %v", err)
	}
	from := filepath.Join(root, "normalize-and-mask-email")
	if _, err := fresh().Resolve(ctx, "../pipes/mask-email", from); err != nil {
		t.Fatalf("locked Resolve: %v", err)
	}

	// tamper with a file that is hashed but is not the manifest
	star := filepath.Join(root, "pipes", "mask-email", "mask.star")
	orig := read(t, star)
	write(t, star, orig+"\n# tampered\n")
	err := fresh().Verify(ctx, targets)
	if !hasCode(err, errs.Lock) || !strings.Contains(err.Error(), "./pipes/mask-email") {
		t.Errorf("tampered file: %v", err)
	}
	_, err = fresh().Resolve(ctx, "../pipes/mask-email", from)
	if e := errs.As(err, ""); e == nil || e.Code != errs.Lock || !strings.Contains(e.Hint, "openflange update") {
		t.Errorf("locked Resolve of a tampered pipe: %v", err)
	}
	if _, err := fresh().Resolve(ctx, "../pipes/lowercase", from); err != nil {
		t.Errorf("untouched pipe must still resolve: %v", err)
	}
	write(t, star, orig)

	// a missing entry
	r := fresh()
	delete(r.Lock.Dependencies, "./pipes/lowercase")
	err = r.Verify(ctx, targets)
	if !hasCode(err, errs.Lock) || !strings.Contains(err.Error(), `"./pipes/lowercase" is not in`) {
		t.Errorf("missing entry: %v", err)
	}
	r = fresh()
	delete(r.Lock.Dependencies, "./pipes/lowercase")
	if _, err := r.Resolve(ctx, "../pipes/lowercase", from); errs.CodeOf(err) != errs.Lock {
		t.Errorf("locked Resolve of an unlocked reference: %v", err)
	}
	// locked without any lockfile
	nolock := &Resolver{Registry: stdRegistry(t), Root: root, Locked: true}
	if _, err := nolock.Resolve(ctx, "../pipes/lowercase", from); errs.CodeOf(err) != errs.Lock {
		t.Errorf("locked without lockfile: %v", err)
	}
	if err := nolock.Verify(ctx, targets); !hasCode(err, errs.Lock) {
		t.Errorf("Verify without lockfile: %v", err)
	}
}

func TestCycle(t *testing.T) {
	root, _ := filepath.EvalSymlinks(t.TempDir())
	comp := func(id, other string) {
		write(t, filepath.Join(root, id, manifest.FileName), `---
spec: openflange.org/pipe/v0.1
id: `+id+`
version: 0.1.0
title: `+id+`
description: A composite that takes part in a cycle.
inputs:
  text:
    schema: {format: json-schema, definition: {type: string}}
outputs:
  text:
    schema: {format: json-schema, definition: {type: string}}
implementation:
  type: pipeline
  path: pipeline.yaml
---
# `+id+`

Implements the [OpenFlange](https://openflange.org/) specification.
`)
		write(t, filepath.Join(root, id, "pipeline.yaml"), `spec: openflange.org/pipeline/v0.1
nodes:
  inner:
    pipe: ../`+other+`
    inputs:
      text:
        from: inputs.text
outputs:
  text:
    from: inner.outputs.text
`)
	}
	comp("a", "b")
	comp("b", "a")
	r := &Resolver{Registry: stdRegistry(t), Root: root}
	_, err := r.LockAll(context.Background(), []string{filepath.Join(root, "a")})
	if !hasCode(err, errs.Cycle) {
		t.Fatalf("want E_CYCLE, got %v", err)
	}
}

// ---- git and registry ----------------------------------------------------------

func git(t testing.TB, dir string, args ...string) string {
	t.Helper()
	cmd := osexec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", "-c", "init.defaultBranch=main"}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(minimalEnv(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

// gitRepo creates a throw-away repository holding the email example.
func gitRepo(t testing.TB) (url, commit, dir string) {
	t.Helper()
	if _, err := osexec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	dir = emailProject(t)
	git(t, dir, "init", "--quiet")
	git(t, dir, "add", ".")
	git(t, dir, "commit", "--quiet", "-m", "fixture")
	return "file://" + filepath.ToSlash(dir), git(t, dir, "rev-parse", "HEAD"), dir
}

func TestGitAndRegistryEndToEnd(t *testing.T) {
	url, commit, repo := gitRepo(t)
	ctx := context.Background()
	root, _ := filepath.EvalSymlinks(t.TempDir())
	manifestBytes := read(t, filepath.Join(repo, "pipes", "lowercase", manifest.FileName))
	index := func(integrity string) func(context.Context) (*registry.Index, error) {
		return func(context.Context) (*registry.Index, error) {
			return registry.Parse([]byte(fmt.Sprintf(`{"spec":"openflange.org/registry/v0.1","generatedAt":"2026-12-03T12:00:00Z","pipes":[
			{"id":"acme/lowercase","spec":"openflange.org/registry/v0.1","publisher":"acme","name":"lowercase","keywords":[],"languages":[],"runtimes":[],"mediaTypes":[],
			 "distribution":{"type":"git","url":%q,"path":"pipes/lowercase"},"latest":"0.1.0",
			 "versions":[{"version":"0.1.0","manifest":"https://example.invalid/OPENFLANGE.md","revision":%q,"integrity":%q}]},
			{"id":"acme/composite","spec":"openflange.org/registry/v0.1","publisher":"acme","name":"composite","keywords":[],"languages":[],"runtimes":[],"mediaTypes":[],
			 "distribution":{"type":"git","url":%q,"path":"normalize-and-mask-email"},"latest":"0.1.0",
			 "versions":[{"version":"0.1.0","manifest":"https://example.invalid/OPENFLANGE.md","revision":%q,"integrity":%q}]}]}`,
				url, commit, integrity, url, commit, BytesIntegrity([]byte(read(t, filepath.Join(repo, "normalize-and-mask-email", manifest.FileName)))))))
		}
	}
	write(t, filepath.Join(root, "pipeline.yaml"), `spec: openflange.org/pipeline/v0.1
nodes:
  lower:
    pipe: acme/lowercase@^0.1
    inputs:
      text: {from: inputs.text}
  again:
    pipe: git:`+url+`#main:pipes/lowercase
    inputs:
      text: {from: lower.outputs.text}
  comp:
    pipe: acme/composite
    inputs:
      email: {from: again.outputs.text}
outputs:
  text: {from: comp.outputs.email}
`)
	// file:// is refused unless explicitly allowed
	strict := &Resolver{Registry: stdRegistry(t), Root: root, AllowNetwork: true, Index: index(BytesIntegrity([]byte(manifestBytes)))}
	if _, err := strict.Resolve(ctx, "acme/lowercase", root); errs.CodeOf(err) != errs.Ref {
		t.Fatalf("file:// git URL must be refused: %v", err)
	}
	// the registry integrity of the manifest is verified
	wrong := &Resolver{Registry: stdRegistry(t), Root: root, AllowInsecureGit: true, Index: index("sha256-" + strings.Repeat("0", 64))}
	if _, err := wrong.Resolve(ctx, "acme/lowercase", root); errs.CodeOf(err) != errs.Lock {
		t.Fatalf("registry integrity mismatch: %v", err)
	}

	r := &Resolver{Registry: stdRegistry(t), Root: root, AllowInsecureGit: true, Index: index(BytesIntegrity([]byte(manifestBytes)))}
	res, err := r.Resolve(ctx, "acme/lowercase@^0.1", root)
	if err != nil {
		t.Fatalf("registry → git: %v", err)
	}
	wantLoc := "git:" + url + "#" + commit + ":pipes/lowercase"
	if res.Manifest.ID != "lowercase" || res.Location != wantLoc {
		t.Fatalf("resolved %+v, want location %s", res, wantLoc)
	}
	if !manifest.Within(filepath.Join(root, ".openflange", "cache"), res.Manifest.Path) {
		t.Errorf("fetched manifest is not in the cache: %s", res.Manifest.Path)
	}
	l, err := r.LockAll(ctx, []string{filepath.Join(root, "pipeline.yaml")})
	if err != nil {
		t.Fatalf("LockAll: %v", err)
	}
	for _, k := range []string{"acme/lowercase@^0.1", "git:" + url + "#main:pipes/lowercase"} {
		d := l.Dependencies[k]
		if d == nil || d.Resolved != wantLoc || d.Revision != commit || d.Version != "0.1.0" {
			t.Fatalf("%s: %+v\n%s", k, d, l.Bytes())
		}
	}
	// the same pipe by registry, by git and by local path has the same integrity
	local, _ := manifest.Load(filepath.Join(repo, "pipes", "lowercase", manifest.FileName), manifest.LoadOptions{})
	if h, _ := Integrity(local); h != l.Dependencies["acme/lowercase@^0.1"].Integrity {
		t.Error("registry, git and path references must lock to the same integrity")
	}
	// relative references inside the fetched package are keyed relative to its root
	comp := l.Dependencies["acme/composite"]
	if comp == nil || strings.Join(comp.Dependencies, ",") != "./pipes/lowercase,./pipes/mask-email" {
		t.Fatalf("composite in package: %+v\n%s", comp, l.Bytes())
	}
	if d := l.Dependencies["./pipes/mask-email"]; d == nil || d.Resolved != "git:"+url+"#"+commit+":pipes/mask-email" {
		t.Errorf("package-internal entry: %+v", d)
	}
	if err := l.Save(); err != nil {
		t.Fatal(err)
	}

	// locked + offline: no registry, no network, served from the cache at the exact commit
	l2, err := LoadLock(filepath.Join(root, LockFileName))
	if err != nil {
		t.Fatal(err)
	}
	locked := &Resolver{Registry: stdRegistry(t), Root: root, Lock: l2, Locked: true, AllowInsecureGit: true,
		Index: func(context.Context) (*registry.Index, error) {
			t.Error("a locked run contacted the registry")
			return nil, errors.New("no")
		}}
	if err := locked.Verify(ctx, []string{filepath.Join(root, "pipeline.yaml")}); err != nil {
		t.Fatalf("locked verify from cache: %v", err)
	}
	// a reference inside a fetched package cannot leave the package
	pkgDir := filepath.Dir(filepath.Dir(filepath.Dir(res.Manifest.Path)))
	if _, err := r.Resolve(ctx, "../../../../pipeline.yaml", filepath.Join(pkgDir, "normalize-and-mask-email")); errs.CodeOf(err) != errs.Path {
		t.Errorf("escape from a fetched package: %v", err)
	}

	// the branch moves: resolve keeps the pin, update moves it
	write(t, filepath.Join(repo, "pipes", "lowercase", manifest.FileName), manifestBytes+"\nA later edit.\n")
	git(t, repo, "commit", "--quiet", "-am", "edit")
	commit2 := git(t, repo, "rev-parse", "HEAD")
	gitKey := "git:" + url + "#main:pipes/lowercase"
	keep := &Resolver{Registry: stdRegistry(t), Root: root, AllowInsecureGit: true, Lock: l2, Index: r.Index}
	l3, err := keep.LockAll(ctx, []string{filepath.Join(root, "pipeline.yaml")})
	if err != nil || l3.Dependencies[gitKey].Revision != commit {
		t.Fatalf("resolve must not move a locked dependency: %v %+v", err, l3.Dependencies[gitKey])
	}
	upd := &Resolver{Registry: stdRegistry(t), Root: root, AllowInsecureGit: true, Lock: l2, Index: r.Index}
	l4, err := upd.Update(ctx, []string{filepath.Join(root, "pipeline.yaml")}, gitKey)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if l4.Dependencies[gitKey].Revision != commit2 || l4.Dependencies[gitKey].Integrity == l2.Dependencies[gitKey].Integrity {
		t.Errorf("update did not move the named reference: %+v", l4.Dependencies[gitKey])
	}
	if l4.Dependencies["acme/lowercase@^0.1"].Revision != commit {
		t.Errorf("update moved a reference that was not named")
	}
	if _, err := upd.Update(ctx, []string{filepath.Join(root, "pipeline.yaml")}, "npm:nope"); errs.CodeOf(err) != errs.Ref {
		t.Errorf("update of an unused reference: %v", err)
	}
}

// ---- npm (fake npm, no network) ---------------------------------------------------

func TestNpmFakeAndOfflineCache(t *testing.T) {
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("no /bin/sh for the fake npm")
	}
	root := emailProject(t)
	tools := t.TempDir()
	log := filepath.Join(tools, "npm.log")
	fixture := filepath.Join(root, "pipes", "lowercase", manifest.FileName)
	// A stand-in for npm: records its arguments and "installs" a package
	// containing the lowercase pipe at version 1.4.2.
	write(t, filepath.Join(tools, "npm"), `#!/bin/sh
echo "$@" >> "`+log+`"
env >> "`+log+`.env"
prefix=""; last=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--prefix" ]; then prefix="$2"; shift; fi
  last="$1"; shift
done
name="${last%@*}"
mkdir -p "$prefix/node_modules/$name/sub"
printf '{"name":"%s","version":"1.4.2","scripts":{"postinstall":"exit 1"}}' "$name" > "$prefix/node_modules/$name/package.json"
cp "`+fixture+`" "$prefix/node_modules/$name/OPENFLANGE.md"
cp "`+fixture+`" "$prefix/node_modules/$name/sub/OPENFLANGE.md"
printf '{"packages":{"node_modules/%s":{"version":"1.4.2","integrity":"sha512-ZmFrZQ=="}}}' "$name" > "$prefix/node_modules/.package-lock.json"
`)
	t.Setenv("OPENFLANGE_TEST_SECRET", "do-not-leak")
	ctx := context.Background()
	r := &Resolver{Registry: stdRegistry(t), Root: root, AllowNetwork: true, NpmPath: filepath.Join(tools, "npm")}
	res, err := r.Resolve(ctx, "npm:@acme/lower-pipe@^1.2", root)
	if err != nil {
		t.Fatalf("npm: %v", err)
	}
	if res.Manifest.ID != "lowercase" || res.Location != "npm:@acme/lower-pipe@1.4.2" {
		t.Fatalf("%+v", res)
	}
	args := read(t, log)
	for _, want := range []string{"install", "--ignore-scripts", "--no-audit", "--no-fund", "@acme/lower-pipe@^1.2"} {
		if !strings.Contains(args, want) {
			t.Errorf("npm arguments lack %s: %s", want, args)
		}
	}
	if strings.Contains(read(t, log+".env"), "do-not-leak") {
		t.Error("the subprocess environment leaked an unrelated variable")
	}
	l, err := r.LockAll(ctx, []string{"npm:@acme/lower-pipe@^1.2", "npm:@acme/lower-pipe@^1.2#sub"})
	if err != nil {
		t.Fatal(err)
	}
	d := l.Dependencies["npm:@acme/lower-pipe@^1.2"]
	if d == nil || d.Resolved != "npm:@acme/lower-pipe@1.4.2" || d.Revision != "sha512-ZmFrZQ==" || d.Version != "0.1.0" {
		t.Fatalf("%+v", d)
	}
	if s := l.Dependencies["npm:@acme/lower-pipe@^1.2#sub"]; s == nil || s.Resolved != "npm:@acme/lower-pipe@1.4.2#sub" {
		t.Fatalf("sub-path entry: %+v", s)
	}
	if err := l.Save(); err != nil {
		t.Fatal(err)
	}
	calls := strings.Count(read(t, log), "install")

	// offline, with a tool that would fail: served from the cache
	write(t, filepath.Join(tools, "npm-broken"), "#!/bin/sh\nexit 7\n")
	off := &Resolver{Registry: stdRegistry(t), Root: root, AllowNetwork: false, NpmPath: filepath.Join(tools, "npm-broken")}
	if res, err := off.Resolve(ctx, "npm:@acme/lower-pipe@^1.2", root); err != nil || res.Location != "npm:@acme/lower-pipe@1.4.2" {
		t.Fatalf("offline cache hit: %v %+v", err, res)
	}
	// locked: the exact locked version is used, again from the cache
	l2, _ := LoadLock(filepath.Join(root, LockFileName))
	locked := &Resolver{Registry: stdRegistry(t), Root: root, Lock: l2, Locked: true, NpmPath: filepath.Join(tools, "npm-broken")}
	if _, err := locked.Resolve(ctx, "npm:@acme/lower-pipe@^1.2", root); err != nil {
		t.Fatalf("locked npm from cache: %v", err)
	}
	if got := strings.Count(read(t, log), "install"); got != calls {
		t.Errorf("npm was invoked again (%d → %d)", calls, got)
	}
	// not cached and offline
	if _, err := off.Resolve(ctx, "npm:other-pipe", root); errs.CodeOf(err) != errs.Unsupported {
		t.Errorf("offline miss: %v", err)
	}
	// a failing npm is a clear E_REF
	fail := &Resolver{Registry: stdRegistry(t), Root: root, AllowNetwork: true, NpmPath: filepath.Join(tools, "npm-broken")}
	if _, err := fail.Resolve(ctx, "npm:other-pipe", root); errs.CodeOf(err) != errs.Ref {
		t.Errorf("failing npm: %v", err)
	}
}

// ---- remote pipes -------------------------------------------------------------------

func TestFetchRemote(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{}`)) }))
	defer srv.Close()
	r := &Resolver{Registry: stdRegistry(t), AllowNetwork: true}
	// loopback http is reachable (development servers); the served definition is validated
	if _, err := r.FetchRemote(context.Background(), srv.URL+"/pipes/x"); !hasCode(err, errs.Manifest) {
		t.Errorf("invalid definition: %v", err)
	}
	if _, err := r.FetchRemote(context.Background(), "http://pipes.example.com/pipes/x"); errs.CodeOf(err) != errs.Ref {
		t.Errorf("plain http to a non-loopback host must be refused: %v", err)
	}
	r.AllowNetwork = false
	if _, err := r.FetchRemote(context.Background(), "https://pipes.example.com/pipes/x"); errs.CodeOf(err) != errs.Unsupported {
		t.Errorf("offline: %v", err)
	}
}

// ---- concurrency ----------------------------------------------------------------------

func TestParallelResolve(t *testing.T) {
	root := emailProject(t)
	r := &Resolver{Registry: stdRegistry(t), Root: root}
	from := filepath.Join(root, "normalize-and-mask-email")
	refs := []string{"../pipes/lowercase", "../pipes/mask-email", "std:filter", "../normalize-and-mask-email", "pypi:x", "../pipes/nope"}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ref := refs[i%len(refs)]
			res, err := r.Resolve(context.Background(), ref, from)
			if i%len(refs) < 4 && (err != nil || res == nil || res.Manifest == nil) {
				t.Errorf("%s: %v", ref, err)
			}
			if i%len(refs) >= 4 && err == nil {
				t.Errorf("%s: expected an error", ref)
			}
		}(i)
	}
	wg.Wait()
	a, _ := r.Resolve(context.Background(), "../pipes/lowercase", from)
	b, _ := r.Resolve(context.Background(), "./../pipes/lowercase/", from)
	if a == nil || b == nil || a.Manifest != b.Manifest {
		t.Error("the same local pipe must be memoised")
	}
}

// TestIntegritySpecExample pins the worked example of lock/v0.1 §4
// (spec/examples/lock-integrity): 331 input bytes, length-prefixed.
func TestIntegritySpecExample(t *testing.T) {
	dir := filepath.Join("..", "..", "spec", "examples", "lock-integrity")
	if _, err := os.Stat(dir); err != nil {
		t.Skipf("spec repository not found at %s", dir)
	}
	m, err := manifest.Load(filepath.Join(dir, manifest.FileName), manifest.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := Integrity(m)
	if err != nil {
		t.Fatal(err)
	}
	const want = "sha256-15d63b847e6f49f702c034416dbb06ec405c907576f0d452d32a4a8fc8bbf042"
	if got != want {
		t.Fatalf("integrity = %s, want %s", got, want)
	}
}
