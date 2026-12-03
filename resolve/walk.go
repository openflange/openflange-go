package resolve

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
)

func sprintf(format string, args ...any) string { return fmt.Sprintf(format, args...) }

// Limits against resource exhaustion (lock/v0.1 §7).
const (
	MaxDependencies = 10000
	MaxDepth        = 64
)

type walker struct {
	r       *Resolver
	md      mode
	refresh map[string]bool // keys to refresh (nil with md.refresh = all)
	out     *Lockfile
	errs    errs.List
	stack   []string // pipeline files being walked (cycle detection)
	seen    map[string]bool
	active  map[string]bool // composite entries whose pipeline is being walked
}

func (w *walker) fail(err error, file, yamlPath, node string) {
	for _, e := range errs.Flatten(err, errs.Ref) {
		if e.File == "" && file != "" {
			e = e.At(file, 0, 0).WithPath(yamlPath)
		}
		if node != "" && e.Node == "" {
			e = e.WithNode(node)
		}
		w.errs = append(w.errs, e)
	}
}

// ref resolves one reference and, transitively, its dependencies. It returns
// the lock key ("" on failure).
func (w *walker) ref(ctx context.Context, ref, fromDir, file, yamlPath, node string) string {
	md := w.md
	key := w.r.Key(ref, fromDir)
	if w.refresh != nil {
		md.refresh = w.refresh[key] || w.refresh[ref]
	}
	o, err := w.r.resolveMemo(ctx, ref, fromDir, md)
	if err != nil {
		w.fail(err, file, yamlPath, node)
		return ""
	}
	return w.entry(ctx, o, md)
}

func (w *walker) entry(ctx context.Context, o *outcome, md mode) string {
	if prev, ok := w.out.Dependencies[o.key]; ok {
		if w.active[o.key] {
			w.errs = append(w.errs, errs.New(errs.Cycle, "composite pipe %s contains itself, directly or through other composites", o.key).
				At(o.res.Manifest.Path, 0, 0).WithHint("a pipeline cannot (transitively) contain itself; break the cycle"))
			return o.key
		}
		if prev.Resolved != o.dep.Resolved {
			w.errs = append(w.errs, errs.New(errs.Lock, "lock key %q is ambiguous: it denotes both %s and %s", o.key, prev.Resolved, o.dep.Resolved).
				WithHint("two fetched packages contain a pipe at the same relative path; reference one of them by an absolute git:/npm: reference"))
		}
		return o.key
	}
	if len(w.out.Dependencies) >= MaxDependencies {
		if !w.seen["#limit"] {
			w.seen["#limit"] = true
			w.errs = append(w.errs, errs.New(errs.Resource, "more than %d dependencies", MaxDependencies))
		}
		return ""
	}
	dep := o.dep
	if old := w.r.Lock; old != nil {
		if prev := old.Dependencies[o.key]; prev != nil {
			dep.Extra = prev.Extra // preserve x- extension keys
		}
	}
	w.out.Dependencies[o.key] = &dep
	m := o.res.Manifest
	if m.Implementation.Type == manifest.ImplPipeline && m.Path != "" {
		pf, err := m.ResolvePath(m.Implementation.Path)
		if err != nil {
			w.fail(err, m.Path, "implementation.path", "")
			return o.key
		}
		// propagate a refresh to everything reachable through this entry
		sub := *w
		if md.refresh && w.refresh != nil {
			sub.refresh = nil
			sub.md.refresh = true
		}
		w.active[o.key] = true
		deps := sub.pipelineFile(ctx, pf, m.Path)
		delete(w.active, o.key)
		w.errs, w.stack = sub.errs, sub.stack
		dep.Dependencies = deps
	}
	return o.key
}

// pipelineFile walks the references of one pipeline file and returns the
// sorted, distinct lock keys of its nodes.
func (w *walker) pipelineFile(ctx context.Context, path, from string) []string {
	abs, _ := filepath.Abs(path)
	for i, s := range w.stack {
		if s == abs {
			chain := append(append([]string{}, w.stack[i:]...), abs)
			for j := range chain {
				chain[j] = filepath.Base(filepath.Dir(chain[j])) + "/" + filepath.Base(chain[j])
			}
			w.errs = append(w.errs, errs.New(errs.Cycle, "composite pipelines include each other in a cycle: %s", strings.Join(chain, " → ")).
				At(from, 0, 0).WithHint("a pipeline cannot (transitively) contain itself; break the cycle"))
			return nil
		}
	}
	if len(w.stack) >= MaxDepth {
		w.errs = append(w.errs, errs.New(errs.Resource, "composite nesting exceeds %d levels", MaxDepth).At(from, 0, 0))
		return nil
	}
	f, err := pipeline.Load(abs)
	if f == nil {
		w.fail(err, abs, "", "")
		return nil
	}
	// syntax problems of the pipeline file are reported by validation; the
	// references that could be read are still resolved here
	w.stack = append(w.stack, abs)
	defer func() { w.stack = w.stack[:len(w.stack)-1] }()
	set := map[string]bool{}
	for _, n := range f.Nodes {
		if n.Pipe == "" {
			continue
		}
		if key := w.ref(ctx, n.Pipe, f.Dir, abs, "nodes."+n.ID+".pipe", n.ID); key != "" {
			set[key] = true
		}
	}
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (w *walker) target(ctx context.Context, target string) {
	if _, serr := os.Stat(target); serr != nil && !pipeline.IsLocalRef(target) {
		// not a path: a reference (std:, npm:, git:, publisher/name, ...)
		w.ref(ctx, target, w.r.base(), "", "", "")
		return
	}
	kind, path, err := pipeline.Detect(target)
	if err != nil {
		w.fail(err, "", "", "")
		return
	}
	abs, _ := filepath.Abs(path)
	if kind == pipeline.TargetPipeline {
		w.pipelineFile(ctx, abs, abs)
		return
	}
	// a pipe: lock it under its normalised key, like a reference to it
	base := w.r.base()
	w.ref(ctx, w.r.LocalKey(localTarget(abs, base)), base, "", "", "")
}

func (r *Resolver) walk(ctx context.Context, targets []string, md mode, refresh map[string]bool) (*Lockfile, error) {
	out := &Lockfile{Dependencies: map[string]*Dependency{}}
	if r.Lock != nil {
		out.Path, out.Extra = r.Lock.Path, r.Lock.Extra
	} else {
		out.Path = filepath.Join(r.base(), LockFileName)
	}
	w := &walker{r: r, md: md, refresh: refresh, out: out, seen: map[string]bool{}, active: map[string]bool{}}
	for _, t := range targets {
		w.target(ctx, t)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	if len(w.errs) > 0 {
		return nil, dedupe(w.errs)
	}
	return out, nil
}

func dedupe(l errs.List) errs.List {
	seen := map[string]bool{}
	var out errs.List
	for _, e := range l {
		if k := e.Error(); !seen[k] {
			seen[k] = true
			out = append(out, e)
		}
	}
	return out
}

// LockAll resolves every target (pipe directories, manifest files, pipeline
// files, or references) and, transitively, every `pipe:` reference of every
// pipeline file involved, and returns a complete lockfile for them. Existing
// entries of r.Lock stay pinned (npm versions, git commits, registry
// resolutions are not moved); local pipes are re-hashed; entries that are no
// longer referenced are pruned; `x-` keys are preserved. Composite cycles are
// E_CYCLE. All problems are returned together as an errs.List. Nothing is
// written: call Save on the result.
func (r *Resolver) LockAll(ctx context.Context, targets []string) (*Lockfile, error) {
	return r.walk(ctx, targets, mode{forLock: true}, nil)
}

// Update is LockAll, except that the named references (lock keys, or references
// as written) and everything reachable through them are re-resolved to the
// newest versions their references allow. Without refs every entry is
// re-resolved.
func (r *Resolver) Update(ctx context.Context, targets []string, refs ...string) (*Lockfile, error) {
	if len(refs) == 0 {
		return r.walk(ctx, targets, mode{forLock: true, refresh: true}, nil)
	}
	set := map[string]bool{}
	for _, ref := range refs {
		set[ref] = true
	}
	out, err := r.walk(ctx, targets, mode{forLock: true}, set)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(out.Dependencies))
	for k := range out.Dependencies {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var bad errs.List
	for _, ref := range refs {
		if _, ok := out.Dependencies[ref]; !ok {
			if _, ok := out.Dependencies[r.Key(ref, r.base())]; ok {
				continue
			}
			e := errs.New(errs.Ref, "reference %q is not used by the project", ref)
			if h := errs.DidYouMean(ref, keys); h != "" {
				e = e.WithHint("%s", h)
			} else {
				e = e.WithHint("references in use: %s", strings.Join(keys, ", "))
			}
			bad = append(bad, e)
		}
	}
	if len(bad) > 0 {
		return nil, bad
	}
	return out, nil
}

// Verify checks, before anything runs, that the targets and everything they
// reference are in r.Lock and hash to their locked integrity (lock/v0.1 §6).
// A local target pipe is itself checked under its normalised key. Every
// violation is reported as E_LOCK in one errs.List.
func (r *Resolver) Verify(ctx context.Context, targets []string) error {
	if r.Lock == nil {
		return errs.List{errs.New(errs.Lock, "a locked run needs %s, which was not found", LockFileName).
			WithHint("run `openflange resolve` in the project and commit the lockfile")}
	}
	_, err := r.walk(ctx, targets, mode{locked: true, forLock: true}, nil)
	return err
}
