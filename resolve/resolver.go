package resolve

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/registry"
)

// Resolver resolves pipe references for a project. It implements
// pipeline.Resolver and is safe for concurrent use. Configure the exported
// fields before first use and do not change them afterwards.
type Resolver struct {
	// Registry provides `std:` and `builtin:` pipes.
	Registry *adapter.Registry
	// Root is the project root: local references may not escape it (E_PATH).
	// A local reference inside a fetched package may not escape that package.
	// Empty means unrestricted.
	Root string
	// CacheDir holds fetched packages (default: Root/.openflange/cache).
	CacheDir string
	// AllowNetwork permits npm installs, git fetches and HTTP requests. When
	// false only the cache is used.
	AllowNetwork bool
	// Index lazily loads the registry index for `<publisher>/<name>`
	// references. Nil means registry references report E_UNSUPPORTED (unless
	// they are pinned by the lockfile).
	Index func(ctx context.Context) (*registry.Index, error)
	// Lock is the project's lockfile, if any. Its entries pin what npm, git
	// and registry references resolve to.
	Lock *Lockfile
	// Locked enforces the lockfile: every reference must have an entry and
	// its content must hash to the locked integrity (E_LOCK otherwise).
	Locked bool
	// AllowInsecureGit permits file:// git URLs. For tests only.
	AllowInsecureGit bool
	// NpmPath and GitPath override the tools (default: looked up on PATH when
	// first needed).
	NpmPath, GitPath string
	// Timeout bounds one fetch (default DefaultTimeout).
	Timeout time.Duration
	// Offline forbids every network request, including the fetch of a remote
	// pipe's definition that a locked run otherwise performs (lock/v0.1 §6).
	Offline bool
	// Credentials returns the bearer token for the server of a remote pipe,
	// identified by its lower-case "host:port". May be nil. Tokens are only
	// ever sent over HTTPS (or to loopback) and never across a redirect.
	Credentials func(hostport string) (token string, ok bool)
	// Warn receives non-fatal messages (deprecations, references resolved
	// outside the lockfile). May be nil; calls may be concurrent.
	Warn func(msg string)

	fetchMu  sync.Mutex // one fetch into the cache at a time
	mu       sync.Mutex
	memo     map[string]*call
	pkgRoots map[string]string // fetched package directory → its exact location
	index    *registry.Index
	indexErr error
	indexed  bool
}

type call struct {
	done chan struct{}
	out  *outcome
	err  error
}

// outcome is a fully resolved reference.
type outcome struct {
	res *pipeline.Resolved
	key string
	dep Dependency // resolved, version, revision, integrity (no dependencies)
}

type mode struct {
	locked  bool // enforce the lockfile
	forLock bool // resolving to write a lockfile (remote pipes are fetched, not refused)
	refresh bool // ignore the existing pin (update)
}

func (r *Resolver) warn(format string, args ...any) {
	if r.Warn != nil {
		r.Warn(sprintf(format, args...))
	}
}

func (r *Resolver) cacheDir() string {
	if r.CacheDir != "" {
		return r.CacheDir
	}
	root := r.Root
	if root == "" {
		root = "."
	}
	return filepath.Join(root, ".openflange", "cache")
}

// base is the directory lock keys of local references are relative to.
func (r *Resolver) base() string {
	if r.Lock != nil && r.Lock.Path != "" {
		return r.Lock.Dir()
	}
	if r.Root != "" {
		if abs, err := filepath.Abs(r.Root); err == nil {
			return abs
		}
	}
	cwd, _ := os.Getwd()
	return cwd
}

func (r *Resolver) addPkgRoot(dir, location string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pkgRoots == nil {
		r.pkgRoots = map[string]string{}
	}
	r.pkgRoots[dir] = location
}

// pkgRootOf returns the fetched package containing dir, if any.
func (r *Resolver) pkgRootOf(dir string) (root, location string, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for pr, loc := range r.pkgRoots {
		if manifest.Within(pr, dir) && len(pr) > len(root) {
			root, location, ok = pr, loc, true
		}
	}
	return
}

// localTarget turns a local reference into the absolute pipe location (the
// directory of an OPENFLANGE.md, or another manifest file).
func localTarget(ref, fromDir string) string {
	p := ref
	if !filepath.IsAbs(p) {
		p = filepath.Join(fromDir, filepath.FromSlash(ref))
	}
	p = filepath.Clean(p)
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	if filepath.Base(p) == manifest.FileName {
		p = filepath.Dir(p)
	}
	return p
}

func relSlash(base, p string) string {
	rel, err := filepath.Rel(base, p)
	if err != nil {
		return filepath.ToSlash(p)
	}
	return filepath.ToSlash(rel)
}

// LocalKey returns the lock key of the local pipe at the absolute path p:
// its path relative to the project root, beginning with `./` or `../`, or —
// inside a fetched package — relative to that package's root.
func (r *Resolver) LocalKey(p string) string {
	base := r.base()
	if root, _, ok := r.pkgRootOf(p); ok {
		base = root
	}
	rel := relSlash(base, p)
	switch {
	case rel == ".":
		return "./"
	case strings.HasPrefix(rel, "../") || rel == "..":
		return rel
	}
	return "./" + rel
}

// Key returns the lockfile key of a reference written in a file of fromDir.
func (r *Resolver) Key(ref, fromDir string) string {
	if pipeline.IsLocalRef(ref) && !filepath.IsAbs(ref) {
		return r.LocalKey(localTarget(ref, fromDir))
	}
	return ref
}

func (r *Resolver) pin(key string, md mode) *Dependency {
	if r.Lock == nil || md.refresh {
		return nil
	}
	return r.Lock.Dependencies[key]
}

// Resolve implements pipeline.Resolver. With Locked set, the reference must
// be in the lockfile and its content must match the locked integrity.
// A remote HTTP pipe (`https://host/base/pipes/<id>`) resolves to its served
// definition, bound to an `http` implementation on that server; a locked run
// still fetches the definition, because its integrity is what the lockfile
// pins (lock/v0.1 §6).
func (r *Resolver) Resolve(ctx context.Context, ref, fromDir string) (*pipeline.Resolved, error) {
	o, err := r.resolveMemo(ctx, ref, fromDir, mode{locked: r.Locked})
	if err != nil {
		return nil, err
	}
	return o.res, nil
}

func (r *Resolver) resolveMemo(ctx context.Context, ref, fromDir string, md mode) (*outcome, error) {
	mk := ref
	if pipeline.IsLocalRef(ref) {
		mk = "local\x00" + localTarget(ref, fromDir)
	}
	mk += "\x00" + sprintf("%t%t%t", md.locked, md.forLock, md.refresh)
	r.mu.Lock()
	if r.memo == nil {
		r.memo = map[string]*call{}
	}
	if c, ok := r.memo[mk]; ok {
		r.mu.Unlock()
		select {
		case <-c.done:
			return c.out, c.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	c := &call{done: make(chan struct{})}
	r.memo[mk] = c
	r.mu.Unlock()
	c.out, c.err = r.resolve(ctx, ref, fromDir, md)
	if c.err != nil && ctx.Err() != nil {
		r.mu.Lock()
		delete(r.memo, mk) // do not cache a cancellation
		r.mu.Unlock()
	}
	close(c.done)
	return c.out, c.err
}

func lockMissing(key string) *errs.Error {
	return errs.New(errs.Lock, "reference %q is not in %s", key, LockFileName).
		WithHint("run `openflange resolve` to lock it, then commit %s", LockFileName)
}

func (r *Resolver) resolve(ctx context.Context, ref, fromDir string, md mode) (*outcome, error) {
	pr, err := ParseRef(ref)
	if err != nil {
		return nil, err
	}
	key := r.Key(ref, fromDir)
	if md.locked && r.Lock == nil {
		return nil, errs.New(errs.Lock, "a locked run needs %s, which was not found", LockFileName).
			WithHint("run `openflange resolve` in the project and commit the lockfile")
	}
	pin := r.pin(key, md)
	if md.locked && pin == nil {
		return nil, lockMissing(key)
	}
	var o *outcome
	switch pr.Kind {
	case Local:
		o, err = r.resolveLocal(pr, fromDir, key)
	case Std, Builtin:
		res, berr := pipeline.ResolveBuiltin(r.Registry, ref)
		if berr != nil {
			return nil, berr
		}
		o = &outcome{res: res, dep: Dependency{Resolved: res.Location}}
	case Npm:
		o, err = r.resolveNpm(ctx, pr, pin, md)
	case Git:
		o, err = r.resolveGit(ctx, pr, pin, md)
	case Registry:
		o, err = r.resolveRegistry(ctx, pr, fromDir, pin, md)
	case HTTP:
		if !r.AllowNetwork && (!md.locked || r.Offline) {
			return nil, errs.New(errs.Unsupported, "remote pipe %s cannot be used: network access is disabled", ref).
				WithHint("a remote pipe runs on its server; drop --offline to use it")
		}
		rem, ferr := r.fetchRemote(ctx, ref)
		if ferr != nil {
			return nil, ferr
		}
		base, id, host, hostport, berr := RemoteBase(ref)
		if berr != nil {
			return nil, berr
		}
		// The served definition is the contract. Its implementation and
		// permissions describe the server's side; on this side the pipe is an
		// HTTP session with that server, which needs `network` and
		// `remoteData` for its host.
		m := *rem.Manifest
		m.Implementation = manifest.Implementation{Type: manifest.ImplHTTP, URL: base, Pipe: id}
		m.Permissions = manifest.Permissions{Network: []string{hostport}, RemoteData: []string{host}}
		o = &outcome{res: &pipeline.Resolved{Manifest: &m, Location: ref},
			dep: Dependency{Resolved: ref, Version: rem.Manifest.Version, Revision: rem.Revision, Integrity: rem.Integrity}}
		if pin != nil && pin.Revision != rem.Revision {
			r.warn("remote pipe %s now reports revision %q (locked: %q): the server was redeployed since the lockfile was written", ref, rem.Revision, pin.Revision)
		}
	case Pypi, Cran, Oci:
		return nil, errs.New(errs.Unsupported, "%s: distributions are recognised but not installable by v0.1 runners (reference %q)", pr.Kind, ref).
			WithHint("use a git:, npm: or local path distribution of the pipe instead")
	}
	if err != nil {
		return nil, err
	}
	o.key = key
	m := o.res.Manifest
	if o.dep.Version == "" {
		o.dep.Version = m.Version
	}
	if o.dep.Integrity == "" {
		if o.dep.Integrity, err = Integrity(m); err != nil {
			return nil, err
		}
	}
	if md.locked && o.dep.Integrity != pin.Integrity {
		where := m.Path
		if where == "" {
			where = o.dep.Resolved
		} else if r.Root != "" && filepath.IsAbs(where) {
			// name the file as the lockfile does: relative to the project root
			if rel, rerr := filepath.Rel(r.Root, where); rerr == nil && !strings.HasPrefix(rel, "..") {
				where = "./" + filepath.ToSlash(rel)
			}
		}
		return nil, errs.New(errs.Lock, "reference %q does not match %s: %s now hashes to %s…, the lockfile has %s…",
			key, LockFileName, where, clip(o.dep.Integrity, 19), clip(pin.Integrity, 19)).
			WithHint("run `openflange update %s` if the change is intended", key).
			WithDetail("expected", pin.Integrity).WithDetail("actual", o.dep.Integrity)
	}
	if !md.locked && !md.forLock && r.Lock != nil && pin == nil && pr.Kind != Std && pr.Kind != Builtin {
		r.warn("reference %q is not locked; run `openflange resolve`", key)
	}
	return o, nil
}

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// checkInside enforces that p stays inside root, lexically and after
// resolving symbolic links.
func checkInside(root, p, ref string) error {
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return errs.New(errs.Path, "cannot resolve the root %s", root)
	}
	escape := func(how string) error {
		return errs.New(errs.Path, "reference %q escapes %s%s", ref, rootAbs, how).
			WithHint("keep referenced pipes inside the project (or package), or reference a published package (npm:, git:, publisher/name)")
	}
	if !manifest.Within(rootAbs, p) {
		return escape("")
	}
	realRoot, err1 := filepath.EvalSymlinks(rootAbs)
	realP, err2 := filepath.EvalSymlinks(p)
	if err1 == nil && err2 == nil && !manifest.Within(realRoot, realP) {
		return escape(" through a symbolic link")
	}
	return nil
}

func (r *Resolver) resolveLocal(pr Ref, fromDir, key string) (*outcome, error) {
	target := localTarget(pr.Path, fromDir)
	if !filepath.IsAbs(pr.Path) && filepath.Base(filepath.Clean(pr.Path)) != manifest.FileName {
		// keep a manifest file with another name addressable
		if st, err := os.Stat(filepath.Join(fromDir, filepath.FromSlash(pr.Path))); err == nil && !st.IsDir() {
			target, _ = filepath.Abs(filepath.Join(fromDir, filepath.FromSlash(pr.Path)))
		}
	}
	pkgRoot, pkgLoc, inPkg := r.pkgRootOf(fromDir)
	root := r.Root
	if inPkg {
		root = pkgRoot
	}
	if root != "" {
		if err := checkInside(root, target, pr.Raw); err != nil {
			return nil, err
		}
	}
	mp, err := manifest.ManifestPath(target)
	if err != nil {
		e := errs.As(err, errs.Ref)
		return nil, errs.New(errs.Ref, "cannot resolve pipe reference %q: %s", pr.Raw, e.Message).
			WithHint("a local reference is a directory containing OPENFLANGE.md, or a manifest file path, relative to the referencing file")
	}
	if root != "" {
		if err := checkInside(root, mp, pr.Raw); err != nil {
			return nil, err
		}
	}
	lo := manifest.LoadOptions{}
	if inPkg {
		lo.Root = pkgRoot
	}
	m, err := manifest.Load(mp, lo)
	if err != nil {
		return nil, err
	}
	o := &outcome{res: &pipeline.Resolved{Manifest: m, Location: mp}}
	if inPkg {
		sub := relSlash(pkgRoot, target)
		sep := ":"
		if strings.HasPrefix(pkgLoc, "npm:") {
			sep = "#"
		}
		o.dep.Resolved = pkgLoc + sep + sub
	} else {
		rel := strings.TrimPrefix(key, "./")
		if rel == "" {
			rel = "."
		}
		if filepath.IsAbs(pr.Path) {
			rel = filepath.ToSlash(target)
		}
		o.dep.Resolved = rel
	}
	return o, nil
}

// loadFromPackage loads the manifest of a fetched package: the given
// sub-path, or the package's default pipe.
func loadFromPackage(pkgDir, sub, ref string) (*manifest.Manifest, error) {
	target := pkgDir
	if sub != "" {
		p, err := manifest.SafeJoin(pkgDir, pkgDir, sub)
		if err != nil {
			return nil, err
		}
		target = p
	}
	mp, err := manifest.ManifestPath(target)
	if err != nil {
		e := errs.As(err, errs.Ref)
		return nil, errs.New(errs.Ref, "package of reference %q has no pipe there: %s", ref, e.Message).
			WithHint("name the manifest with a sub-path, or add OPENFLANGE.md (or an openflange.yaml default) at the package root")
	}
	if err := checkInside(pkgDir, mp, ref); err != nil {
		return nil, err
	}
	return manifest.Load(mp, manifest.LoadOptions{Root: pkgDir})
}

func (r *Resolver) resolveNpm(ctx context.Context, pr Ref, pin *Dependency, md mode) (*outcome, error) {
	spec := pr.Range
	if pin != nil {
		ppr, err := ParseRef(pin.Resolved)
		if err != nil || ppr.Kind != Npm || ppr.Name != pr.Name || ppr.Range == "" {
			return nil, errs.New(errs.Lock, "lock entry for %q has an unusable `resolved` value %q", pr.Raw, pin.Resolved).
				WithHint("run `openflange update %s`", pr.Raw)
		}
		spec = ppr.Range // the exact locked version; the range is not re-evaluated
	}
	dir, version, revision, err := r.fetchNpm(ctx, pr.Name, spec, md.refresh)
	if err != nil {
		return nil, err
	}
	loc := "npm:" + pr.Name + "@" + version
	r.addPkgRoot(dir, loc)
	m, err := loadFromPackage(dir, pr.Subpath, pr.Raw)
	if err != nil {
		return nil, err
	}
	if pr.Subpath != "" {
		loc += "#" + pr.Subpath
	}
	return &outcome{res: &pipeline.Resolved{Manifest: m, Location: loc}, dep: Dependency{Resolved: loc, Revision: revision}}, nil
}

func (r *Resolver) resolveGit(ctx context.Context, pr Ref, pin *Dependency, md mode) (*outcome, error) {
	ref := pr.GitRef
	if pin != nil {
		ppr, err := ParseRef(pin.Resolved)
		if err != nil || ppr.Kind != Git || ppr.URL != pr.URL || !IsCommit(ppr.GitRef) {
			return nil, errs.New(errs.Lock, "lock entry for %q has an unusable `resolved` value %q", pr.Raw, pin.Resolved).
				WithHint("run `openflange update %s`", pr.Raw)
		}
		ref = ppr.GitRef // the exact locked commit; branches and tags are not looked up again
	}
	dir, commit, err := r.fetchGit(ctx, pr.URL, ref, md.refresh)
	if err != nil {
		return nil, err
	}
	base := "git:" + pr.URL + "#" + commit
	r.addPkgRoot(dir, base)
	m, err := loadFromPackage(dir, pr.Subpath, pr.Raw)
	if err != nil {
		return nil, err
	}
	loc := base
	if pr.Subpath != "" {
		loc += ":" + pr.Subpath
	}
	return &outcome{res: &pipeline.Resolved{Manifest: m, Location: loc}, dep: Dependency{Resolved: loc, Revision: commit}}, nil
}

func (r *Resolver) loadIndex(ctx context.Context) (*registry.Index, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.indexed {
		return r.index, r.indexErr
	}
	if r.Index == nil {
		return nil, errs.New(errs.Unsupported, "registry references need a configured registry index").
			WithHint("pass `--registry <path|url>` or set OPENFLANGE_REGISTRY; the default registry is not live yet")
	}
	r.index, r.indexErr = r.Index(ctx)
	if ctx.Err() == nil {
		r.indexed = true
	}
	return r.index, r.indexErr
}

func (r *Resolver) resolveRegistry(ctx context.Context, pr Ref, fromDir string, pin *Dependency, md mode) (*outcome, error) {
	target := ""
	var want string // registry integrity of the manifest file
	if pin != nil {
		// lock/v0.1 §6: a pinned reference never contacts the registry
		target = pin.Resolved
	} else {
		idx, err := r.loadIndex(ctx)
		if err != nil {
			return nil, err
		}
		res, err := idx.Resolve(pr.Raw)
		if err != nil {
			return nil, err
		}
		if res.Warning != "" {
			r.warn("%s", res.Warning)
		}
		target, want = res.Reference, res.Version.Integrity
	}
	tr, err := ParseRef(target)
	if err != nil {
		return nil, err
	}
	var o *outcome
	sub := mode{forLock: md.forLock, refresh: md.refresh}
	switch tr.Kind {
	case Git:
		o, err = r.resolveGit(ctx, tr, nil, sub)
	case Npm:
		o, err = r.resolveNpm(ctx, tr, nil, sub)
	case Registry, Local, Std, Builtin:
		return nil, errs.New(errs.Ref, "registry entry %s resolves to %q, which is not a distribution reference", pr.Name, target)
	default:
		sub.locked = false
		o, err = r.resolve(ctx, target, fromDir, sub)
	}
	if err != nil {
		return nil, err
	}
	if want != "" && tr.Kind != HTTP {
		if got := BytesIntegrity(o.res.Manifest.Raw); got != want {
			return nil, errs.New(errs.Lock, "the manifest fetched for %s hashes to %s…, but the registry records %s…", pr.Raw, clip(got, 19), clip(want, 19)).
				WithHint("the distribution does not match the registry entry; do not use it, and report it to the registry")
		}
	}
	return o, nil
}
