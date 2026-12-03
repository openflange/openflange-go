package pipeline

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/semver"
	"github.com/openflange/openflange-go/manifest"
)

// BasicResolver resolves local path references and `std:` / `builtin:`
// references from an adapter registry. It performs no network access and no
// locking; package `resolve` provides the full resolver (npm, git, registry,
// lockfile).
type BasicResolver struct {
	Registry *adapter.Registry
	// Root, when set, is the project root that local references may not
	// escape (E_PATH).
	Root string
}

// Resolve implements Resolver.
func (r *BasicResolver) Resolve(ctx context.Context, ref, fromDir string) (*Resolved, error) {
	if strings.HasPrefix(ref, "std:") || strings.HasPrefix(ref, "builtin:") {
		return ResolveBuiltin(r.Registry, ref)
	}
	if IsLocalRef(ref) {
		return ResolveLocal(ref, fromDir, r.Root)
	}
	return nil, errs.New(errs.Unsupported, "reference %q needs the full resolver (package resolve); only local paths, std: and builtin: are available here", ref)
}

// IsLocalRef reports whether ref is a relative or absolute project path.
func IsLocalRef(ref string) bool {
	return strings.HasPrefix(ref, "./") || strings.HasPrefix(ref, "../") || ref == "." || ref == ".." || filepath.IsAbs(ref)
}

// ResolveLocal loads the manifest at a local path reference. Relative paths
// resolve against fromDir. If root is non-empty the result must lie inside
// it (E_PATH).
func ResolveLocal(ref, fromDir, root string) (*Resolved, error) {
	p := ref
	if !filepath.IsAbs(p) {
		p = filepath.Join(fromDir, filepath.FromSlash(ref))
	}
	p = filepath.Clean(p)
	if root != "" && !manifest.Within(root, p) {
		return nil, errs.New(errs.Path, "reference %q escapes the project root %s", ref, root).
			WithHint("keep referenced pipes inside the project, or reference a published package (npm:, git:, publisher/name)")
	}
	mp, err := manifest.ManifestPath(p)
	if err != nil {
		e := errs.As(err, errs.Ref)
		return nil, errs.New(errs.Ref, "cannot resolve pipe reference %q: %s", ref, e.Message).
			WithHint("a local reference is a directory containing OPENFLANGE.md, or a manifest file path, relative to the referencing file")
	}
	m, err := manifest.Load(mp, manifest.LoadOptions{})
	if err != nil {
		return nil, err
	}
	return &Resolved{Manifest: m, Location: mp}, nil
}

// SplitVersion splits `name@range` at the last '@' (not at position 0, so
// npm scopes survive).
func SplitVersion(s string) (name, rng string) {
	if i := strings.LastIndex(s, "@"); i > 0 {
		return s[:i], s[i+1:]
	}
	return s, ""
}

// ResolveBuiltin resolves `std:<name>[@range]` or `builtin:<runtime>/<name>`
// against the registry.
func ResolveBuiltin(reg *adapter.Registry, ref string) (*Resolved, error) {
	name, rng := SplitVersion(ref)
	b, ok := reg.Builtin(name)
	if !ok {
		prefix := "std:"
		if strings.HasPrefix(ref, "builtin:") {
			prefix = "builtin:"
		}
		e := errs.New(errs.Ref, "unknown pipe %q", name)
		if strings.HasPrefix(ref, "builtin:") {
			e = errs.New(errs.Unsupported, "runtime-specific pipe %q is not provided by this runner", name)
		}
		if h := errs.DidYouMean(name, reg.BuiltinNames(prefix)); h != "" {
			return nil, e.WithHint("%s", h)
		}
		return nil, e.WithHint("run `openflange version --capabilities` to list the pipes this runner provides")
	}
	if rng != "" {
		ok, err := semver.Satisfies(b.Manifest.Version, rng)
		if err != nil {
			return nil, errs.New(errs.Ref, "invalid version range in %q: %v", ref, err)
		}
		if !ok {
			return nil, errs.New(errs.Unsupported, "%s is available in version %s, which does not satisfy %q", name, b.Manifest.Version, rng)
		}
	}
	return &Resolved{Manifest: b.Manifest, Location: name + "@" + b.Manifest.Version}, nil
}
