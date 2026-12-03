// Package resolve turns pipe references (baseline §4) into loaded manifests:
// local project paths, `std:` and `builtin:` pipes, npm packages, git
// repositories and registry references, with a project-local cache
// (`.openflange/cache`), the `openflange.lock.yaml` lockfile, integrity
// hashing, locked verification, transitive resolution and cycle detection.
//
// References and everything they point to are untrusted: paths cannot escape
// the project (or the fetched package they live in), fetches are bounded and
// HTTPS-only, npm installs never run lifecycle scripts, git clones never run
// hooks, no shell is involved, and nothing from a fetched package is executed
// by this package.
package resolve

import (
	"net/url"
	"path"
	"regexp"
	"strings"
	"unicode"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safehttp"
	"github.com/openflange/openflange-go/internal/semver"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/registry"
)

// Kind classifies a reference.
type Kind string

// Reference kinds of the v0.1 baseline.
const (
	Local    Kind = "local"
	Std      Kind = "std"
	Builtin  Kind = "builtin"
	Npm      Kind = "npm"
	Git      Kind = "git"
	HTTP     Kind = "http"
	Registry Kind = "registry"
	Pypi     Kind = "pypi"
	Cran     Kind = "cran"
	Oci      Kind = "oci"
)

// Ref is a parsed pipe reference.
type Ref struct {
	// Raw is the reference exactly as written.
	Raw  string
	Kind Kind
	// Name is the std pipe name, the builtin `<runtime>/<name>`, the npm
	// package, the registry `<publisher>/<name>`, or the pypi/cran/oci payload.
	Name string
	// Range is the version range (std, npm, registry); "" = any.
	Range string
	// Path is the local path (Local).
	Path string
	// URL is the repository URL (Git) or the remote pipe URL (HTTP).
	URL string
	// GitRef is the branch, tag or commit of a git reference ("" = default
	// branch).
	GitRef string
	// Subpath is the manifest sub-path inside an npm package or git repo.
	Subpath string
	// PipeID is the remote pipe id of an HTTP reference.
	PipeID string
}

const formsHint = "reference forms: `./path`, `std:<name>[@range]`, `builtin:<runtime>/<name>`, `npm:<pkg>[@range][#subpath]`, " +
	"`git:<https url>[#ref][:subpath]`, `https://host/base/pipes/<id>`, `<publisher>/<name>[@range]`"

var (
	npmNameRe = regexp.MustCompile(`^(@[a-z0-9~][a-z0-9._~-]*/)?[a-z0-9~][a-z0-9._~-]*$`)
	gitRefRe  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/+-]*$`)
	stdNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)
	builtinRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}/[a-z0-9][a-z0-9._-]{0,63}$`)
	rangeRe   = regexp.MustCompile(`^[0-9A-Za-z.*^~<>=|+-][0-9A-Za-z.*^~<>=|+ -]*$`)
	shaRe     = regexp.MustCompile(`^[0-9a-f]{40}$`)
)

func checkSubpath(ref, sub string) error {
	if sub == "" {
		return errs.New(errs.Ref, "reference %q has an empty sub-path", ref)
	}
	if strings.HasPrefix(sub, "/") || strings.Contains(sub, `\`) {
		return errs.New(errs.Path, "sub-path %q in reference %q must be relative and use forward slashes", sub, ref)
	}
	for _, seg := range strings.Split(sub, "/") {
		if seg == ".." {
			return errs.New(errs.Path, "sub-path %q in reference %q must not contain `..`", sub, ref)
		}
	}
	return nil
}

func checkRange(ref, rng string) error {
	if rng == "" {
		return errs.New(errs.Ref, "reference %q has an empty version range after `@`", ref)
	}
	if !rangeRe.MatchString(rng) {
		return errs.New(errs.Ref, "invalid version range %q in reference %q", rng, ref)
	}
	if _, err := semver.ParseRange(rng); err != nil {
		return errs.New(errs.Ref, "invalid version range %q in reference %q", rng, ref)
	}
	return nil
}

// ParseRef parses a pipe reference. Errors are E_REF (malformed) or E_PATH
// (unsafe sub-path).
func ParseRef(ref string) (Ref, error) {
	r := Ref{Raw: ref}
	if ref == "" {
		return r, errs.New(errs.Ref, "empty pipe reference").WithHint("%s", formsHint)
	}
	for i, c := range ref {
		// a single space is only meaningful inside a version range (`>=0.1 <0.3`)
		if c == 0 || unicode.IsControl(c) || (unicode.IsSpace(c) && (c != ' ' || !strings.Contains(ref[:i], "@"))) {
			return r, errs.New(errs.Ref, "pipe reference %q contains whitespace or control characters", ref)
		}
	}
	if strings.HasPrefix(ref, " ") || strings.HasSuffix(ref, " ") {
		return r, errs.New(errs.Ref, "pipe reference %q has leading or trailing whitespace", ref)
	}
	if pipeline.IsLocalRef(ref) {
		r.Kind, r.Path = Local, ref
		return r, nil
	}
	lower := strings.ToLower(ref)
	switch {
	case strings.HasPrefix(ref, "std:"):
		r.Kind = Std
		name, rng := pipeline.SplitVersion(ref[4:])
		if !stdNameRe.MatchString(name) {
			return r, errs.New(errs.Ref, "invalid std reference %q", ref).WithHint("expected `std:<name>[@range]`, e.g. `std:filter@0.1`")
		}
		if strings.Contains(ref[4:], "@") {
			if err := checkRange(ref, rng); err != nil {
				return r, err
			}
		}
		r.Name, r.Range = name, rng
		return r, nil
	case strings.HasPrefix(ref, "builtin:"):
		r.Kind, r.Name = Builtin, ref[8:]
		if !builtinRe.MatchString(r.Name) {
			return r, errs.New(errs.Ref, "invalid builtin reference %q", ref).WithHint("expected `builtin:<runtime>/<name>`, e.g. `builtin:datatug/query`")
		}
		return r, nil
	case strings.HasPrefix(ref, "npm:"):
		r.Kind = Npm
		body := ref[4:]
		if i := strings.Index(body, "#"); i >= 0 {
			r.Subpath = body[i+1:]
			body = body[:i]
			if err := checkSubpath(ref, r.Subpath); err != nil {
				return r, err
			}
			if strings.Contains(r.Subpath, " ") {
				return r, errs.New(errs.Ref, "sub-path in reference %q contains whitespace", ref)
			}
		}
		name := body
		if i := strings.LastIndex(body, "@"); i > 0 {
			name, r.Range = body[:i], body[i+1:]
			if err := checkRange(ref, r.Range); err != nil {
				return r, err
			}
		}
		if !npmNameRe.MatchString(name) || len(name) > 214 {
			return r, errs.New(errs.Ref, "invalid npm package name in reference %q", ref).WithHint("expected `npm:<pkg>[@range][#<manifest subpath>]`, e.g. `npm:@scope/pkg@^1.2`")
		}
		r.Name = name
		return r, nil
	case strings.HasPrefix(ref, "git:"):
		r.Kind = Git
		body := ref[4:]
		u := body
		if i := strings.Index(body, "#"); i >= 0 {
			u = body[:i]
			rest := body[i+1:]
			if j := strings.Index(rest, ":"); j >= 0 {
				r.GitRef, r.Subpath = rest[:j], rest[j+1:]
				if err := checkSubpath(ref, r.Subpath); err != nil {
					return r, err
				}
			} else {
				r.GitRef = rest
			}
			if !gitRefRe.MatchString(r.GitRef) || strings.Contains(r.GitRef, "..") {
				return r, errs.New(errs.Ref, "invalid git ref %q in reference %q", r.GitRef, ref)
			}
		} else if i := strings.Index(body, "://"); i >= 0 {
			// no ref: a ':' inside the URL path (after host[:port]/) starts the sub-path
			if slash := strings.Index(body[i+3:], "/"); slash >= 0 {
				pathStart := i + 3 + slash
				if j := strings.Index(body[pathStart:], ":"); j >= 0 {
					u = body[:pathStart+j]
					r.Subpath = body[pathStart+j+1:]
					if err := checkSubpath(ref, r.Subpath); err != nil {
						return r, err
					}
				}
			}
		}
		pu, err := url.Parse(u)
		if err != nil || pu.Host == "" || pu.User != nil || pu.RawQuery != "" || pu.Fragment != "" ||
			(pu.Scheme != "https" && pu.Scheme != "file") || strings.Trim(pu.Path, "/") == "" {
			if err == nil && pu.Scheme == "file" && pu.Host == "" && pu.Path != "" {
				r.URL = u
				return r, nil // file:///path — only usable with Resolver.AllowInsecureGit
			}
			return r, errs.New(errs.Ref, "invalid git reference %q", ref).
				WithHint("expected `git:<https url>[#<ref>][:<subpath>]` without credentials, e.g. `git:https://github.com/o/r#v1.0.0:pipes/x`")
		}
		r.URL = u
		return r, nil
	case strings.HasPrefix(lower, "https://") || strings.HasPrefix(lower, "http://"):
		r.Kind = HTTP
		pu, err := url.Parse(ref)
		if err != nil || pu.Host == "" {
			return r, errs.New(errs.Ref, "invalid URL reference %q", ref)
		}
		if pu.User != nil || pu.RawQuery != "" || pu.Fragment != "" {
			return r, errs.New(errs.Ref, "remote pipe URL %q must not contain credentials, a query string or a fragment", ref)
		}
		if pu.Scheme == "http" && !safehttp.IsLoopbackHost(pu.Hostname()) {
			return r, errs.New(errs.Ref, "remote pipe URL %q must use https (plain http is only allowed for loopback hosts)", ref)
		}
		p := strings.TrimSuffix(pu.Path, "/")
		id := path.Base(p)
		if path.Base(path.Dir(p)) != "pipes" || !manifest.ValidID(id) {
			return r, errs.New(errs.Ref, "remote pipe URL %q must end in `/pipes/<id>`", ref).WithHint("e.g. `https://host/base/pipes/validate-email`")
		}
		r.URL, r.PipeID = ref, id
		return r, nil
	}
	for _, k := range []Kind{Pypi, Cran, Oci} {
		if strings.HasPrefix(ref, string(k)+":") {
			r.Kind, r.Name = k, ref[len(k)+1:]
			if r.Name == "" {
				return r, errs.New(errs.Ref, "reference %q names no package", ref)
			}
			return r, nil
		}
	}
	if pub, name, rng, ok := registry.SplitRef(ref); ok {
		r.Kind, r.Name, r.Range = Registry, pub+"/"+name, rng
		if strings.Contains(ref, "@") {
			if err := checkRange(ref, rng); err != nil {
				return r, err
			}
		}
		return r, nil
	}
	return r, errs.New(errs.Ref, "unrecognised pipe reference %q", ref).WithHint("%s", formsHint)
}

// IsCommit reports whether a git ref is a full 40-hex commit id.
func IsCommit(ref string) bool { return shaRe.MatchString(ref) }
