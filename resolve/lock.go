package resolve

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safeyaml"
	"github.com/openflange/openflange-go/manifest"
)

// Lockfile constants.
const (
	LockFileName = "openflange.lock.yaml"
	LockSpec     = "openflange.org/lock/v0.1"
)

// Lockfile is a parsed `openflange.lock.yaml`.
//
// Keys (lock/v0.1 §3): every reference is keyed exactly as written, except
// that a relative path reference is rewritten relative to the project root
// (the lockfile's directory), beginning with `./` or `../` and using `/`
// separators (for example `./pipes/lowercase`), so that one pipe referenced
// from several directories has one entry. A relative reference inside a
// fetched package is written relative to that package's root.
type Lockfile struct {
	// Path is the lockfile's location.
	Path         string
	Dependencies map[string]*Dependency
	// Extra holds top-level `x-` extension keys; they are preserved on Save.
	Extra map[string]any
}

// Dependency is one locked reference.
type Dependency struct {
	// Resolved is the exact location: a path relative to the project root
	// (`pipes/lowercase`), `std:name@0.1.0`, `npm:pkg@1.2.3[#subpath]`,
	// `git:url#<commit>[:subpath]` or the https URL of a remote pipe.
	Resolved string
	// Version is the pipe contract version.
	Version string
	// Revision is the commit, npm dist integrity or remote-reported revision
	// ("" = null).
	Revision string
	// Integrity is `sha256-<hex>` (see Integrity).
	Integrity string
	// Dependencies are the lock keys of the direct dependencies.
	Dependencies []string
	// Extra holds `x-` extension keys of the entry; preserved on Save.
	Extra map[string]any
}

// Dir returns the lockfile's directory.
func (l *Lockfile) Dir() string { return filepath.Dir(l.Path) }

// LoadLock reads a lockfile. A missing file yields an error for which
// errors.Is(err, os.ErrNotExist) is true; a malformed file yields E_LOCK.
func LoadLock(path string) (*Lockfile, error) {
	st, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("lockfile %s: %w", path, os.ErrNotExist)
		}
		return nil, errs.New(errs.Lock, "cannot read lockfile").At(path, 0, 0)
	}
	if st.IsDir() || st.Size() > safeyaml.MaxSize {
		return nil, errs.New(errs.Lock, "lockfile is not a regular file of at most 1 MiB").At(path, 0, 0)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errs.New(errs.Lock, "cannot read lockfile").At(path, 0, 0)
	}
	doc, err := safeyaml.Parse(data, safeyaml.Options{File: path, Code: errs.Lock})
	if err != nil {
		e := errs.As(err, errs.Lock)
		c := *e
		c.Code = errs.Lock
		return nil, &c
	}
	d := &safeyaml.Decoder{Doc: doc, Code: errs.Lock}
	root, ok := doc.Value.(map[string]any)
	if !ok {
		return nil, errs.New(errs.Lock, "lockfile must be a YAML mapping").At(path, 1, 1)
	}
	d.Known(root, "", true, "spec", "dependencies")
	if spec := d.ReqStr(root, "", "spec"); spec != "" && spec != LockSpec {
		d.Errf(errs.Lock, "spec", "unsupported lockfile spec %q; expected %q", spec, LockSpec)
	}
	abs, _ := filepath.Abs(path)
	l := &Lockfile{Path: abs, Dependencies: map[string]*Dependency{}}
	for k, v := range root {
		if strings.HasPrefix(k, "x-") {
			if l.Extra == nil {
				l.Extra = map[string]any{}
			}
			l.Extra[k] = v
		}
	}
	if _, has := root["dependencies"]; !has {
		d.Errf(errs.Lock, "", "missing required key %q", "dependencies")
	}
	deps := d.Map(root["dependencies"], "dependencies")
	for key, v := range deps {
		p := "dependencies." + key
		m := d.Map(v, p)
		d.Known(m, p, true, "resolved", "version", "revision", "integrity", "dependencies")
		dep := &Dependency{Resolved: d.ReqStr(m, p, "resolved"), Version: d.ReqStr(m, p, "version"), Revision: d.Str(m, p, "revision"),
			Integrity: d.ReqStr(m, p, "integrity"), Dependencies: d.StrList(m, p, "dependencies")}
		if dep.Integrity != "" && !integrityRe.MatchString(dep.Integrity) {
			d.Errf(errs.Lock, p+".integrity", "integrity must be `sha256-` followed by 64 lower-case hex digits")
		}
		for k, xv := range m {
			if strings.HasPrefix(k, "x-") {
				if dep.Extra == nil {
					dep.Extra = map[string]any{}
				}
				dep.Extra[k] = xv
			}
		}
		l.Dependencies[key] = dep
	}
	if len(d.Errs) > 0 {
		for _, e := range d.Errs {
			e.Code = errs.Lock // lock/v0.1 §6: a malformed lockfile is E_LOCK
		}
		return nil, d.Errs
	}
	return l, nil
}

var integrityRe = regexp.MustCompile(`^sha256-[0-9a-f]{64}$`)

func writeExtra(b *bytes.Buffer, indent string, extra map[string]any) {
	keys := make([]string, 0, len(extra))
	for k := range extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v, err := json.Marshal(extra[k]) // JSON is valid YAML flow syntax
		if err != nil {
			continue
		}
		fmt.Fprintf(b, "%s%s: %s\n", indent, yq(k), v)
	}
}

func yq(s string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return strings.TrimRight(buf.String(), "\n")
}

// Bytes renders the lockfile deterministically (sorted keys, quoted strings).
func (l *Lockfile) Bytes() []byte {
	var b bytes.Buffer
	b.WriteString("# Generated by openflange resolve. Commit this file.\n")
	b.WriteString("spec: " + LockSpec + "\n")
	writeExtra(&b, "", l.Extra)
	if len(l.Dependencies) == 0 {
		b.WriteString("dependencies: {}\n")
		return b.Bytes()
	}
	b.WriteString("dependencies:\n")
	keys := make([]string, 0, len(l.Dependencies))
	for k := range l.Dependencies {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		d := l.Dependencies[k]
		fmt.Fprintf(&b, "  %s:\n", yq(k))
		fmt.Fprintf(&b, "    resolved: %s\n", yq(d.Resolved))
		fmt.Fprintf(&b, "    version: %s\n", yq(d.Version))
		if d.Revision == "" {
			b.WriteString("    revision: null\n")
		} else {
			fmt.Fprintf(&b, "    revision: %s\n", yq(d.Revision))
		}
		fmt.Fprintf(&b, "    integrity: %s\n", yq(d.Integrity))
		if len(d.Dependencies) > 0 {
			deps := append([]string(nil), d.Dependencies...)
			sort.Strings(deps)
			b.WriteString("    dependencies:\n")
			for _, dk := range deps {
				fmt.Fprintf(&b, "      - %s\n", yq(dk))
			}
		}
		writeExtra(&b, "    ", d.Extra)
	}
	return b.Bytes()
}

// Save writes the lockfile atomically (temporary file + rename, mode 0644).
func (l *Lockfile) Save() error {
	if l.Path == "" {
		return errs.New(errs.Lock, "lockfile has no path")
	}
	dir := filepath.Dir(l.Path)
	tmp, err := os.CreateTemp(dir, ".openflange.lock-*")
	if err != nil {
		return errs.New(errs.Lock, "cannot write lockfile in %s", dir)
	}
	name := tmp.Name()
	_, werr := tmp.Write(l.Bytes())
	cerr := tmp.Close()
	if werr == nil && cerr == nil {
		werr = os.Chmod(name, 0o644)
	}
	if werr == nil && cerr == nil {
		werr = os.Rename(name, l.Path)
	}
	if werr != nil || cerr != nil {
		os.Remove(name)
		return errs.New(errs.Lock, "cannot write lockfile %s", l.Path)
	}
	return nil
}

// FindLock walks up from startDir and returns the nearest lockfile path, or
// "" if there is none.
func FindLock(startDir string) string {
	dir, err := filepath.Abs(startDir)
	if err != nil {
		return ""
	}
	for {
		p := filepath.Join(dir, LockFileName)
		if st, err := os.Stat(p); err == nil && !st.IsDir() {
			return p
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return ""
		}
		dir = parent
	}
}

// FindRoot determines the project root for a target path: the nearest
// ancestor directory (starting at the target itself, or its directory when it
// is a file) that contains openflange.lock.yaml, openflange.yaml or .git;
// otherwise the current working directory if it contains the target;
// otherwise the target's directory.
func FindRoot(target string) string {
	abs, err := filepath.Abs(target)
	if err != nil {
		return filepath.Dir(target)
	}
	start := abs
	if st, err := os.Stat(abs); err != nil || !st.IsDir() {
		start = filepath.Dir(abs)
	}
	for dir := start; ; {
		for _, marker := range []string{LockFileName, manifest.IndexName, ".git"} {
			if _, err := os.Stat(filepath.Join(dir, marker)); err == nil {
				return dir
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	if cwd, err := os.Getwd(); err == nil && manifest.Within(cwd, abs) {
		return cwd
	}
	return start
}

// Integrity computes the lockfile integrity of a pipe (lock/v0.1 §4):
// "sha256-" followed by the lower-case hex SHA-256 of the byte string built
// as follows. Take the file set of m.Files() — the manifest plus every file
// its frontmatter references: implementation.path, a relative
// implementation.command[0] and every port schema.path (for a composite, the
// pipeline file; the pipes it uses are separate lock entries). Express each
// path relative to the manifest's directory with `/` separators and no
// leading `./`, sort the paths by their UTF-8 bytes, and for each file append
//
//	path + "\x00" + <decimal byte length of content> + "\x00" + content
//
// with the content exactly as stored. A referenced file that is missing is
// an error (E_PATH), never an empty contribution. A builtin such as
// `std:filter` has a single file: the runner's canonical manifest, hashed
// under the path `OPENFLANGE.md`.
func Integrity(m *manifest.Manifest) (string, error) {
	h := sha256.New()
	add := func(rel string, data []byte) {
		h.Write([]byte(rel))
		h.Write([]byte{0})
		h.Write([]byte(strconv.Itoa(len(data))))
		h.Write([]byte{0})
		h.Write(data)
	}
	if m.Path == "" || m.Dir == "" {
		add(manifest.FileName, m.Raw)
		return "sha256-" + hex.EncodeToString(h.Sum(nil)), nil
	}
	// every referenced path must resolve inside the package: m.Files() skips
	// the ones that do not, and a skipped file must not hash as "absent"
	var refs []string
	for _, ports := range []map[string]*manifest.Port{m.Inputs, m.Outputs} {
		for _, pt := range ports {
			if pt != nil && pt.Schema != nil && pt.Schema.Path != "" {
				refs = append(refs, pt.Schema.Path)
			}
		}
	}
	if m.Implementation.Path != "" {
		refs = append(refs, m.Implementation.Path)
	}
	sort.Strings(refs)
	for _, rel := range refs {
		if _, err := m.ResolvePath(rel); err != nil {
			e := errs.As(err, errs.Path)
			return "", errs.New(errs.Path, "file %q referenced by the manifest cannot be locked: %s", rel, e.Message).At(m.Path, 0, 0)
		}
	}
	type entry struct{ rel, abs string }
	var entries []entry
	seen := map[string]bool{}
	for _, f := range m.Files() {
		rel, err := filepath.Rel(m.Dir, f)
		if err != nil {
			return "", errs.New(errs.Path, "cannot relate %s to the manifest directory", f)
		}
		rel = filepath.ToSlash(rel)
		if !seen[rel] {
			seen[rel] = true
			entries = append(entries, entry{rel, f})
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].rel < entries[j].rel })
	for _, e := range entries {
		st, err := os.Stat(e.abs)
		if err != nil || st.IsDir() {
			return "", errs.New(errs.Path, "file %s referenced by the manifest is missing; it cannot be locked", e.rel).At(m.Path, 0, 0)
		}
		if st.Size() > maxHashedFile {
			return "", errs.New(errs.Resource, "%s is larger than %d bytes and cannot be locked", e.abs, int64(maxHashedFile))
		}
		data, err := os.ReadFile(e.abs)
		if err != nil {
			return "", errs.New(errs.Path, "cannot read %s for integrity hashing", e.abs)
		}
		add(e.rel, data)
	}
	return "sha256-" + hex.EncodeToString(h.Sum(nil)), nil
}

const maxHashedFile = 256 << 20

// BytesIntegrity returns "sha256-<hex>" of data (used for remote definitions).
func BytesIntegrity(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256-" + hex.EncodeToString(sum[:])
}
