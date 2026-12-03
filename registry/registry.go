// Package registry reads an OpenFlange registry index
// (openflange.org/registry/v0.1): the generated `index.json` (or
// `index.ndjson`) of a Git-backed registry. It loads the index from a local
// path or a URL, searches it, and resolves `<publisher>/<name>[@range]`
// references to a distribution reference (git:, npm:, https:, ...).
//
// The default registry URL is not live yet; everything works from a local
// path, and a network failure yields a clear error instead of a hang.
package registry

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safehttp"
	"github.com/openflange/openflange-go/internal/semver"
)

// Spec is the registry spec identifier.
const Spec = "openflange.org/registry/v0.1"

// DefaultURL is the default registry index. It is NOT live yet.
const DefaultURL = "https://openflange.com/index.json"

// EnvVar names the environment variable that overrides the registry location.
const EnvVar = "OPENFLANGE_REGISTRY"

// Limits for loading an index.
const (
	MaxIndexBytes = 32 << 20
	FetchTimeout  = 15 * time.Second
)

// Location returns the registry location to use: the flag value if set, else
// $OPENFLANGE_REGISTRY, else DefaultURL.
func Location(flag string) string {
	if flag != "" {
		return flag
	}
	if v := os.Getenv(EnvVar); v != "" {
		return v
	}
	return DefaultURL
}

// Index is a loaded registry index.
type Index struct {
	Spec        string  `json:"spec"`
	GeneratedAt string  `json:"generatedAt,omitempty"`
	Commit      string  `json:"commit,omitempty"`
	Pipes       []Entry `json:"pipes"`
	// Warnings lists entries that were skipped while loading.
	Warnings []string `json:"-"`
	// Source is the location the index was loaded from.
	Source string `json:"-"`
}

// Distribution says where a pipe's package lives.
type Distribution struct {
	Type    string `json:"type"` // git | npm | http | pypi | cran | oci
	URL     string `json:"url,omitempty"`
	Path    string `json:"path,omitempty"`
	Package string `json:"package,omitempty"`
	Ref     string `json:"ref,omitempty"` // informative
}

// Deprecation is the `deprecated` member of an entry or version record:
// `false`, `true`, or `{reason, replacedBy}`. It marshals back to the same
// shapes (an object when a reason or replacement is known).
type Deprecation struct {
	Deprecated bool
	Reason     string
	ReplacedBy string // registry id <publisher>/<name> of the replacement
}

// MarshalJSON implements json.Marshaler.
func (d Deprecation) MarshalJSON() ([]byte, error) {
	if d.Deprecated && (d.Reason != "" || d.ReplacedBy != "") {
		o := map[string]string{"reason": d.Reason}
		if d.ReplacedBy != "" {
			o["replacedBy"] = d.ReplacedBy
		}
		return json.Marshal(o)
	}
	return json.Marshal(d.Deprecated)
}

// UnmarshalJSON implements json.Unmarshaler.
func (d *Deprecation) UnmarshalJSON(data []byte) error {
	*d = Deprecation{}
	if isNull(data) {
		return nil
	}
	if err := json.Unmarshal(data, &d.Deprecated); err == nil {
		return nil
	}
	var o struct {
		Reason     *string `json:"reason"`
		ReplacedBy string  `json:"replacedBy"`
	}
	if err := json.Unmarshal(data, &o); err != nil {
		return fmt.Errorf("`deprecated` must be a boolean or {reason, replacedBy}")
	}
	d.Deprecated, d.ReplacedBy = true, o.ReplacedBy
	if o.Reason != nil {
		d.Reason = *o.Reason
	}
	return nil
}

// Version is one published version of a registry entry.
type Version struct {
	Version     string      `json:"version"`
	Manifest    string      `json:"manifest,omitempty"`
	Revision    string      `json:"revision,omitempty"`
	Integrity   string      `json:"integrity,omitempty"` // sha256 of the manifest file bytes
	PublishedAt string      `json:"publishedAt,omitempty"`
	Deprecated  Deprecation `json:"deprecated"`
}

// Entry is one element of the index: a pipe entry with defaults filled in,
// plus `id` and `latest` (registry/v0.1 §7.1). Its JSON form is the index
// element shape and the stable `--json` shape of `openflange search`.
type Entry struct {
	ID           string       `json:"id"`
	Spec         string       `json:"spec"`
	Publisher    string       `json:"publisher"`
	Name         string       `json:"name"`
	Title        string       `json:"title,omitempty"`
	Description  string       `json:"description,omitempty"`
	License      string       `json:"license,omitempty"`
	Keywords     []string     `json:"keywords"`
	Languages    []string     `json:"languages"`
	Runtimes     []string     `json:"runtimes"`
	MediaTypes   []string     `json:"mediaTypes"`
	Distribution Distribution `json:"distribution"`
	Deprecated   Deprecation  `json:"deprecated"`
	Latest       string       `json:"latest"`
	Versions     []Version    `json:"versions"`
	// Extensions holds the entry's `x-` keys; they are carried through.
	Extensions map[string]json.RawMessage `json:"-"`
}

// MarshalJSON emits the index element including extension keys.
func (e Entry) MarshalJSON() ([]byte, error) {
	type plain Entry
	p := plain(e)
	for _, l := range []*[]string{&p.Keywords, &p.Languages, &p.Runtimes, &p.MediaTypes} {
		if *l == nil {
			*l = []string{}
		}
	}
	if p.Versions == nil {
		p.Versions = []Version{}
	}
	b, err := json.Marshal(p)
	if err != nil || len(e.Extensions) == 0 {
		return b, err
	}
	keys := make([]string, 0, len(e.Extensions))
	for k := range e.Extensions {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	buf := bytes.NewBuffer(b[:len(b)-1])
	for _, k := range keys {
		kb, _ := json.Marshal(k)
		buf.WriteByte(',')
		buf.Write(kb)
		buf.WriteByte(':')
		buf.Write(e.Extensions[k])
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

type rawEntry struct {
	ID           string          `json:"id"`
	Spec         string          `json:"spec"`
	Publisher    string          `json:"publisher"`
	Name         string          `json:"name"`
	Title        string          `json:"title"`
	Description  string          `json:"description"`
	License      string          `json:"license"`
	Keywords     []string        `json:"keywords"`
	Languages    []string        `json:"languages"`
	Runtimes     []string        `json:"runtimes"`
	MediaTypes   []string        `json:"mediaTypes"`
	Distribution json.RawMessage `json:"distribution"`
	Deprecated   Deprecation     `json:"deprecated"`
	Versions     []Version       `json:"versions"`
	Latest       json.RawMessage `json:"latest"`
}

func isNull(r json.RawMessage) bool {
	t := bytes.TrimSpace(r)
	return len(t) == 0 || bytes.Equal(t, []byte("null"))
}

// UnmarshalJSON decodes an index element. Reading is lenient about unknown
// keys (`x-` keys are kept as Extensions), accepts `latest` as a string or as
// an object with `version`, and accepts an npm package under `name` as well
// as `package`; it is strict about the types of known members.
func (e *Entry) UnmarshalJSON(data []byte) error {
	var r rawEntry
	if err := json.Unmarshal(data, &r); err != nil {
		return err
	}
	*e = Entry{ID: r.ID, Spec: r.Spec, Publisher: r.Publisher, Name: r.Name, Title: r.Title, Description: r.Description,
		License: r.License, Keywords: r.Keywords, Languages: r.Languages, Runtimes: r.Runtimes, MediaTypes: r.MediaTypes,
		Deprecated: r.Deprecated, Versions: r.Versions}
	if !isNull(r.Distribution) {
		var d struct {
			Type    string `json:"type"`
			URL     string `json:"url"`
			Path    string `json:"path"`
			Package string `json:"package"`
			Name    string `json:"name"`
			Ref     string `json:"ref"`
		}
		if err := json.Unmarshal(r.Distribution, &d); err != nil {
			return fmt.Errorf("`distribution` must be an object: %w", err)
		}
		e.Distribution = Distribution{Type: strings.ToLower(d.Type), URL: d.URL, Path: d.Path, Package: d.Package, Ref: d.Ref}
		if e.Distribution.Package == "" {
			e.Distribution.Package = d.Name
		}
	}
	if !isNull(r.Latest) {
		if err := json.Unmarshal(r.Latest, &e.Latest); err != nil {
			var o struct {
				Version string `json:"version"`
			}
			if err := json.Unmarshal(r.Latest, &o); err != nil {
				return fmt.Errorf("`latest` must be a version string")
			}
			e.Latest = o.Version
		}
	}
	var all map[string]json.RawMessage
	if err := json.Unmarshal(data, &all); err == nil {
		for k, v := range all {
			if strings.HasPrefix(k, "x-") {
				if e.Extensions == nil {
					e.Extensions = map[string]json.RawMessage{}
				}
				e.Extensions[k] = v
			}
		}
	}
	return nil
}

var (
	publisherRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,37}[a-z0-9])?$`)
	nameRe      = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)
)

// ValidPublisher reports whether s is a valid publisher (lower-case GitHub
// login).
func ValidPublisher(s string) bool { return publisherRe.MatchString(s) }

// ValidName reports whether s is a valid pipe name.
func ValidName(s string) bool { return nameRe.MatchString(s) }

func loadHint() string {
	return "the default registry (" + DefaultURL + ") is not live yet; pass `--registry <path|url>` or set " + EnvVar +
		" to a local index.json"
}

// Load reads a registry index from a local file, a directory containing
// index.json, a file:// URL, or an http(s) URL (bounded: 15 s, 32 MiB,
// SSRF-safe; plain HTTP only for loopback). A path ending in `.ndjson` is
// read as one entry per line. Errors are *errs.Error; network failures carry
// a hint about using a local registry and never hang.
func Load(ctx context.Context, location string) (*Index, error) {
	if location == "" {
		return nil, errs.New(errs.Ref, "no registry location given").WithHint("%s", loadHint())
	}
	var data []byte
	ndjson := false
	lower := strings.ToLower(location)
	switch {
	case strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://"):
		cctx, cancel := context.WithTimeout(ctx, FetchTimeout)
		defer cancel()
		c := safehttp.New(safehttp.Options{Timeout: FetchTimeout, MaxBytes: MaxIndexBytes})
		body, _, err := c.Get(cctx, location, nil)
		if err != nil {
			if ctx.Err() != nil {
				return nil, errs.New(errs.Cancelled, "loading registry %s was cancelled", location)
			}
			e := errs.As(err, errs.Runtime)
			msg := e.Message
			if cctx.Err() != nil {
				msg = fmt.Sprintf("no answer within %s", FetchTimeout)
			}
			// registry/v0.1 §8(1): an unreachable registry fails clearly with E_REF
			return nil, errs.New(errs.Ref, "cannot load registry index %s: %s", location, msg).WithHint("%s", loadHint())
		}
		data = body
		if u, err := url.Parse(location); err == nil {
			ndjson = strings.HasSuffix(strings.ToLower(u.Path), ".ndjson")
		}
	default:
		path := location
		if strings.HasPrefix(lower, "file://") {
			u, err := url.Parse(location)
			if err != nil || (u.Host != "" && u.Host != "localhost") {
				return nil, errs.New(errs.Ref, "invalid file URL %q for the registry", location)
			}
			path = filepath.FromSlash(u.Path)
		}
		st, err := os.Stat(path)
		if err != nil {
			return nil, errs.New(errs.Ref, "registry index %s does not exist", location).
				WithHint("pass `--registry <path|url>` pointing at an index.json (or a directory containing one)")
		}
		if st.IsDir() {
			path = filepath.Join(path, "index.json")
			if st, err = os.Stat(path); err != nil || st.IsDir() {
				return nil, errs.New(errs.Ref, "directory %s contains no index.json", location)
			}
		}
		if st.Size() > MaxIndexBytes {
			return nil, errs.New(errs.Resource, "registry index %s is %d bytes; the limit is %d", location, st.Size(), int64(MaxIndexBytes))
		}
		if data, err = os.ReadFile(path); err != nil {
			return nil, errs.New(errs.Runtime, "cannot read registry index %s", location)
		}
		ndjson = strings.HasSuffix(strings.ToLower(path), ".ndjson")
	}
	var idx *Index
	var err error
	if ndjson {
		idx, err = ParseNDJSON(data)
	} else {
		idx, err = Parse(data)
	}
	if err != nil {
		e := errs.As(err, errs.Format)
		c := *e
		c.Message = "registry index " + location + ": " + e.Message
		return nil, &c
	}
	idx.Source = location
	return idx, nil
}

// Parse decodes an index.json document.
func Parse(data []byte) (*Index, error) {
	var raw struct {
		Spec        string            `json:"spec"`
		GeneratedAt string            `json:"generatedAt"`
		Commit      string            `json:"commit"`
		Pipes       []json.RawMessage `json:"pipes"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, errs.New(errs.Format, "not a valid index document: %v", err)
	}
	if raw.Spec != Spec {
		if raw.Spec == "" {
			return nil, errs.New(errs.Format, "missing `spec` (expected %q)", Spec)
		}
		return nil, errs.New(errs.Unsupported, "unsupported spec %q; this implementation supports %q", raw.Spec, Spec)
	}
	idx := &Index{Spec: raw.Spec, GeneratedAt: raw.GeneratedAt, Commit: raw.Commit, Pipes: []Entry{}}
	for i, r := range raw.Pipes {
		idx.add(r, fmt.Sprintf("pipes[%d]", i))
	}
	idx.finish()
	return idx, nil
}

// ParseNDJSON decodes an index.ndjson document (one entry per line).
func ParseNDJSON(data []byte) (*Index, error) {
	idx := &Index{Spec: Spec, Pipes: []Entry{}}
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 64<<10), 8<<20)
	line := 0
	for sc.Scan() {
		line++
		t := bytes.TrimSpace(sc.Bytes())
		if len(t) == 0 {
			continue
		}
		if !json.Valid(t) {
			return nil, errs.New(errs.Format, "line %d is not valid JSON", line)
		}
		idx.add(append(json.RawMessage(nil), t...), fmt.Sprintf("line %d", line))
	}
	if err := sc.Err(); err != nil {
		return nil, errs.New(errs.Format, "cannot read entries: %v", err)
	}
	idx.finish()
	return idx, nil
}

func (idx *Index) add(raw json.RawMessage, where string) {
	var e Entry
	if err := json.Unmarshal(raw, &e); err != nil {
		idx.Warnings = append(idx.Warnings, fmt.Sprintf("%s skipped: %v", where, err))
		return
	}
	if !ValidPublisher(e.Publisher) || !ValidName(e.Name) {
		idx.Warnings = append(idx.Warnings, fmt.Sprintf("%s skipped: invalid publisher/name %q", where, e.Publisher+"/"+e.Name))
		return
	}
	id := e.Publisher + "/" + e.Name
	if e.ID != "" && e.ID != id {
		idx.Warnings = append(idx.Warnings, fmt.Sprintf("%s skipped: id %q does not match publisher/name %q", where, e.ID, id))
		return
	}
	e.ID = id
	if e.Spec == "" {
		e.Spec = Spec
	}
	if _, dup := idx.Lookup(e.Publisher, e.Name); dup {
		idx.Warnings = append(idx.Warnings, fmt.Sprintf("%s skipped: duplicate entry %s", where, id))
		return
	}
	for _, v := range e.Versions {
		if !semver.Valid(v.Version) {
			idx.Warnings = append(idx.Warnings, fmt.Sprintf("%s skipped: %s has invalid version %q", where, id, v.Version))
			return
		}
	}
	if e.Latest == "" {
		e.Latest = latestOf(e.Versions)
	}
	idx.Pipes = append(idx.Pipes, e)
}

// latestOf implements registry/v0.1 §7.1: the highest non-deprecated stable
// version; else the highest non-deprecated pre-release; else the highest.
func latestOf(versions []Version) string {
	var live, all []string
	for _, v := range versions {
		all = append(all, v.Version)
		if !v.Deprecated.Deprecated {
			live = append(live, v.Version)
		}
	}
	if best, ok := semver.Max(live, ""); ok {
		return best
	}
	if best, ok := highest(live); ok {
		return best
	}
	best, _ := highest(all)
	return best
}

// highest returns the highest version including pre-releases.
func highest(versions []string) (string, bool) {
	var best semver.Version
	found := false
	for _, s := range versions {
		v, err := semver.Parse(s)
		if err != nil {
			continue
		}
		if !found || semver.Compare(v, best) > 0 {
			best, found = v, true
		}
	}
	return best.String(), found
}

func (idx *Index) finish() {
	sort.SliceStable(idx.Pipes, func(i, j int) bool { return idx.Pipes[i].ID < idx.Pipes[j].ID })
}

// Lookup finds an entry by publisher and name.
func (idx *Index) Lookup(publisher, name string) (*Entry, bool) {
	for i := range idx.Pipes {
		if idx.Pipes[i].Publisher == publisher && idx.Pipes[i].Name == name {
			return &idx.Pipes[i], true
		}
	}
	return nil, false
}

// Query is a search request. Text terms are ANDed; filters are exact,
// case-insensitive membership tests.
type Query struct {
	Text              string
	Language          string
	Runtime           string
	License           string
	Distribution      string
	MediaType         string
	IncludeDeprecated bool
	Limit             int
}

// Result is one search hit.
type Result struct {
	Entry
	Score int `json:"score"`
}

func hasFold(list []string, v string) bool {
	for _, s := range list {
		if strings.EqualFold(s, v) {
			return true
		}
	}
	return false
}

// Search returns the entries matching q, best first. Ranking per term: exact
// name > name prefix > name substring > keyword > title > description; ties
// are broken by publisher/name.
func (idx *Index) Search(q Query) []Result {
	terms := strings.Fields(strings.ToLower(q.Text))
	out := []Result{}
	for _, e := range idx.Pipes {
		if e.Deprecated.Deprecated && !q.IncludeDeprecated {
			continue
		}
		if q.Language != "" && !hasFold(e.Languages, q.Language) {
			continue
		}
		if q.Runtime != "" && !hasFold(e.Runtimes, q.Runtime) {
			continue
		}
		if q.License != "" && !strings.EqualFold(e.License, q.License) {
			continue
		}
		if q.Distribution != "" && !strings.EqualFold(e.Distribution.Type, q.Distribution) {
			continue
		}
		if q.MediaType != "" && !hasFold(e.MediaTypes, q.MediaType) {
			continue
		}
		score, ok := 0, true
		name, id := strings.ToLower(e.Name), strings.ToLower(e.ID)
		title, desc := strings.ToLower(e.Title), strings.ToLower(e.Description)
		for _, t := range terms {
			s := 0
			switch {
			case name == t || id == t:
				s = 100
			case strings.HasPrefix(name, t):
				s = 80
			case strings.Contains(name, t) || strings.Contains(id, t):
				s = 60
			default:
				for _, k := range e.Keywords {
					if kl := strings.ToLower(k); kl == t {
						s = max(s, 45)
					} else if strings.Contains(kl, t) {
						s = max(s, 40)
					}
				}
				if s == 0 && strings.Contains(title, t) {
					s = 30
				}
				if s == 0 && strings.Contains(desc, t) {
					s = 10
				}
			}
			if s == 0 {
				ok = false
				break
			}
			score += s
		}
		if ok {
			out = append(out, Result{Entry: e, Score: score})
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].ID < out[j].ID
	})
	if q.Limit > 0 && len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out
}

// Resolution is the outcome of resolving a registry reference.
type Resolution struct {
	Entry   *Entry
	Version Version
	// Reference is the distribution as a pipe reference (baseline §4), e.g.
	// `git:https://github.com/o/r#<commit>:path` or `npm:pkg@1.2.3`.
	Reference string
	// Warning is set when the selected pipe or version is deprecated.
	Warning string
}

// SplitRef splits `<publisher>/<name>[@range]`.
func SplitRef(ref string) (publisher, name, rng string, ok bool) {
	body := ref
	if i := strings.LastIndex(ref, "@"); i > 0 {
		body, rng = ref[:i], ref[i+1:]
	}
	publisher, name, found := strings.Cut(body, "/")
	if !found || !ValidPublisher(publisher) || !ValidName(name) {
		return "", "", "", false
	}
	return publisher, name, rng, true
}

// Resolve resolves `<publisher>/<name>[@range]` to the highest non-deprecated
// version satisfying the range (empty range: highest stable version) and
// returns the distribution reference for it.
func (idx *Index) Resolve(ref string) (*Resolution, error) {
	pub, name, rng, ok := SplitRef(ref)
	if !ok {
		return nil, errs.New(errs.Ref, "invalid registry reference %q", ref).WithHint("expected `<publisher>/<name>[@range]`, e.g. `openflange/lowercase@^0.1`")
	}
	e, found := idx.Lookup(pub, name)
	if !found {
		ids := make([]string, len(idx.Pipes))
		for i := range idx.Pipes {
			ids[i] = idx.Pipes[i].ID
		}
		er := errs.New(errs.Ref, "pipe %q is not in the registry", pub+"/"+name)
		if h := errs.DidYouMean(pub+"/"+name, ids); h != "" {
			return nil, er.WithHint("%s", h)
		}
		return nil, er.WithHint("search the registry with `openflange search %s`", name)
	}
	if _, err := semver.ParseRange(rng); err != nil {
		return nil, errs.New(errs.Ref, "invalid version range in %q: %v", ref, err)
	}
	if len(e.Versions) == 0 {
		return nil, errs.New(errs.Ref, "registry entry %s has no published versions", e.ID)
	}
	var live, all []string
	for _, v := range e.Versions {
		all = append(all, v.Version)
		if !v.Deprecated.Deprecated {
			live = append(live, v.Version)
		}
	}
	// registry/v0.1 §8(3): without a range, `latest`; with a range, the highest
	// version satisfying it, preferring non-deprecated versions (deprecated
	// versions stay resolvable).
	best := ""
	if rng == "" {
		best = e.Latest
	} else if b, ok := semver.Max(live, rng); ok {
		best = b
	} else if b, ok := semver.Max(all, rng); ok {
		best = b
	}
	var ver Version
	found = false
	for _, v := range e.Versions {
		if v.Version == best {
			ver, found = v, true
			break
		}
	}
	if !found {
		if rng == "" {
			return nil, errs.New(errs.Ref, "registry entry %s names latest version %q, which is not among its versions", e.ID, e.Latest)
		}
		return nil, errs.New(errs.Ref, "no version of %s satisfies %q", e.ID, rng).
			WithHint("available versions: %s", strings.Join(all, ", "))
	}
	reference, err := distributionRef(e, ver)
	if err != nil {
		return nil, err
	}
	res := &Resolution{Entry: e, Version: ver, Reference: reference}
	if d := ver.Deprecated; d.Deprecated {
		res.Warning = deprecationText(e.ID+"@"+ver.Version, d)
	} else if d := e.Deprecated; d.Deprecated {
		res.Warning = deprecationText(e.ID, d)
	}
	return res, nil
}

func deprecationText(what string, d Deprecation) string {
	msg := what + " is deprecated"
	if d.Reason != "" {
		msg += ": " + d.Reason
	}
	if d.ReplacedBy != "" {
		msg += " (replaced by " + d.ReplacedBy + ")"
	}
	return msg
}

func distributionRef(e *Entry, v Version) (string, error) {
	d := e.Distribution
	switch d.Type {
	case "git":
		if d.URL == "" {
			return "", errs.New(errs.Manifest, "registry entry %s has a git distribution without `url`", e.ID)
		}
		rev := v.Revision
		if rev == "" {
			rev = "v" + v.Version
		}
		ref := "git:" + d.URL + "#" + rev
		if d.Path != "" {
			ref += ":" + d.Path
		}
		return ref, nil
	case "npm":
		pkg := d.Package
		if pkg == "" {
			return "", errs.New(errs.Manifest, "registry entry %s has an npm distribution without `package`", e.ID)
		}
		ref := "npm:" + pkg + "@" + v.Version
		if d.Path != "" {
			ref += "#" + d.Path
		}
		return ref, nil
	case "http":
		if d.URL == "" {
			return "", errs.New(errs.Manifest, "registry entry %s has an http distribution without `url`", e.ID)
		}
		return d.URL, nil
	case "pypi", "cran":
		return d.Type + ":" + d.Package + "@" + v.Version, nil
	case "oci":
		return "oci:" + strings.TrimPrefix(d.URL, "https://") + ":" + v.Version, nil
	}
	return "", errs.New(errs.Unsupported, "registry entry %s has unknown distribution type %q", e.ID, d.Type)
}
