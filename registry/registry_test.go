package registry

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openflange/openflange-go/errs"
)

const sample = `{
 "spec": "openflange.org/registry/v0.1", "generatedAt": "2026-12-03T00:00:00Z", "commit": "abc",
 "pipes": [
  {"publisher":"openflange","name":"lowercase","title":"Lowercase","description":"Lower-cases strings","license":"Apache-2.0",
   "keywords":["text"],"languages":["starlark"],"runtimes":["starlark"],"mediaTypes":["application/x-ndjson"],
   "distribution":{"type":"git","url":"https://github.com/openflange/openflange-go","path":"examples/email/pipes/lowercase"},
   "deprecated":false,
   "versions":[{"version":"0.1.0","revision":"c0ffee","integrity":"sha256-aa","publishedAt":"2026-12-03","deprecated":false},
               {"version":"0.2.0","revision":"beef","deprecated":false},
               {"version":"0.3.0","revision":"dead","deprecated":true},
               {"version":"1.0.0-rc.1","revision":"rc"}],
   "latest":{"version":"0.2.0"}, "futureField": 1, "x-acme-note": "kept"},
  {"publisher":"openflange","name":"mask-email","title":"Mask email","description":"Masks the local part of e-mail addresses",
   "license":"Apache-2.0","keywords":["email","privacy"],"languages":["starlark"],"runtimes":["starlark"],
   "distribution":{"type":"git","url":"https://github.com/openflange/openflange-go"},
   "versions":[{"version":"0.1.0"}], "latest":"0.1.0"},
  {"publisher":"acme","name":"email-validate","title":"Validator","description":"Validates things","license":"MIT",
   "keywords":["validation"],"languages":["javascript"],"runtimes":["node"],"mediaTypes":["application/x-ndjson","text/csv"],
   "distribution":{"type":"npm","name":"@acme/email-validate"},"versions":[{"version":"2.1.0"}]},
  {"publisher":"acme","name":"old","description":"an email relic","distribution":{"type":"pypi","package":"old"},
   "deprecated":{"reason":"superseded","replacedBy":"acme/email-validate"},"versions":[{"version":"1.0.0"}]},
  {"publisher":"acme","name":"remote","title":"Text helper","distribution":{"type":"http","url":"https://pipes.example.com/pipes/remote"},"versions":[{"version":"0.1.0"}]},
  {"publisher":"Bad Publisher","name":"x","distribution":{"type":"git","url":"https://x"}},
  {"publisher":"acme","name":"wrongtype","keywords":"notalist"}
 ]}`

func mustParse(t *testing.T) *Index {
	t.Helper()
	idx, err := Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	return idx
}

func TestParse(t *testing.T) {
	idx := mustParse(t)
	if len(idx.Pipes) != 5 {
		t.Fatalf("pipes = %d", len(idx.Pipes))
	}
	if len(idx.Warnings) != 2 {
		t.Fatalf("warnings = %v", idx.Warnings)
	}
	e, ok := idx.Lookup("acme", "old")
	if !ok || !e.Deprecated.Deprecated || e.Deprecated.Reason != "superseded" || e.Deprecated.ReplacedBy != "acme/email-validate" {
		t.Fatalf("deprecated object not decoded: %+v", e)
	}
	e, _ = idx.Lookup("openflange", "lowercase")
	if e.Latest != "0.2.0" || len(e.Versions) != 4 || !e.Versions[2].Deprecated.Deprecated || e.ID != "openflange/lowercase" || string(e.Extensions["x-acme-note"]) != `"kept"` {
		t.Fatalf("lowercase: %+v", e)
	}
	e, _ = idx.Lookup("acme", "email-validate")
	if e.Distribution.Package != "@acme/email-validate" || e.Latest != "2.1.0" {
		t.Fatalf("npm entry: %+v", e)
	}
	// our own JSON output must be loadable again
	b, _ := json.Marshal(idx)
	for _, want := range []string{`"id":"openflange/lowercase"`, `"latest":"0.2.0"`, `"x-acme-note":"kept"`, `"deprecated":{"reason":"superseded","replacedBy":"acme/email-validate"}`, `"mediaTypes":[]`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("index JSON lacks %s", want)
		}
	}
	idx2, err := Parse(b)
	if err != nil || len(idx2.Pipes) != 5 || len(idx2.Warnings) != 0 {
		t.Fatalf("round trip: %v %v", err, idx2)
	}
	if o, _ := idx2.Lookup("acme", "old"); !o.Deprecated.Deprecated || o.Deprecated.ReplacedBy == "" {
		t.Fatalf("round trip lost deprecation: %+v", o)
	}
}

func TestParseErrors(t *testing.T) {
	if _, err := Parse([]byte(`{nope`)); errs.CodeOf(err) != errs.Format {
		t.Fatalf("bad JSON: %v", err)
	}
	if _, err := Parse([]byte(`{"spec":"openflange.org/registry/v9","pipes":[]}`)); errs.CodeOf(err) != errs.Unsupported {
		t.Fatalf("spec: %v", err)
	}
	if _, err := Parse([]byte(`{"pipes":[]}`)); errs.CodeOf(err) != errs.Format {
		t.Fatalf("missing spec: %v", err)
	}
}

func TestLoadLocal(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	p := filepath.Join(dir, "index.json")
	if err := os.WriteFile(p, []byte(sample), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, loc := range []string{p, dir, "file://" + filepath.ToSlash(p)} {
		idx, err := Load(ctx, loc)
		if err != nil || len(idx.Pipes) != 5 || idx.Source != loc {
			t.Fatalf("Load(%s): %v", loc, err)
		}
	}
	nd := filepath.Join(dir, "index.ndjson")
	lines := `{"publisher":"a","name":"one","distribution":{"type":"npm","package":"one"},"versions":[{"version":"1.0.0"}]}` + "\n\n" +
		`{"publisher":"b","name":"two","distribution":{"type":"git","url":"https://x/y"}}` + "\n"
	os.WriteFile(nd, []byte(lines), 0o644)
	idx, err := Load(ctx, nd)
	if err != nil || len(idx.Pipes) != 2 {
		t.Fatalf("ndjson: %v %+v", err, idx)
	}
	os.WriteFile(nd, []byte("{bad\n"), 0o644)
	if _, err := Load(ctx, nd); errs.CodeOf(err) != errs.Format {
		t.Fatalf("bad ndjson: %v", err)
	}
	bad := filepath.Join(dir, "bad.json")
	os.WriteFile(bad, []byte("[1,2"), 0o644)
	if _, err := Load(ctx, bad); errs.CodeOf(err) != errs.Format || !strings.Contains(err.Error(), bad) {
		t.Fatalf("bad json: %v", err)
	}
	if _, err := Load(ctx, filepath.Join(dir, "missing.json")); errs.CodeOf(err) != errs.Ref {
		t.Fatalf("missing: %v", err)
	}
	if _, err := Load(ctx, t.TempDir()); errs.CodeOf(err) != errs.Ref {
		t.Fatalf("dir without index: %v", err)
	}
}

func TestLoadHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/index.json":
			w.Write([]byte(sample))
		case "/index.ndjson":
			w.Write([]byte(`{"publisher":"a","name":"one","distribution":{"type":"npm","package":"one"}}` + "\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	ctx := context.Background()
	idx, err := Load(ctx, srv.URL+"/index.json")
	if err != nil || len(idx.Pipes) != 5 {
		t.Fatalf("http: %v", err)
	}
	if idx, err = Load(ctx, srv.URL+"/index.ndjson"); err != nil || len(idx.Pipes) != 1 {
		t.Fatalf("http ndjson: %v", err)
	}
	_, err = Load(ctx, srv.URL+"/nope.json")
	if e := errs.As(err, ""); e == nil || e.Code != errs.Ref || !strings.Contains(e.Hint, "--registry") {
		t.Fatalf("404: %v", err)
	}
	// plain http to a non-loopback host is refused without any network I/O
	if _, err := Load(ctx, "http://example.com/index.json"); errs.CodeOf(err) != errs.Ref || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("http non-loopback: %v", err)
	}
}

func TestLoadUnreachableIsFastAndClear(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // closed port: connection refused
	start := time.Now()
	_, err = Load(context.Background(), "http://"+addr+"/index.json")
	if time.Since(start) > 5*time.Second {
		t.Fatalf("took %s", time.Since(start))
	}
	e := errs.As(err, "")
	if e == nil || e.Code != errs.Ref || !strings.Contains(e.Message, addr) || !strings.Contains(e.Hint, EnvVar) || !strings.Contains(e.Hint, "not live") {
		t.Fatalf("unexpected error: %#v", e)
	}
	// a cancelled context returns immediately
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Load(ctx, "http://"+addr+"/index.json"); err == nil {
		t.Fatal("expected error")
	}
}

func TestLoadTimeout(t *testing.T) {
	stop := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-stop:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(stop)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := Load(ctx, srv.URL+"/index.json")
	if err == nil || time.Since(start) > 5*time.Second {
		t.Fatalf("err=%v after %s", err, time.Since(start))
	}
}

func ids(rs []Result) string {
	var out []string
	for _, r := range rs {
		out = append(out, r.ID)
	}
	return strings.Join(out, ",")
}

func TestSearch(t *testing.T) {
	idx := mustParse(t)
	cases := []struct {
		q    Query
		want string
	}{
		{Query{}, "acme/email-validate,acme/remote,openflange/lowercase,openflange/mask-email"},
		{Query{IncludeDeprecated: true}, "acme/email-validate,acme/old,acme/remote,openflange/lowercase,openflange/mask-email"},
		// name prefix (80) > name substring (60) > description only (10, deprecated → needs flag)
		{Query{Text: "email", IncludeDeprecated: true}, "acme/email-validate,openflange/mask-email,acme/old"},
		{Query{Text: "EMAIL"}, "acme/email-validate,openflange/mask-email"},
		{Query{Text: "lowercase"}, "openflange/lowercase"},
		{Query{Text: "openflange/lowercase"}, "openflange/lowercase"},
		{Query{Text: "text"}, "openflange/lowercase,acme/remote"}, // keyword (45) > title (30)
		{Query{Text: "email mask"}, "openflange/mask-email"},      // AND
		{Query{Text: "privacy"}, "openflange/mask-email"},
		{Query{Text: "zzz"}, ""},
		{Query{Language: "JavaScript"}, "acme/email-validate"},
		{Query{Runtime: "starlark"}, "openflange/lowercase,openflange/mask-email"},
		{Query{License: "mit"}, "acme/email-validate"},
		{Query{Distribution: "git"}, "openflange/lowercase,openflange/mask-email"},
		{Query{Distribution: "http"}, "acme/remote"},
		{Query{MediaType: "text/csv"}, "acme/email-validate"},
		{Query{Text: "email", Runtime: "starlark"}, "openflange/mask-email"},
		{Query{Limit: 2}, "acme/email-validate,acme/remote"},
	}
	for _, c := range cases {
		if got := ids(idx.Search(c.q)); got != c.want {
			t.Errorf("Search(%+v) = %q, want %q", c.q, got, c.want)
		}
	}
	if rs := idx.Search(Query{Text: "nothing-here"}); rs == nil {
		t.Error("Search must return an empty, non-nil slice (JSON [])")
	}
}

func TestResolve(t *testing.T) {
	idx := mustParse(t)
	ok := []struct{ ref, version, reference string }{
		{"openflange/lowercase", "0.2.0", "git:https://github.com/openflange/openflange-go#beef:examples/email/pipes/lowercase"},
		{"openflange/lowercase@0.1", "0.1.0", "git:https://github.com/openflange/openflange-go#c0ffee:examples/email/pipes/lowercase"},
		{"openflange/lowercase@^0.1.0", "0.1.0", "git:https://github.com/openflange/openflange-go#c0ffee:examples/email/pipes/lowercase"},
		{"openflange/lowercase@>=0.1.0", "0.2.0", "git:https://github.com/openflange/openflange-go#beef:examples/email/pipes/lowercase"},
		{"openflange/lowercase@1.0.0-rc.1", "1.0.0-rc.1", "git:https://github.com/openflange/openflange-go#rc:examples/email/pipes/lowercase"},
		{"openflange/mask-email", "0.1.0", "git:https://github.com/openflange/openflange-go#v0.1.0"},
		{"acme/email-validate@2", "2.1.0", "npm:@acme/email-validate@2.1.0"},
		{"acme/remote", "0.1.0", "https://pipes.example.com/pipes/remote"},
		{"acme/old", "1.0.0", "pypi:old@1.0.0"},
	}
	for _, c := range ok {
		r, err := idx.Resolve(c.ref)
		if err != nil {
			t.Errorf("Resolve(%s): %v", c.ref, err)
			continue
		}
		if r.Version.Version != c.version || r.Reference != c.reference {
			t.Errorf("Resolve(%s) = %s %s", c.ref, r.Version.Version, r.Reference)
		}
	}
	// deprecated versions stay resolvable, with a warning, but are not preferred
	r, err := idx.Resolve("openflange/lowercase@0.3.0")
	if err != nil || r.Version.Version != "0.3.0" || !strings.Contains(r.Warning, "deprecated") {
		t.Errorf("deprecated version: %v %+v", err, r)
	}
	if r, _ := idx.Resolve("openflange/lowercase@0.x"); r == nil || r.Version.Version != "0.2.0" || r.Warning != "" {
		t.Errorf("non-deprecated must be preferred: %+v", r)
	}
	if r, _ := idx.Resolve("acme/old"); r == nil || !strings.Contains(r.Warning, "replaced by acme/email-validate") {
		t.Errorf("deprecated entry warning: %+v", r)
	}
	_, err = idx.Resolve("openflange/lowercase@^9")
	if e := errs.As(err, ""); e == nil || e.Code != errs.Ref || !strings.Contains(e.Hint, "0.2.0") {
		t.Errorf("unsatisfiable: %v", err)
	}
	_, err = idx.Resolve("openflange/lowercas")
	if e := errs.As(err, ""); e == nil || e.Code != errs.Ref || !strings.Contains(e.Hint, "openflange/lowercase") {
		t.Errorf("unknown: %#v", e)
	}
	for _, bad := range []string{"lowercase", "Open/x", "a/b/c", "bad-/x", "openflange/lowercase@not a range", ""} {
		if _, err := idx.Resolve(bad); errs.CodeOf(err) != errs.Ref {
			t.Errorf("Resolve(%q): %v", bad, err)
		}
	}
}

func TestLocation(t *testing.T) {
	t.Setenv(EnvVar, "")
	if Location("") != DefaultURL || Location("x") != "x" {
		t.Fatal("defaults")
	}
	t.Setenv(EnvVar, "/tmp/idx")
	if Location("") != "/tmp/idx" || Location("flag") != "flag" {
		t.Fatal("env")
	}
}

func TestLatest(t *testing.T) {
	v := func(s string, dep bool) Version { return Version{Version: s, Deprecated: Deprecation{Deprecated: dep}} }
	cases := []struct {
		vs   []Version
		want string
	}{
		{[]Version{v("0.1.0", false), v("0.2.0", false), v("1.0.0-rc.1", false)}, "0.2.0"},
		{[]Version{v("0.1.0", true), v("1.0.0-rc.1", false)}, "1.0.0-rc.1"},
		{[]Version{v("0.1.0", true), v("0.2.0", true)}, "0.2.0"},
	}
	for _, c := range cases {
		if got := latestOf(c.vs); got != c.want {
			t.Errorf("latestOf = %q, want %q", got, c.want)
		}
	}
}

func TestSpecExampleIndex(t *testing.T) {
	// the normative example of registry/v0.1 §7.1
	const ex = `{"spec":"openflange.org/registry/v0.1","generatedAt":"2026-12-03T12:00:00Z","commit":"f15728a4f8ca4daed1f4ff7e9fe530e5c4b892a1",
	"pipes":[{"id":"openflange/lowercase","spec":"openflange.org/registry/v0.1","publisher":"openflange","name":"lowercase","title":"Lowercase",
	"description":"Lower-cases strings","license":"Apache-2.0","keywords":["text"],"languages":["starlark"],"runtimes":["starlark"],
	"mediaTypes":["application/x-ndjson"],"distribution":{"type":"git","url":"https://github.com/openflange/openflange-go","path":"examples/email/pipes/lowercase"},
	"deprecated":false,"latest":"0.1.0","versions":[{"version":"0.1.0","manifest":"https://raw.githubusercontent.com/openflange/openflange-go/3f1c2b7a9d0e4f5a6b7c8d9e0f1a2b3c4d5e6f70/examples/email/pipes/lowercase/OPENFLANGE.md",
	"revision":"3f1c2b7a9d0e4f5a6b7c8d9e0f1a2b3c4d5e6f70","integrity":"sha256-9b2f7c1d4e6a8b0c2d4f6a8b0c2e4f6a8b0c2d4e6f8a0b1c3d5e7f9a1b3c5d7e","publishedAt":"2026-12-03","deprecated":false}]}]}`
	idx, err := Parse([]byte(ex))
	if err != nil || len(idx.Pipes) != 1 || len(idx.Warnings) != 0 {
		t.Fatalf("%v %+v", err, idx)
	}
	r, err := idx.Resolve("openflange/lowercase@^0.1")
	if err != nil || r.Reference != "git:https://github.com/openflange/openflange-go#3f1c2b7a9d0e4f5a6b7c8d9e0f1a2b3c4d5e6f70:examples/email/pipes/lowercase" {
		t.Fatalf("%v %+v", err, r)
	}
}
