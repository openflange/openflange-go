package manifest

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/openflange/openflange-go/errs"
)

func TestParseGrant(t *testing.T) {
	ok := map[string]Permissions{
		"subprocess":                  {Subprocess: true},
		"subprocess=true":             {Subprocess: true},
		"network=api.example.com:443": {Network: []string{"api.example.com:443"}},
		"network=a:1,b:2":             {Network: []string{"a:1", "b:2"}},
		"remoteData=api.example.com":  {RemoteData: []string{"api.example.com"}},
		"filesystem.read=./data":      {Filesystem: Filesystem{Read: []string{"./data"}}},
		"filesystem.write=./out":      {Filesystem: Filesystem{Write: []string{"./out"}}},
		"fs.read=/tmp/x":              {Filesystem: Filesystem{Read: []string{"/tmp/x"}}},
		"fs.write=/tmp/y":             {Filesystem: Filesystem{Write: []string{"/tmp/y"}}},
		"environment=HOME":            {Environment: []string{"HOME"}},
		"env=HOME, LANG":              {Environment: []string{"HOME", "LANG"}},
		"secrets=OPENAI_API_KEY":      {Secrets: []string{"OPENAI_API_KEY"}},
		"secret=A":                    {Secrets: []string{"A"}},
	}
	for in, want := range ok {
		got, err := ParseGrant(in)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("ParseGrant(%q) = %+v, %v; want %+v", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "teleport", "network", "network=", "filesystem.read", "environment= ", "subprocess=maybe", "filesystem=./x", "=x"} {
		if _, err := ParseGrant(bad); err == nil {
			t.Errorf("ParseGrant(%q) must fail", bad)
		}
	}
}

func TestPermissionsFromValue(t *testing.T) {
	p, err := PermissionsFromValue(map[string]any{
		"subprocess": true, "network": []any{"a:443"}, "remoteData": []any{"a"}, "environment": []any{"HOME"}, "secrets": []any{"K"},
		"filesystem": map[string]any{"read": []any{"./in"}, "write": []any{"./out"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := Permissions{Subprocess: true, Network: []string{"a:443"}, RemoteData: []string{"a"}, Environment: []string{"HOME"}, Secrets: []string{"K"},
		Filesystem: Filesystem{Read: []string{"./in"}, Write: []string{"./out"}}}
	if !reflect.DeepEqual(p, want) {
		t.Errorf("got %+v", p)
	}
	if p, err := PermissionsFromValue(nil); err != nil || !p.IsZero() {
		t.Errorf("nil: %+v %v", p, err)
	}
	for name, v := range map[string]any{
		"unknown key":      map[string]any{"teleport": true},
		"subprocess str":   map[string]any{"subprocess": "yes"},
		"network scalar":   map[string]any{"network": "a:443"},
		"network non-str":  map[string]any{"network": []any{int64(1)}},
		"filesystem list":  map[string]any{"filesystem": []any{"./x"}},
		"filesystem extra": map[string]any{"filesystem": map[string]any{"execute": []any{"x"}}},
		"not a mapping":    "subprocess",
	} {
		if _, err := PermissionsFromValue(v); errs.CodeOf(err) != errs.Manifest {
			t.Errorf("%s: want E_MANIFEST, got %v", name, err)
		}
	}
}

func TestUnionAndZero(t *testing.T) {
	a := Permissions{Network: []string{"a:1"}, Environment: []string{"HOME"}, Filesystem: Filesystem{Read: []string{"/x"}}}
	b := Permissions{Subprocess: true, Network: []string{"a:1", "b:2"}, Secrets: []string{"K"}, RemoteData: []string{"h"}, Filesystem: Filesystem{Write: []string{"/y"}}}
	u := a.Union(b)
	want := Permissions{Subprocess: true, Network: []string{"a:1", "b:2"}, Environment: []string{"HOME"}, Secrets: []string{"K"}, RemoteData: []string{"h"},
		Filesystem: Filesystem{Read: []string{"/x"}, Write: []string{"/y"}}}
	if !reflect.DeepEqual(u, want) {
		t.Errorf("Union = %+v", u)
	}
	if len(a.Network) != 1 || a.Subprocess {
		t.Error("Union must not modify its operands")
	}
	var zero Permissions
	if !zero.IsZero() || u.IsZero() || !zero.Union(zero).IsZero() || !(Filesystem{}).IsZero() {
		t.Error("IsZero")
	}
	if All().IsZero() || !All().Subprocess {
		t.Error("All")
	}
}

func TestMissing(t *testing.T) {
	dir := tempDir(t)
	os.MkdirAll(filepath.Join(dir, "data", "sub"), 0o755)
	decl := Permissions{Subprocess: true, Network: []string{"api.example.com:443"}, RemoteData: []string{"api.example.com"},
		Environment: []string{"HOME"}, Secrets: []string{"KEY"}, Filesystem: Filesystem{Read: []string{"./data/sub"}, Write: []string{"out"}}}
	var none Permissions
	miss := none.Missing(decl, dir)
	want := []string{"environment: HOME", "filesystem.read: ./data/sub", "filesystem.write: out", "network: api.example.com:443", "remoteData: api.example.com", "secrets: KEY", "subprocess"}
	if !reflect.DeepEqual(miss, want) {
		t.Errorf("Missing = %q", miss)
	}
	full := Permissions{Subprocess: true, Network: []string{"API.example.com:443"}, RemoteData: []string{"api.example.com"},
		Environment: []string{"HOME"}, Secrets: []string{"KEY"}, Filesystem: Filesystem{Read: []string{filepath.Join(dir, "data")}, Write: []string{filepath.Join(dir, "out")}}}
	if miss := full.Missing(decl, dir); len(miss) != 0 {
		t.Errorf("a covering grant leaves nothing missing (a parent directory covers a path; hosts compare case-insensitively): %q", miss)
	}
	if miss := All().Missing(decl, dir); len(miss) != 0 {
		t.Errorf("trusted mode: %q", miss)
	}
	if miss := decl.Rebase(dir).Missing(decl, dir); len(miss) != 0 {
		t.Errorf("a grant equal to the declaration: %q", miss)
	}
	// exact entries only: other port, other host, sibling path, prefix-named path
	partial := Permissions{Subprocess: true, Network: []string{"api.example.com:80", "example.com:443"}, RemoteData: []string{"example.com"},
		Environment: []string{"HOME2", "home"}, Secrets: []string{"KEY2"},
		Filesystem: Filesystem{Read: []string{filepath.Join(dir, "data", "other"), filepath.Join(dir, "dat")}, Write: []string{filepath.Join(dir, "outer")}}}
	miss = partial.Missing(decl, dir)
	want = []string{"environment: HOME", "filesystem.read: ./data/sub", "filesystem.write: out", "network: api.example.com:443", "remoteData: api.example.com", "secrets: KEY"}
	if !reflect.DeepEqual(miss, want) {
		t.Errorf("near misses must not satisfy a declaration: %q", miss)
	}
	// wildcard declarations (parameter-determined) need some grant of the class
	wild := Permissions{Network: []string{Wildcard}, Filesystem: Filesystem{Read: []string{Wildcard}}}
	if miss := none.Missing(wild, dir); len(miss) != 2 {
		t.Errorf("wildcard declaration without grants: %q", miss)
	}
	if miss := (Permissions{Network: []string{"x:1"}, Filesystem: Filesystem{Read: []string{"/tmp"}}}).Missing(wild, dir); len(miss) != 0 {
		t.Errorf("wildcard declaration with grants: %q", miss)
	}
	// a symlink in the granted directory does not widen the grant
	outside := tempDir(t)
	os.Symlink(outside, filepath.Join(dir, "data", "escape"))
	g := Permissions{Filesystem: Filesystem{Read: []string{filepath.Join(dir, "data")}}}
	if miss := g.Missing(Permissions{Filesystem: Filesystem{Read: []string{"data/escape/secret"}}}, dir); len(miss) != 1 {
		t.Errorf("a path reaching outside through a symlink must not be covered: %q", miss)
	}
}

func TestExceeds(t *testing.T) {
	dir := tempDir(t)
	ceiling := Permissions{Subprocess: false, Network: []string{"a:443"}, Environment: []string{"HOME"}, Filesystem: Filesystem{Read: []string{dir}}}
	child := Permissions{Subprocess: true, Network: []string{"a:443", "b:443"}, Environment: []string{"HOME", "PATH"}, Secrets: []string{"K"}, RemoteData: []string{"a"},
		Filesystem: Filesystem{Read: []string{filepath.Join(dir, "sub"), "/etc"}, Write: []string{filepath.Join(dir, "x")}}}
	over := child.Exceeds(ceiling)
	want := []string{"environment: PATH", "filesystem.read: /etc", "filesystem.write: " + filepath.Join(dir, "x"), "network: b:443", "remoteData: a", "secrets: K", "subprocess"}
	if !reflect.DeepEqual(over, want) {
		t.Errorf("Exceeds = %q", over)
	}
	if over := ceiling.Exceeds(ceiling); len(over) != 0 {
		t.Errorf("equal grants: %q", over)
	}
	if over := child.Exceeds(All()); len(over) != 0 {
		t.Errorf("nothing exceeds trusted mode: %q", over)
	}
	if over := All().Exceeds(ceiling); len(over) < 6 {
		t.Errorf("wildcards exceed a concrete ceiling: %q", over)
	}
	var zero Permissions
	if over := zero.Exceeds(zero); len(over) != 0 {
		t.Errorf("zero: %q", over)
	}
}

func TestRebase(t *testing.T) {
	p := Permissions{Network: []string{"a:1"}, Filesystem: Filesystem{Read: []string{"./data", "/abs", Wildcard}, Write: []string{"out"}}}
	r := p.Rebase("/proj")
	if !reflect.DeepEqual(r.Filesystem.Read, []string{"/proj/data", "/abs", Wildcard}) || !reflect.DeepEqual(r.Filesystem.Write, []string{"/proj/out"}) {
		t.Errorf("Rebase = %+v", r.Filesystem)
	}
	if p.Filesystem.Read[0] != "./data" || r.Network[0] != "a:1" {
		t.Error("Rebase must copy")
	}
}

func TestAllowedHelpers(t *testing.T) {
	if !HostAllowed([]string{"a:443"}, "A:443") || HostAllowed([]string{"a:443"}, "a:80") || HostAllowed(nil, "a:443") || !HostAllowed([]string{Wildcard}, "x:1") {
		t.Error("HostAllowed")
	}
	if HostAllowed([]string{"example.com:443"}, "api.example.com:443") || HostAllowed([]string{"*.example.com:443"}, "api.example.com:443") {
		t.Error("v0.1 has no host wildcards or suffix matching")
	}
	if !NameAllowed([]string{"HOME"}, "HOME") || NameAllowed([]string{"HOME"}, "home") || NameAllowed(nil, "HOME") || !NameAllowed([]string{Wildcard}, "X") {
		t.Error("NameAllowed")
	}
	dir := tempDir(t)
	if !PathAllowed([]string{dir}, filepath.Join(dir, "a", "b")) || !PathAllowed([]string{dir}, dir) || PathAllowed([]string{filepath.Join(dir, "a")}, dir) ||
		PathAllowed([]string{dir}, dir+"-sibling") || PathAllowed(nil, dir) || !PathAllowed([]string{Wildcard}, "/anything") {
		t.Error("PathAllowed")
	}
	if PathAllowed([]string{dir}, filepath.Join(dir, "..", strings.TrimPrefix(dir+"x", filepath.Dir(dir)+"/"))) {
		t.Error("PathAllowed must clean `..`")
	}
}
