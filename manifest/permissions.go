package manifest

import (
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safeyaml"
)

// Wildcard in a grant list allows any value of that permission class. In a
// declaration it means "determined by parameters at run time": the consumer
// must grant something in that class and the implementation enforces the
// concrete value against the grant.
const Wildcard = "*"

func decodePermissions(d *safeyaml.Decoder, v any, path string) Permissions {
	var p Permissions
	if v == nil {
		return p
	}
	m := d.Map(v, path)
	d.Known(m, path, false, "network", "filesystem", "subprocess", "environment", "secrets", "remoteData")
	p.Network = d.StrList(m, path, "network")
	if fv, ok := m["filesystem"]; ok && fv != nil {
		fp := safeyaml.Join(path, "filesystem")
		fm := d.Map(fv, fp)
		d.Known(fm, fp, false, "read", "write")
		p.Filesystem.Read = d.StrList(fm, fp, "read")
		p.Filesystem.Write = d.StrList(fm, fp, "write")
	}
	p.Subprocess = d.Bool(m, path, "subprocess", false)
	p.Environment = d.StrList(m, path, "environment")
	p.Secrets = d.StrList(m, path, "secrets")
	p.RemoteData = d.StrList(m, path, "remoteData")
	return p
}

// PermissionsFromValue decodes a generic value (as found under `grants:` or
// `permissions:`) into Permissions.
func PermissionsFromValue(v any) (Permissions, error) {
	d := &safeyaml.Decoder{Doc: &safeyaml.Doc{}, Code: errs.Manifest}
	p := decodePermissions(d, v, "")
	return p, d.Errs.Err()
}

// ParseGrant parses one CLI grant: `subprocess`, `network=host:port`,
// `fs.read=path`, `fs.write=path` (also `filesystem.read=`), `env=NAME`,
// `secret=NAME`, `remoteData=host`. Values may be comma separated; `*` grants
// the whole class.
func ParseGrant(s string) (Permissions, error) {
	var p Permissions
	key, val, hasVal := strings.Cut(s, "=")
	vals := []string{}
	for _, v := range strings.Split(val, ",") {
		if v = strings.TrimSpace(v); v != "" {
			vals = append(vals, v)
		}
	}
	need := func() error {
		if !hasVal || len(vals) == 0 {
			return fmt.Errorf("grant %q needs a value, e.g. %s=<value>", s, key)
		}
		return nil
	}
	switch strings.ToLower(key) {
	case "subprocess":
		if hasVal && val != "true" {
			return p, fmt.Errorf("grant %q: subprocess takes no value", s)
		}
		p.Subprocess = true
		return p, nil
	case "network", "net":
		p.Network = vals
	case "fs.read", "filesystem.read", "read":
		p.Filesystem.Read = vals
	case "fs.write", "filesystem.write", "write":
		p.Filesystem.Write = vals
	case "env", "environment":
		p.Environment = vals
	case "secret", "secrets":
		p.Secrets = vals
	case "remotedata":
		p.RemoteData = vals
	default:
		return p, fmt.Errorf("unknown grant %q (expected subprocess, network=, fs.read=, fs.write=, env=, secret=, remoteData=)", s)
	}
	return p, need()
}

// All returns a grant that allows everything (explicit trusted mode).
func All() Permissions {
	w := []string{Wildcard}
	return Permissions{Network: w, Filesystem: Filesystem{Read: w, Write: w}, Subprocess: true, Environment: w, Secrets: w, RemoteData: w}
}

func union(a, b []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, l := range [][]string{a, b} {
		for _, s := range l {
			if !seen[s] {
				seen[s] = true
				out = append(out, s)
			}
		}
	}
	return out
}

// Union merges two permission sets.
func (p Permissions) Union(o Permissions) Permissions {
	return Permissions{
		Network:     union(p.Network, o.Network),
		Filesystem:  Filesystem{Read: union(p.Filesystem.Read, o.Filesystem.Read), Write: union(p.Filesystem.Write, o.Filesystem.Write)},
		Subprocess:  p.Subprocess || o.Subprocess,
		Environment: union(p.Environment, o.Environment),
		Secrets:     union(p.Secrets, o.Secrets),
		RemoteData:  union(p.RemoteData, o.RemoteData),
	}
}

// Rebase returns a copy whose relative filesystem paths are made absolute
// against dir (grants written in a pipeline file are relative to that file;
// CLI grants to the working directory).
func (p Permissions) Rebase(dir string) Permissions {
	fix := func(l []string) []string {
		if len(l) == 0 {
			return nil
		}
		out := make([]string, len(l))
		for i, s := range l {
			if s == Wildcard || filepath.IsAbs(s) {
				out[i] = s
			} else {
				out[i] = filepath.Join(dir, s)
			}
		}
		return out
	}
	c := p
	c.Filesystem = Filesystem{Read: fix(p.Filesystem.Read), Write: fix(p.Filesystem.Write)}
	return c
}

// HostAllowed reports whether a host[:port] destination is covered by a
// network-style grant list. A grant without a port covers every port of the
// host; `*` covers everything.
func HostAllowed(grants []string, hostport string) bool {
	hostport = strings.ToLower(hostport)
	host := hostport
	if i := strings.LastIndex(hostport, ":"); i >= 0 && !strings.HasSuffix(hostport, "]") {
		host = hostport[:i]
	}
	for _, g := range grants {
		g = strings.ToLower(g)
		if g == Wildcard || g == hostport || g == host {
			return true
		}
	}
	return false
}

// PathAllowed reports whether an absolute path lies under one of the granted
// paths (`*` allows any path). Symlinks are resolved where the path exists so
// that a link cannot lead outside the grant.
func PathAllowed(grants []string, path string) bool {
	abs, err := filepath.Abs(path)
	if err != nil {
		return false
	}
	real := evalExisting(abs)
	for _, g := range grants {
		if g == Wildcard {
			return true
		}
		ga, err := filepath.Abs(g)
		if err != nil {
			continue
		}
		gr := evalExisting(ga)
		if within(gr, real) {
			return true
		}
	}
	return false
}

func nameAllowed(grants []string, name string) bool {
	for _, g := range grants {
		if g == Wildcard || g == name {
			return true
		}
	}
	return false
}

// NameAllowed reports whether an environment variable or secret name is
// covered by a grant list.
func NameAllowed(grants []string, name string) bool { return nameAllowed(grants, name) }

// Missing lists the permissions declared in `declared` that the grant p does
// not cover, as human-readable entries such as "subprocess" or
// "network: api.example.com:443". Filesystem paths in declared are resolved
// against declDir. An empty result means the grant covers the declaration.
func (p Permissions) Missing(declared Permissions, declDir string) []string {
	var miss []string
	if declared.Subprocess && !p.Subprocess {
		miss = append(miss, "subprocess")
	}
	for _, n := range declared.Network {
		if n == Wildcard {
			if len(p.Network) == 0 {
				miss = append(miss, "network: (any destination chosen by parameters)")
			}
		} else if !HostAllowed(p.Network, n) {
			miss = append(miss, "network: "+n)
		}
	}
	for _, n := range declared.RemoteData {
		if n == Wildcard {
			if len(p.RemoteData) == 0 {
				miss = append(miss, "remoteData: (any destination chosen by parameters)")
			}
		} else if !HostAllowed(p.RemoteData, n) {
			miss = append(miss, "remoteData: "+n)
		}
	}
	fs := func(kind string, decl, grant []string) {
		for _, d := range decl {
			if d == Wildcard {
				if len(grant) == 0 {
					miss = append(miss, "filesystem."+kind+": (a path chosen by parameters)")
				}
				continue
			}
			abs := d
			if !filepath.IsAbs(abs) {
				abs = filepath.Join(declDir, d)
			}
			if !PathAllowed(grant, abs) {
				miss = append(miss, "filesystem."+kind+": "+d)
			}
		}
	}
	fs("read", declared.Filesystem.Read, p.Filesystem.Read)
	fs("write", declared.Filesystem.Write, p.Filesystem.Write)
	for _, e := range declared.Environment {
		if !nameAllowed(p.Environment, e) {
			miss = append(miss, "environment: "+e)
		}
	}
	for _, s := range declared.Secrets {
		if !nameAllowed(p.Secrets, s) {
			miss = append(miss, "secrets: "+s)
		}
	}
	sort.Strings(miss)
	return miss
}

// Exceeds lists what p grants beyond the ceiling (used for "composite
// children cannot exceed the parent's grants").
func (p Permissions) Exceeds(ceiling Permissions) []string {
	var over []string
	if p.Subprocess && !ceiling.Subprocess {
		over = append(over, "subprocess")
	}
	for _, n := range p.Network {
		if !HostAllowed(ceiling.Network, n) {
			over = append(over, "network: "+n)
		}
	}
	for _, n := range p.RemoteData {
		if !HostAllowed(ceiling.RemoteData, n) {
			over = append(over, "remoteData: "+n)
		}
	}
	for _, n := range p.Filesystem.Read {
		if !(n == Wildcard && nameAllowed(ceiling.Filesystem.Read, Wildcard)) && (n == Wildcard || !PathAllowed(ceiling.Filesystem.Read, n)) {
			over = append(over, "filesystem.read: "+n)
		}
	}
	for _, n := range p.Filesystem.Write {
		if !(n == Wildcard && nameAllowed(ceiling.Filesystem.Write, Wildcard)) && (n == Wildcard || !PathAllowed(ceiling.Filesystem.Write, n)) {
			over = append(over, "filesystem.write: "+n)
		}
	}
	for _, n := range p.Environment {
		if !nameAllowed(ceiling.Environment, n) {
			over = append(over, "environment: "+n)
		}
	}
	for _, n := range p.Secrets {
		if !nameAllowed(ceiling.Secrets, n) {
			over = append(over, "secrets: "+n)
		}
	}
	sort.Strings(over)
	return over
}
