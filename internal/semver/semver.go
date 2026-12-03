// Package semver implements SemVer 2.0 versions and the npm-style range
// subset used by OpenFlange references: exact versions, partial versions
// ("0.1", "1", "1.x", "*"), caret and tilde ranges, comparators (>=, >, <, <=,
// =), space-separated conjunction and "||" alternatives.
package semver

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Version is a parsed SemVer 2.0 version.
type Version struct {
	Major, Minor, Patch uint64
	Pre                 []string
	Build               string
	raw                 string
}

var re = regexp.MustCompile(`^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?$`)

// Valid reports whether s is a SemVer 2.0 version.
func Valid(s string) bool { return re.MatchString(s) }

// Parse parses a SemVer 2.0 version (a leading "v" is tolerated).
func Parse(s string) (Version, error) {
	m := re.FindStringSubmatch(strings.TrimPrefix(s, "v"))
	if m == nil {
		return Version{}, fmt.Errorf("invalid semantic version %q", s)
	}
	v := Version{raw: strings.TrimPrefix(s, "v"), Build: m[5]}
	v.Major, _ = strconv.ParseUint(m[1], 10, 64)
	v.Minor, _ = strconv.ParseUint(m[2], 10, 64)
	v.Patch, _ = strconv.ParseUint(m[3], 10, 64)
	if m[4] != "" {
		v.Pre = strings.Split(m[4], ".")
	}
	return v, nil
}

func (v Version) String() string { return v.raw }

// Compare returns -1, 0 or 1 (build metadata ignored).
func Compare(a, b Version) int {
	for _, p := range [][2]uint64{{a.Major, b.Major}, {a.Minor, b.Minor}, {a.Patch, b.Patch}} {
		if p[0] != p[1] {
			if p[0] < p[1] {
				return -1
			}
			return 1
		}
	}
	if len(a.Pre) == 0 && len(b.Pre) == 0 {
		return 0
	}
	if len(a.Pre) == 0 {
		return 1
	}
	if len(b.Pre) == 0 {
		return -1
	}
	for i := 0; i < len(a.Pre) && i < len(b.Pre); i++ {
		x, y := a.Pre[i], b.Pre[i]
		if x == y {
			continue
		}
		xn, xe := strconv.ParseUint(x, 10, 64)
		yn, ye := strconv.ParseUint(y, 10, 64)
		switch {
		case xe == nil && ye == nil:
			if xn < yn {
				return -1
			}
			return 1
		case xe == nil:
			return -1
		case ye == nil:
			return 1
		case x < y:
			return -1
		default:
			return 1
		}
	}
	switch {
	case len(a.Pre) < len(b.Pre):
		return -1
	case len(a.Pre) > len(b.Pre):
		return 1
	}
	return 0
}

type comparator struct {
	op string
	v  Version
}

// Range is a parsed version range.
type Range struct {
	raw  string
	alts [][]comparator
}

func (r Range) String() string { return r.raw }

func mk(maj, min, pat uint64) Version {
	return Version{Major: maj, Minor: min, Patch: pat, raw: fmt.Sprintf("%d.%d.%d", maj, min, pat)}
}

var partialRe = regexp.MustCompile(`^v?(\d+|[xX*])(?:\.(\d+|[xX*]))?(?:\.(\d+|[xX*]))?(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$`)

// partial parses "1", "1.2", "1.2.3", with wildcards; n = number of fixed parts.
func partial(s string) (v Version, n int, err error) {
	m := partialRe.FindStringSubmatch(s)
	if m == nil {
		return v, 0, fmt.Errorf("invalid version %q in range", s)
	}
	parts := [3]uint64{}
	n = 0
	for i := 0; i < 3; i++ {
		p := m[i+1]
		if p == "" || p == "x" || p == "X" || p == "*" {
			break
		}
		parts[i], err = strconv.ParseUint(p, 10, 64)
		if err != nil {
			return v, 0, err
		}
		n++
	}
	if n == 3 {
		v, err = Parse(fmt.Sprintf("%d.%d.%d%s%s", parts[0], parts[1], parts[2], m[4], m[5]))
		return v, 3, err
	}
	return mk(parts[0], parts[1], parts[2]), n, nil
}

// ParseRange parses a range expression. The empty string and "*" match any
// non-prerelease version; "latest" is treated the same.
func ParseRange(s string) (Range, error) {
	r := Range{raw: s}
	s = strings.TrimSpace(s)
	if s == "" || s == "latest" {
		s = "*"
	}
	for _, alt := range strings.Split(s, "||") {
		var cs []comparator
		toks := strings.Fields(alt)
		for i := 0; i < len(toks); i++ {
			t := toks[i]
			op := ""
			for _, o := range []string{">=", "<=", ">", "<", "=", "^", "~"} {
				if strings.HasPrefix(t, o) {
					op, t = o, strings.TrimPrefix(t, o)
					break
				}
			}
			if t == "" && i+1 < len(toks) {
				i++
				t = toks[i]
			}
			v, n, err := partial(t)
			if err != nil {
				return r, fmt.Errorf("invalid range %q: %w", r.raw, err)
			}
			upper := func() Version {
				switch n {
				case 0:
					return Version{}
				case 1:
					return mk(v.Major+1, 0, 0)
				default:
					return mk(v.Major, v.Minor+1, 0)
				}
			}
			switch op {
			case "", "=":
				if n == 3 {
					cs = append(cs, comparator{"=", v})
				} else if n > 0 {
					cs = append(cs, comparator{">=", v}, comparator{"<", upper()})
				} else {
					cs = append(cs, comparator{">=", mk(0, 0, 0)})
				}
			case "^":
				var hi Version
				switch {
				case n == 0:
					cs = append(cs, comparator{">=", mk(0, 0, 0)})
					continue
				case v.Major > 0 || n == 1:
					hi = mk(v.Major+1, 0, 0)
				case v.Minor > 0 || n == 2:
					hi = mk(0, v.Minor+1, 0)
				default:
					hi = mk(0, 0, v.Patch+1)
				}
				cs = append(cs, comparator{">=", v}, comparator{"<", hi})
			case "~":
				if n == 0 {
					cs = append(cs, comparator{">=", mk(0, 0, 0)})
					continue
				}
				cs = append(cs, comparator{">=", v}, comparator{"<", upper()})
			case ">=":
				cs = append(cs, comparator{">=", v})
			case "<":
				cs = append(cs, comparator{"<", v})
			case ">":
				if n == 3 {
					cs = append(cs, comparator{">", v})
				} else {
					cs = append(cs, comparator{">=", upper()})
				}
			case "<=":
				if n == 3 {
					cs = append(cs, comparator{"<=", v})
				} else {
					cs = append(cs, comparator{"<", upper()})
				}
			}
		}
		if len(cs) == 0 {
			cs = append(cs, comparator{">=", mk(0, 0, 0)})
		}
		r.alts = append(r.alts, cs)
	}
	return r, nil
}

// Match reports whether v satisfies the range. Prerelease versions only match
// when a comparator in the alternative names a prerelease of the same
// major.minor.patch (npm semantics).
func (r Range) Match(v Version) bool {
	for _, alt := range r.alts {
		ok := true
		preOK := len(v.Pre) == 0
		for _, c := range alt {
			cmp := Compare(v, c.v)
			switch c.op {
			case "=":
				ok = ok && cmp == 0
			case ">=":
				ok = ok && cmp >= 0
			case ">":
				ok = ok && cmp > 0
			case "<":
				ok = ok && cmp < 0
			case "<=":
				ok = ok && cmp <= 0
			}
			if len(c.v.Pre) > 0 && c.v.Major == v.Major && c.v.Minor == v.Minor && c.v.Patch == v.Patch {
				preOK = true
			}
		}
		if ok && preOK {
			return true
		}
	}
	return false
}

// Satisfies reports whether version satisfies rangeExpr.
func Satisfies(version, rangeExpr string) (bool, error) {
	v, err := Parse(version)
	if err != nil {
		return false, err
	}
	r, err := ParseRange(rangeExpr)
	if err != nil {
		return false, err
	}
	return r.Match(v), nil
}

// Max returns the highest version among candidates that satisfies rangeExpr.
func Max(candidates []string, rangeExpr string) (string, bool) {
	r, err := ParseRange(rangeExpr)
	if err != nil {
		return "", false
	}
	var best Version
	found := false
	for _, c := range candidates {
		v, err := Parse(c)
		if err != nil || !r.Match(v) {
			continue
		}
		if !found || Compare(v, best) > 0 {
			best, found = v, true
		}
	}
	return best.String(), found
}
