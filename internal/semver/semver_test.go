package semver

import "testing"

func TestValidAndParse(t *testing.T) {
	for _, s := range []string{"0.1.0", "1.2.3", "10.20.30", "1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-0.3.7", "1.0.0-x.7.z.92", "1.0.0+build.5", "1.0.0-rc.1+sha.abc"} {
		if !Valid(s) {
			t.Errorf("Valid(%q) = false", s)
		}
		v, err := Parse(s)
		if err != nil {
			t.Errorf("Parse(%q): %v", s, err)
		} else if v.String() != s {
			t.Errorf("round trip %q -> %q", s, v.String())
		}
	}
	for _, s := range []string{"", "1", "1.2", "1.2.3.4", "01.2.3", "1.02.3", "1.2.03", "1.2.3-", "1.2.3-01", "1.2.3-a..b", "a.b.c", "1.2.x", "1.2.3 ", "-1.2.3", "1.2.3+"} {
		if Valid(s) {
			t.Errorf("Valid(%q) = true", s)
		}
	}
	if v, err := Parse("v1.2.3"); err != nil || v.Major != 1 || v.Minor != 2 || v.Patch != 3 {
		t.Errorf("leading v: %+v %v", v, err)
	}
}

func TestCompare(t *testing.T) {
	// SemVer 2.0 section 11 precedence chain
	order := []string{"1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-alpha.beta", "1.0.0-beta", "1.0.0-beta.2", "1.0.0-beta.11", "1.0.0-rc.1", "1.0.0", "1.0.1", "1.1.0", "2.0.0", "10.0.0"}
	for i := range order {
		for j := range order {
			a, _ := Parse(order[i])
			b, _ := Parse(order[j])
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if got := Compare(a, b); got != want {
				t.Errorf("Compare(%s, %s) = %d, want %d", order[i], order[j], got, want)
			}
		}
	}
	a, _ := Parse("1.0.0+a")
	b, _ := Parse("1.0.0+b")
	if Compare(a, b) != 0 {
		t.Error("build metadata must be ignored")
	}
}

func TestRanges(t *testing.T) {
	cases := []struct {
		rng, v string
		want   bool
	}{
		{"", "1.2.3", true}, {"*", "0.0.1", true}, {"latest", "3.0.0", true}, {"*", "1.0.0-rc.1", false},
		{"1.2.3", "1.2.3", true}, {"1.2.3", "1.2.4", false}, {"=1.2.3", "1.2.3", true},
		{"0.1", "0.1.0", true}, {"0.1", "0.1.9", true}, {"0.1", "0.2.0", false},
		{"1", "1.9.9", true}, {"1", "2.0.0", false}, {"1.x", "1.4.0", true}, {"1.x", "0.9.0", false},
		{"1.2.x", "1.2.7", true}, {"1.2.x", "1.3.0", false},
		{"^1.2.3", "1.2.3", true}, {"^1.2.3", "1.9.0", true}, {"^1.2.3", "2.0.0", false}, {"^1.2.3", "1.2.2", false},
		{"^0.2.3", "0.2.9", true}, {"^0.2.3", "0.3.0", false}, {"^0.0.3", "0.0.3", true}, {"^0.0.3", "0.0.4", false},
		{"^0.1", "0.1.5", true}, {"^0.1", "0.2.0", false},
		{"~1.2.3", "1.2.9", true}, {"~1.2.3", "1.3.0", false}, {"~1.2", "1.2.0", true}, {"~1.2", "1.3.0", false}, {"~1", "1.9.0", true},
		{">=1.0.0", "1.0.0", true}, {">=1.0.0", "0.9.9", false}, {">1.0.0", "1.0.0", false}, {">1.0.0", "1.0.1", true},
		{"<2.0.0", "1.99.0", true}, {"<2.0.0", "2.0.0", false}, {"<=2.0.0", "2.0.0", true},
		{">=1.2.0 <2.0.0", "1.5.0", true}, {">=1.2.0 <2.0.0", "2.0.0", false}, {">=1.2.0 <2.0.0", "1.1.0", false},
		{"^1.0.0 || ^2.0.0", "2.3.0", true}, {"^1.0.0 || ^2.0.0", "3.0.0", false}, {"1.x || >=3.0.0", "3.1.0", true},
		{"^1.0.0", "1.1.0-beta", false}, {">=1.1.0-alpha", "1.1.0-beta", true}, {">=1.1.0-alpha", "1.2.0-beta", false},
		{"^1.2.3-rc.1", "1.2.3-rc.2", true}, {"^1.2.3-rc.1", "1.2.3", true},
	}
	for _, c := range cases {
		got, err := Satisfies(c.v, c.rng)
		if err != nil {
			t.Errorf("Satisfies(%q, %q): %v", c.v, c.rng, err)
			continue
		}
		if got != c.want {
			t.Errorf("Satisfies(%q, %q) = %v, want %v", c.v, c.rng, got, c.want)
		}
	}
}

func TestRangeErrors(t *testing.T) {
	for _, s := range []string{"abc", ">=", "^", "1.2.3.4", "~x.y", "1.0.0 - ", "=>1.0.0"} {
		if _, err := ParseRange(s); err == nil {
			t.Errorf("ParseRange(%q) succeeded", s)
		}
	}
	if _, err := Satisfies("not-a-version", "*"); err == nil {
		t.Error("Satisfies with an invalid version must fail")
	}
	if _, err := Satisfies("1.0.0", "garbage!"); err == nil {
		t.Error("Satisfies with an invalid range must fail")
	}
	r, err := ParseRange("^1.2.3")
	if err != nil || r.String() == "" {
		t.Errorf("String: %q %v", r.String(), err)
	}
}

func TestMax(t *testing.T) {
	cands := []string{"0.1.0", "1.0.0", "1.2.0", "1.10.0", "2.0.0-rc.1", "junk", "1.9.9"}
	for rng, want := range map[string]string{
		"^1.0.0": "1.10.0", "": "1.10.0", "~1.2": "1.2.0", "0.1": "0.1.0", ">=2.0.0-rc.0": "2.0.0-rc.1", "<1.0.0": "0.1.0",
	} {
		got, ok := Max(cands, rng)
		if !ok || got != want {
			t.Errorf("Max(%q) = %q %v, want %q", rng, got, ok, want)
		}
	}
	if got, ok := Max(cands, "^3.0.0"); ok {
		t.Errorf("Max with no match = %q", got)
	}
	if _, ok := Max(cands, "garbage!"); ok {
		t.Error("Max with an invalid range must report no match")
	}
	if _, ok := Max(nil, "*"); ok {
		t.Error("Max of nothing")
	}
}
