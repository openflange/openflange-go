package safeyaml

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/openflange/openflange-go/errs"
)

func mustParse(t *testing.T, src string, o Options) *Doc {
	t.Helper()
	d, err := Parse([]byte(src), o)
	if err != nil {
		t.Fatalf("Parse(%q): %v", src, err)
	}
	return d
}

func wantCode(t *testing.T, src string, code errs.Code, contains string) *errs.Error {
	t.Helper()
	_, err := Parse([]byte(src), Options{File: "t.yaml"})
	if err == nil {
		t.Fatalf("Parse(%q) succeeded, want %s", src, code)
	}
	e := errs.As(err, "")
	if e.Code != code {
		t.Fatalf("Parse(%q): code %s, want %s (%v)", src, e.Code, code, err)
	}
	if contains != "" && !strings.Contains(e.Message, contains) {
		t.Fatalf("Parse(%q): message %q does not contain %q", src, e.Message, contains)
	}
	return e
}

func TestScalarsAndTypes(t *testing.T) {
	d := mustParse(t, `
s: hello
q: "42"
i: 42
neg: -7
f: 1.5
t: true
n: null
tilde: ~
l: [1, two, 3.0]
m: {a: 1}
ts: 2024-01-02
`, Options{})
	m := d.Value.(map[string]any)
	want := map[string]any{
		"s": "hello", "q": "42", "i": int64(42), "neg": int64(-7), "f": 1.5, "t": true, "n": nil, "tilde": nil,
		"l": []any{int64(1), "two", 3.0}, "m": map[string]any{"a": int64(1)}, "ts": "2024-01-02",
	}
	if !reflect.DeepEqual(m, want) {
		t.Fatalf("got %#v", m)
	}
}

func TestYAML11BooleansAreStrings(t *testing.T) {
	d := mustParse(t, "a: yes\nb: no\nc: on\nd: off\ne: Y\nf: true\ng: False\n", Options{})
	m := d.Value.(map[string]any)
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		if _, ok := m[k].(string); !ok {
			t.Errorf("%s: YAML 1.1 boolean word must stay a string, got %T %v", k, m[k], m[k])
		}
	}
	if m["f"] != true || m["g"] != false {
		t.Errorf("core booleans: %v %v", m["f"], m["g"])
	}
}

func TestBigIntegersAndNumbers(t *testing.T) {
	d := mustParse(t, "big: 18446744073709551616\nneg: -99999999999999999999999\nmax: 9223372036854775807\nf: 0.1\n", Options{})
	m := d.Value.(map[string]any)
	if m["big"] != json.Number("18446744073709551616") {
		t.Errorf("big: %T %v", m["big"], m["big"])
	}
	if m["neg"] != json.Number("-99999999999999999999999") {
		t.Errorf("neg: %T %v", m["neg"], m["neg"])
	}
	if m["max"] != int64(9223372036854775807) {
		t.Errorf("max: %T %v", m["max"], m["max"])
	}
	if m["f"] != 0.1 {
		t.Errorf("f: %T %v", m["f"], m["f"])
	}
	b, err := ToJSON(m["big"])
	if err != nil || string(b) != "18446744073709551616" {
		t.Errorf("ToJSON(big) = %s %v", b, err)
	}
	wantCode(t, "a: .inf\n", errs.Manifest, "non-finite")
	wantCode(t, "a: .nan\n", errs.Manifest, "non-finite")
}

func TestExactNumbers(t *testing.T) {
	d := mustParse(t, "a: 0.1000000000000000055511151231257827\nb: 1.0\nc: 1e1000\nd: 3\ne: 12345678901234567890123\n", Options{ExactNumbers: true})
	m := d.Value.(map[string]any)
	if m["a"] != json.Number("0.1000000000000000055511151231257827") {
		t.Errorf("a: %T %v", m["a"], m["a"])
	}
	if m["b"] != json.Number("1.0") {
		t.Errorf("b: %T %v", m["b"], m["b"])
	}
	if m["d"] != int64(3) {
		t.Errorf("d: %T %v", m["d"], m["d"])
	}
	if m["e"] != json.Number("12345678901234567890123") {
		t.Errorf("e: %T %v", m["e"], m["e"])
	}
	// without ExactNumbers the same literal is a float64
	d = mustParse(t, "a: 0.25\n", Options{})
	if d.Value.(map[string]any)["a"] != 0.25 {
		t.Errorf("float expected")
	}
}

func TestUnsafeConstructsRejected(t *testing.T) {
	for name, tc := range map[string]struct{ src, contains string }{
		"anchor":       {"a: &x 1\n", "anchor"},
		"alias":        {"a: &x 1\nb: *x\n", "a"},
		"merge key":    {"base: {a: 1}\nc:\n  <<: {a: 2}\n", "merge"},
		"custom tag":   {"a: !!python/object:os.system x\n", "tag"},
		"local tag":    {"a: !mine x\n", "tag"},
		"binary tag":   {"a: !!binary aGVsbG8=\n", "tag"},
		"set tag":      {"a: !!set {x: null}\n", "tag"},
		"multi doc":    {"a: 1\n---\nb: 2\n", "multiple"},
		"complex key":  {"? [a, b]\n: 1\n", "scalar"},
		"syntax error": {"a: [1, 2\n", "invalid YAML"},
		"tab indent":   {"a:\n\tb: 1\n", "invalid YAML"},
		"key anchor":   {"&k a: 1\n", "anchor"},
		"seq anchor":   {"a: &s [1]\n", "anchor"},
	} {
		t.Run(name, func(t *testing.T) { wantCode(t, tc.src, errs.Manifest, tc.contains) })
	}
}

func TestAliasBomb(t *testing.T) {
	src := "a: &a [x, x, x, x, x, x, x, x, x]\n"
	prev := "a"
	for _, n := range []string{"b", "c", "d", "e", "f", "g", "h", "i"} {
		src += n + ": &" + n + " [" + strings.TrimSuffix(strings.Repeat("*"+prev+", ", 9), ", ") + "]\n"
		prev = n
	}
	wantCode(t, src, errs.Manifest, "")
}

func TestDuplicateKeys(t *testing.T) {
	e := wantCode(t, "a: 1\nb: 2\na: 3\n", errs.Duplicate, `duplicate key "a"`)
	if e.Line != 3 || e.Column != 1 || e.Path != "a" || e.File != "t.yaml" {
		t.Errorf("location: %+v", e)
	}
	if !strings.Contains(e.Hint, "line 1") {
		t.Errorf("hint: %q", e.Hint)
	}
	e = wantCode(t, "outer:\n  x: 1\n  x: 2\n", errs.Duplicate, "")
	if e.Path != "outer.x" || e.Line != 3 {
		t.Errorf("nested: %+v", e)
	}
	wantCode(t, "{a: 1, a: 2}\n", errs.Duplicate, "")
	// 1 and "1" are the same key string
	wantCode(t, "1: a\n\"1\": b\n", errs.Duplicate, "")
}

func TestLimits(t *testing.T) {
	big := "a: \"" + strings.Repeat("x", MaxSize) + "\"\n"
	wantCode(t, big, errs.Manifest, "1 MiB")
	ok := "a: \"" + strings.Repeat("x", MaxSize-10) + "\"\n"
	if len(ok) > MaxSize {
		t.Fatal("test setup")
	}
	mustParse(t, ok, Options{})

	deep := strings.Repeat("[", MaxDepth+5) + strings.Repeat("]", MaxDepth+5)
	wantCode(t, "a: "+deep+"\n", errs.Manifest, "nesting")
	fine := strings.Repeat("[", MaxDepth-2) + strings.Repeat("]", MaxDepth-2)
	mustParse(t, "a: "+fine+"\n", Options{})

	wantCode(t, "\xEF\xBB\xBFa: 1\n", errs.Manifest, "byte order mark")
}

func TestEmptyDocument(t *testing.T) {
	for _, src := range []string{"", "\n", "# only a comment\n"} {
		d := mustParse(t, src, Options{})
		if d.Value != nil {
			t.Errorf("%q: value %v", src, d.Value)
		}
	}
}

func TestCustomCode(t *testing.T) {
	_, err := Parse([]byte("a: &x 1\n"), Options{Code: errs.Lock})
	if errs.CodeOf(err) != errs.Lock {
		t.Fatalf("got %v", err)
	}
	_, err = Parse([]byte("a: 1\na: 2\n"), Options{Code: errs.Lock})
	if errs.CodeOf(err) != errs.Duplicate {
		t.Fatalf("duplicates are always E_DUPLICATE, got %v", err)
	}
}

func TestPositionsKeysAndErrf(t *testing.T) {
	src := "spec: x\nnodes:\n  b:\n    pipe: p\n  a:\n    inputs:\n      in: [one, two]\n"
	d := mustParse(t, src, Options{File: "p.yaml", LineOffset: 10})
	if p := d.Pos("nodes.a.inputs.in"); p.Line != 17 || p.Column != 7 {
		t.Errorf("pos = %+v", p)
	}
	if p := d.Pos("nodes.a.inputs.in[1]"); p.Line != 17 || p.Column != 17 {
		t.Errorf("element pos = %+v", p)
	}
	if got := d.Keys("nodes"); !reflect.DeepEqual(got, []string{"b", "a"}) {
		t.Errorf("Keys preserve document order: %v", got)
	}
	if got := d.Keys(""); !reflect.DeepEqual(got, []string{"spec", "nodes"}) {
		t.Errorf("root keys: %v", got)
	}
	e := d.Errf(errs.Ref, "nodes.a.inputs.missing", "nope %d", 1)
	if e.File != "p.yaml" || e.Line != 16 || e.Path != "nodes.a.inputs.missing" || e.Message != "nope 1" || e.Code != errs.Ref {
		t.Errorf("Errf falls back to the nearest known ancestor: %+v", e)
	}
	e = d.Errf(errs.Ref, "nodes.b.pipe", "x")
	if e.Line != 14 || e.Column != 5 {
		t.Errorf("Errf exact: %+v", e)
	}
	// errors inside the document carry the offset too
	_, err := Parse([]byte("a: 1\nb: &x 2\n"), Options{File: "f", LineOffset: 3})
	if e := errs.As(err, ""); e.Line != 5 || e.Path != "b" {
		t.Errorf("offset in errors: %+v", e)
	}
}

func TestJoinIndexTypeName(t *testing.T) {
	if Join("", "a") != "a" || Join("a", "b") != "a.b" || Index("a.b", 2) != "a.b[2]" {
		t.Error("Join/Index")
	}
	for v, want := range map[any]string{
		"s": "string", true: "boolean", int64(1): "integer", json.Number("1"): "integer", 1.5: "number",
	} {
		if got := TypeName(v); got != want {
			t.Errorf("TypeName(%v) = %s", v, got)
		}
	}
	if TypeName(nil) != "null" || TypeName([]any{}) != "array" || TypeName(map[string]any{}) != "object" {
		t.Error("TypeName composite")
	}
}

func TestDecoder(t *testing.T) {
	doc := mustParse(t, "name: x\ncount: 3\nflag: true\ntags: [a, 1, b]\nnested: {k: v}\nx-ext: 1\nnmae: typo\n", Options{File: "d.yaml"})
	d := &Decoder{Doc: doc, Code: errs.Manifest}
	root := d.Map(doc.Value, "")
	if d.Str(root, "", "name") != "x" || d.Str(root, "", "absent") != "" {
		t.Error("Str")
	}
	if d.Str(root, "", "count") != "" {
		t.Error("Str on a non-string must return empty")
	}
	if !d.Bool(root, "", "flag", false) || !d.Bool(root, "", "absent", true) || d.Bool(root, "", "name", false) {
		t.Error("Bool")
	}
	if got := d.StrList(root, "", "tags"); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Errorf("StrList = %v", got)
	}
	if d.StrList(root, "", "absent") != nil || d.StrList(root, "", "name") != nil {
		t.Error("StrList absent / wrong type")
	}
	if d.ReqStr(root, "", "name") != "x" || d.ReqStr(root, "", "gone") != "" {
		t.Error("ReqStr")
	}
	if len(d.Map(root["name"], "name")) != 0 || len(d.Map(nil, "zzz")) != 0 {
		t.Error("Map of non-mapping must be empty")
	}
	d.Known(root, "", true, "name", "count", "flag", "tags", "nested")
	var msgs []string
	for _, e := range d.Errs {
		if e.Code != errs.Manifest || e.File != "d.yaml" {
			t.Errorf("unexpected error %+v", e)
		}
		msgs = append(msgs, e.Path+": "+e.Message)
	}
	joined := strings.Join(msgs, "\n")
	for _, want := range []string{
		`count: "count" must be a string, got integer`,
		`name: "name" must be a boolean, got string`,
		`tags[1]: expected a string, got integer`,
		`name: "name" must be a list of strings, got string`,
		`missing required key "gone"`,
		`name: expected a mapping, got string`,
		`nmae: unknown key "nmae"`,
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing error %q in:\n%s", want, joined)
		}
	}
	if strings.Contains(joined, "x-ext") {
		t.Error("x- keys must be allowed when allowX is set")
	}
	last := d.Errs[len(d.Errs)-1]
	if !strings.Contains(last.Hint, "`name`") || last.Line != 7 {
		t.Errorf("unknown key hint/position: %+v", last)
	}
	d2 := &Decoder{Doc: doc, Code: errs.Lock}
	d2.Known(root, "", false, "name", "count", "flag", "tags", "nested", "nmae")
	if len(d2.Errs) != 1 || d2.Errs[0].Code != errs.Lock || !strings.Contains(d2.Errs[0].Hint, "allowed keys") {
		t.Errorf("x- keys rejected without allowX: %v", d2.Errs)
	}
}
