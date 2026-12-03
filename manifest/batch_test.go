package manifest

import (
	"strings"
	"testing"

	"github.com/openflange/openflange-go/errs"
)

func batchDoc(batch, ports, impl string) string {
	if ports == "" {
		ports = "inputs: {in: {}}\noutputs: {out: {}}"
	}
	b := ""
	if batch != "" {
		b = "batch: " + batch + "\n"
	}
	return "---\nspec: openflange.org/pipe/v0.1\nid: p\nversion: 0.1.0\n" + b + ports + "\nimplementation: " + impl +
		"\n---\n# P\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n"
}

const (
	implStar = "{type: script, language: starlark, path: p.star}"
	implExec = "{type: executable, command: [prog]}"
)

func TestBatchDecode(t *testing.T) {
	m, err := Parse([]byte(batchDoc("{maxItems: 100, maxWaitMs: 250}", "", implStar)), ParseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if m.Batch == nil || *m.Batch != (Batch{MaxItems: 100, MaxWaitMs: 250}) || m.Batch.MaxWait().Milliseconds() != 250 {
		t.Fatalf("batch = %+v", m.Batch)
	}
	if m.Implementation.Entrypoint != DefaultBatchEntrypoint {
		t.Errorf("default entrypoint in batch mode = %q", m.Implementation.Entrypoint)
	}
	// maxWaitMs defaults to 0; an explicit entrypoint wins; delivery is kept
	m, err = Parse([]byte(batchDoc("{maxItems: 1}", "", "{type: script, language: starlark, path: p.star, entrypoint: run}")), ParseOptions{})
	if err != nil || m.Batch.MaxWaitMs != 0 || m.Implementation.Entrypoint != "run" {
		t.Fatalf("%+v %v", m, err)
	}
	m, err = Parse([]byte(batchDoc("{maxItems: 5, delivery: file}", "", implExec)), ParseOptions{})
	if err != nil || !m.Batch.File() {
		t.Fatalf("file delivery: %+v %v", m.Batch, err)
	}
	// without `batch` nothing changes
	m, err = Parse([]byte(batchDoc("", "", implStar)), ParseOptions{})
	if err != nil || m.Batch != nil || m.Implementation.Entrypoint != DefaultEntrypoint || m.Batch.File() {
		t.Fatalf("no batch: %+v %v", m, err)
	}
}

func TestBatchManifestErrors(t *testing.T) {
	one := "inputs: {in: {}}\noutputs: {out: {}}"
	cases := []struct{ name, batch, ports, impl, want string }{
		{"missing maxItems", "{maxWaitMs: 5}", one, implStar, "batch needs `maxItems`"},
		{"zero", "{maxItems: 0}", one, implStar, "maxItems must be between 1 and"},
		{"negative wait", "{maxItems: 1, maxWaitMs: -1}", one, implStar, "maxWaitMs must be between 0 and"},
		{"not integer", "{maxItems: 1.5}", one, implStar, "maxItems must be an integer"},
		{"string", "{maxItems: \"10\"}", one, implStar, "maxItems must be an integer"},
		{"unknown key", "{maxItems: 1, minItems: 1}", one, implStar, "minItems"},
		{"not a mapping", "100", one, implStar, "batch must be a mapping"},
		{"bad delivery", "{maxItems: 1, delivery: csv}", one, implExec, "batch.delivery must be `lines` or `file`"},
		{"two inputs", "{maxItems: 2}", "inputs: {a: {}, b: {}}\noutputs: {out: {}}", implStar, "exactly one input port"},
		{"source", "{maxItems: 2}", "outputs: {out: {}}", implStar, "exactly one input port"},
		{"variadic", "{maxItems: 2}", "inputs: {in: {variadic: true}}\noutputs: {out: {}}", implStar, "variadic"},
		{"text input", "{maxItems: 2}", "inputs: {in: {kind: text}}\noutputs: {out: {}}", implStar, "must be of kind records, values or windows"},
		{"expression", "{maxItems: 2}", one, "{type: expression, language: starlark, expression: in}", "expression implementation is evaluated per item"},
		{"builtin", "{maxItems: 2}", one, "{type: builtin, name: \"builtin:x/y\"}", "a builtin implementation cannot declare batch mode"},
		{"http", "{maxItems: 2}", one, "{type: http, url: \"https://pipes.example.com/v1\", pipe: p}", "an http implementation cannot declare batch mode"},
		{"pipeline", "{maxItems: 2}", one, "{type: pipeline, path: pipeline.yaml}", "composite pipe"},
		{"file delivery on starlark", "{maxItems: 2, delivery: file}", one, implStar, "batch.delivery `file` is for executable implementations"},
		{"placeholder typo", "{maxItems: 2, delivery: file}", one, "{type: executable, command: [prog, \"{batch.inptu}\"]}", "unknown placeholder {batch.inptu}"},
		{"placeholder without file delivery", "{maxItems: 2}", one, "{type: executable, command: [prog, \"{batch.input}\"]}", "does not declare file delivery"},
		{"placeholder without batch", "", one, "{type: executable, command: [prog, \"{batch.input}\"]}", "does not declare file delivery"},
		{"output without input", "{maxItems: 2, delivery: file}", one, "{type: executable, command: [prog, \"{batch.output}\"]}", "{batch.output} without {batch.input}"},
		{"placeholder in program name", "{maxItems: 2, delivery: file}", one, "{type: executable, command: [\"{batch.input}\"]}", "program name"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse([]byte(batchDoc(c.batch, c.ports, c.impl)), ParseOptions{})
			if err == nil {
				t.Fatal("accepted")
			}
			found := false
			for _, e := range errs.Flatten(err, errs.Manifest) {
				if e.Code != errs.Manifest {
					t.Errorf("code %s: %v", e.Code, e)
				}
				found = found || strings.Contains(e.Error(), c.want) || strings.Contains(e.Hint, c.want)
			}
			if !found {
				t.Errorf("want %q in %v", c.want, err)
			}
		})
	}
	// the typo gets a suggestion
	_, err := Parse([]byte(batchDoc("{maxItems: 2, delivery: file}", one, "{type: executable, command: [prog, \"{batch.inptu}\"]}")), ParseOptions{})
	if e := errs.Flatten(err, errs.Manifest)[0]; !strings.Contains(e.Hint, "did you mean {batch.input}?") {
		t.Errorf("hint: %q", e.Hint)
	}
}

func TestBatchPlaceholdersAndExpansion(t *testing.T) {
	in, out, unknown := BatchPlaceholders([]string{"duckdb", "-c", "copy (select * from read_json('{batch.input}')) to '{batch.output}'"})
	if !in || !out || unknown != "" {
		t.Fatalf("%v %v %q", in, out, unknown)
	}
	// `{{` hides a placeholder; other braces are left alone
	in, out, unknown = BatchPlaceholders([]string{"awk", "{{batch.input} {print $1}"})
	if in || out || unknown != "" {
		t.Fatalf("escaped: %v %v %q", in, out, unknown)
	}
	got := ExpandBatchCommand([]string{"x", "a={batch.input};b={batch.output};{{batch.input};{print};{{}"}, "/t/1.in", "/t/1.out")
	if got[1] != "a=/t/1.in;b=/t/1.out;{batch.input};{print};{}" {
		t.Fatalf("expanded: %s", got[1])
	}
}

func TestBatchTighten(t *testing.T) {
	decl := Batch{MaxItems: 100, MaxWaitMs: 1000, Delivery: DeliveryFile}
	p := func(i int) *int { return &i }
	eff, l := decl.Tighten(&BatchOverride{MaxItems: p(16)}, "mask-email")
	if len(l) != 0 || eff != (Batch{MaxItems: 16, MaxWaitMs: 1000, Delivery: DeliveryFile}) {
		t.Fatalf("%+v %v", eff, l)
	}
	eff, l = decl.Tighten(&BatchOverride{MaxItems: p(100), MaxWaitMs: p(0)}, "mask-email")
	if len(l) != 0 || eff.MaxItems != 100 || eff.MaxWaitMs != 0 {
		t.Fatalf("%+v %v", eff, l)
	}
	if eff, l = decl.Tighten(nil, "x"); len(l) != 0 || eff != decl {
		t.Fatal("nil override")
	}
	_, l = decl.Tighten(&BatchOverride{MaxItems: p(101), MaxWaitMs: p(1001)}, "mask-email")
	if len(l) != 2 || l[0].Code != errs.Param || l[1].Code != errs.Param {
		t.Fatalf("loosening: %v", l)
	}
	if l[0].Hint != "a node may only tighten batch settings: mask-email declares maxItems 100" {
		t.Errorf("hint: %q", l[0].Hint)
	}
	for _, v := range []any{map[string]any{}, map[string]any{"maxItems": 0}, map[string]any{"x": 1}, map[string]any{"delivery": "file"}, 5} {
		if _, err := BatchOverrideFromValue(v); errs.CodeOf(err) != errs.Manifest {
			t.Errorf("override %v: %v", v, err)
		}
	}
	if o, err := BatchOverrideFromValue(map[string]any{"maxItems": 3}); err != nil || *o.MaxItems != 3 || o.MaxWaitMs != nil {
		t.Errorf("override: %+v %v", o, err)
	}
}

func TestParseBatchFlag(t *testing.T) {
	ip := func(p *int) int {
		if p == nil {
			return -1
		}
		return *p
	}
	for in, want := range map[string][3]any{
		"100":            {".", 100, -1},
		"100,50":         {".", 100, 50},
		".=1":            {".", 1, -1},
		".=8,0":          {".", 8, 0},
		"tidy=1000":      {"tidy", 1000, -1},
		"outer/tidy=5,7": {"outer/tidy", 5, 7},
		",250":           {".", -1, 250},
		"tidy=,0":        {"tidy", -1, 0},
		" 16 , 2 ":       {".", 16, 2},
	} {
		node, o, err := ParseBatchFlag(in)
		if err != nil || node != want[0] || ip(o.MaxItems) != want[1] || ip(o.MaxWaitMs) != want[2] {
			t.Errorf("%q → %q %+v %v", in, node, o, err)
		}
	}
	for _, in := range []string{"", "abc", "0", "-1", "1,x", "=5", "tidy=", ",", "1000001", "5,3600001", "1.5"} {
		if _, _, err := ParseBatchFlag(in); err == nil || !strings.Contains(err.Error(), "--batch expects") {
			t.Errorf("%q: %v", in, err)
		}
	}
}
