package std_test

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/std"
)

func in(lines ...string) map[string]string { return map[string]string{"in": strings.Join(lines, "\n")} }

// A few literals no float64 round trip survives.
const (
	bigInt  = `12345678901234567890123`
	decimal = `0.10000000000000000000001`
	expo    = `1E3`
	padded  = `1.50`
)

func TestRename(t *testing.T) {
	r := run(t, tc{pipe: "rename", params: map[string]any{"mapping": map[string]any{"a": "x", "gone": "y"}},
		in: in(`{"a":` + bigInt + `,"b":` + padded + `,"c":{"a":1}}`)})
	wantLines(t, r, "out", `{"x":`+bigInt+`,"b":`+padded+`,"c":{"a":1}}`)

	// swapping two names is not a collision
	r = run(t, tc{pipe: "rename", params: map[string]any{"mapping": map[string]any{"a": "b", "b": "a"}}, in: in(`{"a":1,"b":2}`)})
	wantLines(t, r, "out", `{"b":1,"a":2}`)

	wantCode(t, run(t, tc{pipe: "rename", params: map[string]any{"mapping": map[string]any{"a": "b"}}, in: in(`{"a":1,"b":2}`)}), errs.Runtime)
	wantCode(t, run(t, tc{pipe: "rename", params: map[string]any{"mapping": map[string]any{"a": "b"}}, in: in(`[1]`)}), errs.Runtime)
	wantCode(t, run(t, tc{pipe: "rename", params: map[string]any{"mapping": map[string]any{"a": "x", "b": "x"}}, in: in(`{}`)}), errs.Param)
}

func TestCast(t *testing.T) {
	cast := func(to, value string) (string, bool) {
		t.Helper()
		r := run(t, tc{pipe: "cast", params: map[string]any{"fields": map[string]any{"v": to}, "onError": "reject"}, in: in(`{"v":` + value + `}`)})
		wantOK(t, r)
		if len(r.out["rejected"]) == 1 {
			if !strings.HasPrefix(r.out["rejected"][0], `{"item":{"v":`+value+`},"errors":[{"field":"v","message":`) {
				t.Fatalf("rejected wrapper = %s", r.out["rejected"][0])
			}
			return "", false
		}
		got := r.lines("out")
		return strings.TrimSuffix(strings.TrimPrefix(got, `{"v":`), "}"), true
	}
	cases := []struct{ to, in, want string }{
		{"integer", `"42"`, `42`},
		{"integer", `"+7"`, `7`},
		{"integer", `"-007"`, `-7`},
		{"integer", `"-0"`, `0`},
		{"integer", `"` + bigInt + `"`, bigInt},
		{"integer", bigInt, bigInt},
		{"integer", `3.0`, `3`},
		{"integer", `-3.000`, `-3`},
		{"integer", `2e3`, `2000`},
		{"integer", `1.5e1`, `15`},
		{"integer", `0.0`, `0`},
		{"integer", `120e-1`, `12`},
		{"integer", `null`, `null`},
		{"integer", `3.5`, ""},
		{"integer", `1e-1`, ""},
		{"integer", `"1.0"`, ""},
		{"integer", `"1e3"`, ""},
		{"integer", `" 42"`, ""},
		{"integer", `""`, ""},
		{"integer", `true`, ""},
		{"integer", `[1]`, ""},
		{"integer", `1e99999`, ""}, // would need an absurd literal; refused, not expanded
		{"number", `"` + decimal + `"`, decimal},
		{"number", `"-2.5e3"`, `-2.5e3`},
		{"number", padded, padded},
		{"number", `"+1.5"`, ""},
		{"number", `"0x10"`, ""},
		{"number", `"01"`, ""},
		{"number", `"1."`, ""},
		{"number", `"NaN"`, ""},
		{"number", `false`, ""},
		{"string", padded, `"1.50"`},
		{"string", expo, `"1E3"`},
		{"string", bigInt, `"` + bigInt + `"`},
		{"string", `true`, `"true"`},
		{"string", `"x"`, `"x"`},
		{"string", `{"a":1}`, ""},
		{"boolean", `"true"`, `true`},
		{"boolean", `"false"`, `false`},
		{"boolean", `false`, `false`},
		{"boolean", `"TRUE"`, ""},
		{"boolean", `"yes"`, ""},
		{"boolean", `1`, ""},
	}
	for _, c := range cases {
		got, ok := cast(c.to, c.in)
		if c.want == "" {
			if ok {
				t.Errorf("cast %s -> %s = %s, want un-castable", c.in, c.to, got)
			}
			continue
		}
		if !ok || got != c.want {
			t.Errorf("cast %s -> %s = %q (ok=%v), want %s", c.in, c.to, got, ok, c.want)
		}
	}

	// several un-castable members: all are reported, in member order
	r := run(t, tc{pipe: "cast", params: map[string]any{"fields": map[string]any{"a": "integer", "b": "boolean"}, "onError": "reject"},
		in: in(`{"b":"no","keep":1,"a":"x"}`)})
	wantOK(t, r)
	if got := r.lines("rejected"); !strings.Contains(got, `"field":"b"`) || !strings.Contains(got, `"field":"a"`) || strings.Index(got, `"field":"b"`) > strings.Index(got, `"field":"a"`) {
		t.Errorf("rejected = %s", got)
	}
	// untouched members keep their bytes
	r = run(t, tc{pipe: "cast", params: map[string]any{"fields": map[string]any{"n": "integer"}}, in: in(`{"n":"1","x":` + decimal + `,"y":` + expo + `}`), disabled: []string{"rejected"}})
	wantLines(t, r, "out", `{"n":1,"x":`+decimal+`,"y":`+expo+`}`)

	wantCode(t, run(t, tc{pipe: "cast", params: map[string]any{"fields": map[string]any{"n": "integer"}}, in: in(`{"n":"x"}`)}), errs.Runtime)
	wantCode(t, run(t, tc{pipe: "cast", params: map[string]any{"fields": map[string]any{"n": "integer"}, "onError": "reject"}, in: in(`{"n":"x"}`), disabled: []string{"rejected"}}), errs.Runtime)
	wantCode(t, run(t, tc{pipe: "cast", params: map[string]any{"fields": map[string]any{"n": "date"}}, in: in(`{}`)}), errs.Param)
	wantCode(t, run(t, tc{pipe: "cast", params: map[string]any{"fields": map[string]any{"n": "integer"}}, in: in(`7`)}), errs.Runtime)
}

func TestDistinct(t *testing.T) {
	r := run(t, tc{pipe: "distinct", in: in(`1`, `1.0`, `10e-1`, `"1"`, `{"a":1,"b":[1,2]}`, `{"b":[1,2.0],"a":1}`, `{"b":[2,1],"a":1}`, `"caf\u00e9"`, `"café"`, `"\u007f"`, "\"\x7f\"", `-0`, `0`)})
	wantLines(t, r, "out", "1\n\"1\"\n{\"a\":1,\"b\":[1,2]}\n{\"b\":[2,1],\"a\":1}\n\"caf\\u00e9\"\n\"\\u007f\"\n-0")

	r = run(t, tc{pipe: "distinct", params: map[string]any{"fields": []any{"k"}}, in: in(`{"k":null,"v":1}`, `{"v":2}`, `{"k":null,"v":3}`, `{"v":4}`, `{"k":"","v":5}`)})
	wantLines(t, r, "out", "{\"k\":null,\"v\":1}\n{\"v\":2}\n{\"k\":\"\",\"v\":5}")

	// bounded state: exactly maxKeys keys are fine, one more is E_RESOURCE
	wantLines(t, run(t, tc{pipe: "distinct", params: map[string]any{"maxKeys": 3}, in: in(`1`, `2`, `3`, `1`, `3`)}), "out", "1\n2\n3")
	wantCode(t, run(t, tc{pipe: "distinct", params: map[string]any{"maxKeys": 3}, in: in(`1`, `2`, `3`, `4`)}), errs.Resource)
	// long keys (stored as digests) still compare correctly
	long := strings.Repeat("x", 200)
	wantLines(t, run(t, tc{pipe: "distinct", in: in(`"`+long+`a"`, `"`+long+`b"`, `"`+long+`a"`)}), "out", `"`+long+`a"`+"\n"+`"`+long+`b"`)

	wantCode(t, run(t, tc{pipe: "distinct", params: map[string]any{"fields": []any{"k"}}, in: in(`1`)}), errs.Runtime)
	wantCode(t, run(t, tc{pipe: "distinct", params: map[string]any{"maxKeys": 0}, in: in(`1`)}), errs.Param)
}

func TestSplit(t *testing.T) {
	r := run(t, tc{pipe: "split", params: map[string]any{"expr": "item % 2 == 0"}, in: in(`1`, `2`, `3`, `4`, padded)})
	wantOK(t, r)
	if r.lines("matched") != "2\n4" || r.lines("unmatched") != "1\n3\n"+padded {
		t.Errorf("matched=%q unmatched=%q", r.lines("matched"), r.lines("unmatched"))
	}
	wantCode(t, run(t, tc{pipe: "split", params: map[string]any{"expr": "item +"}, in: in(`1`)}), errs.Param)
	wantCode(t, run(t, tc{pipe: "split", params: map[string]any{"expr": "item['x']"}, in: in(`{}`)}), errs.Runtime)
}

func partitionOff(from int) []string {
	var off []string
	for i := from; i < 8; i++ {
		off = append(off, fmt.Sprintf("p%d", i))
	}
	return off
}

func TestPartition(t *testing.T) {
	// non-negative integer keys: k mod n (normative), including huge and integral-decimal keys
	r := run(t, tc{pipe: "partition", params: map[string]any{"key": "item['k']", "partitions": 3}, disabled: partitionOff(3),
		in: in(`{"k":0}`, `{"k":1}`, `{"k":5}`, `{"k":4.0}`, `{"k":`+bigInt+`}`, `{"k":3}`)})
	wantOK(t, r)
	// 12345678901234567890123 mod 3 == 0 (digit sum 99)
	if r.lines("p0") != `{"k":0}`+"\n"+`{"k":`+bigInt+`}`+"\n"+`{"k":3}` || r.lines("p1") != `{"k":1}`+"\n"+`{"k":4.0}` || r.lines("p2") != `{"k":5}` {
		t.Errorf("p0=%q p1=%q p2=%q", r.lines("p0"), r.lines("p1"), r.lines("p2"))
	}

	// other keys: equal keys share an output, order is kept, nothing is lost
	var lines []string
	for i := 0; i < 400; i++ {
		lines = append(lines, fmt.Sprintf(`{"k":"user-%d","i":%d}`, i%37, i))
	}
	r = run(t, tc{pipe: "partition", params: map[string]any{"key": "item['k']", "partitions": 4}, disabled: partitionOff(4), in: in(lines...)})
	wantOK(t, r)
	home := map[string]string{}
	total := 0
	for port, items := range r.out {
		last := -1
		for _, it := range items {
			var k string
			var i int
			if _, err := fmt.Sscanf(it, `{"k":"user-%d","i":%d}`, new(int), &i); err != nil {
				t.Fatalf("unexpected item %s", it)
			}
			k = it[:strings.Index(it, `,"i"`)]
			if p, ok := home[k]; ok && p != port {
				t.Fatalf("key %s seen on %s and %s", k, p, port)
			}
			home[k] = port
			if i <= last {
				t.Fatalf("order not preserved on %s", port)
			}
			last = i
			total++
		}
	}
	if total != 400 || len(r.out) < 2 {
		t.Errorf("total=%d over %d outputs", total, len(r.out))
	}

	wantCode(t, run(t, tc{pipe: "partition", params: map[string]any{"key": "item", "partitions": 2}, disabled: partitionOff(1), in: in(`1`)}), errs.Unconnected)
	wantCode(t, run(t, tc{pipe: "partition", params: map[string]any{"key": "item", "partitions": 2}, disabled: partitionOff(3), in: in(`1`)}), errs.Param)
	wantCode(t, run(t, tc{pipe: "partition", params: map[string]any{"key": "item", "partitions": 9}, in: in(`1`)}), errs.Param)
}

func writeFile(t testing.TB, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func mergePipeline(t testing.TB, mode string) string {
	return writeFile(t, t.TempDir(), "pipeline.yaml", `spec: openflange.org/pipeline/v0.1
nodes:
  both:
    pipe: std:merge
    inputs:
      in: {from: [inputs.a, inputs.b]}
    parameters: {mode: `+mode+`}
outputs:
  out: {from: both.outputs.out}
`)
}

func TestMergeOrdering(t *testing.T) {
	const n = 5000
	var a, b []string
	for i := 0; i < n; i++ {
		a = append(a, fmt.Sprintf(`{"src":"a","i":%d,"x":%s}`, i, decimal))
		b = append(b, fmt.Sprintf(`{"src":"b","i":%d,"x":%s}`, i, bigInt))
	}
	inputs := map[string]string{"a": strings.Join(a, "\n"), "b": strings.Join(b, "\n")}

	t.Run("concat is exactly a then b", func(t *testing.T) {
		r := run(t, tc{file: mergePipeline(t, "concat"), in: inputs})
		wantLines(t, r, "out", inputs["a"]+"\n"+inputs["b"])
	})
	t.Run("interleave keeps each input's order and loses nothing", func(t *testing.T) {
		r := run(t, tc{file: mergePipeline(t, "interleave"), in: inputs})
		wantOK(t, r)
		var gotA, gotB []string
		for _, it := range r.out["out"] {
			if strings.HasPrefix(it, `{"src":"a"`) {
				gotA = append(gotA, it)
			} else {
				gotB = append(gotB, it)
			}
		}
		if strings.Join(gotA, "\n") != inputs["a"] || strings.Join(gotB, "\n") != inputs["b"] {
			t.Errorf("per-input order or bytes not preserved (a: %d items, b: %d items)", len(gotA), len(gotB))
		}
	})
	t.Run("empty inputs", func(t *testing.T) {
		r := run(t, tc{file: mergePipeline(t, "interleave"), in: map[string]string{"a": "", "b": "1"}})
		wantLines(t, r, "out", "1")
		r = run(t, tc{file: mergePipeline(t, "concat"), in: map[string]string{"a": "", "b": ""}})
		wantLines(t, r, "out", "")
	})
	wantCode(t, run(t, tc{pipe: "merge", params: map[string]any{"mode": "zip"}, in: in(`1`)}), errs.Param)
}

func TestBatchUnbatch(t *testing.T) {
	wantLines(t, run(t, tc{pipe: "batch", params: map[string]any{"size": 2}, in: in(`1`, padded, `{"a":`+bigInt+`}`)}), "out", `[1,`+padded+`]`+"\n"+`[{"a":`+bigInt+`}]`)
	wantLines(t, run(t, tc{pipe: "batch", params: map[string]any{"size": 3}, in: in(`1`, `2`, `3`)}), "out", `[1,2,3]`)
	wantLines(t, run(t, tc{pipe: "batch", params: map[string]any{"size": 3}, in: in()}), "out", "")
	wantCode(t, run(t, tc{pipe: "batch", params: map[string]any{"size": 0}, in: in(`1`)}), errs.Param)
	wantCode(t, run(t, tc{pipe: "batch", params: map[string]any{"size": 1000001}, in: in(`1`)}), errs.Param)

	wantLines(t, run(t, tc{pipe: "unbatch", in: in(`[1,[2],`+expo+`]`, `[]`, `[ {"a": `+decimal+`} ]`)}), "out", "1\n[2]\n"+expo+"\n"+`{"a": `+decimal+`}`)
	wantCode(t, run(t, tc{pipe: "unbatch", in: in(`[1]`, `{"a":1}`)}), errs.Runtime)
}

// Numbers that no float64 can hold survive every passthrough pipe byte for byte.
func TestLosslessNumbers(t *testing.T) {
	rec := `{"id":` + bigInt + `,"amount":` + decimal + `,"e":` + expo + `,"p":` + padded + `,"neg":-0.0,"nested":{"n":[` + bigInt + `,1e400]}}`
	t.Run("select", func(t *testing.T) {
		r := run(t, tc{pipe: "select", params: map[string]any{"fields": []any{"nested", "amount", "id", "e", "p", "neg"}}, in: in(rec)})
		wantLines(t, r, "out", `{"nested":{"n":[`+bigInt+`,1e400]},"amount":`+decimal+`,"id":`+bigInt+`,"e":`+expo+`,"p":`+padded+`,"neg":-0.0}`)
	})
	t.Run("rename", func(t *testing.T) {
		r := run(t, tc{pipe: "rename", params: map[string]any{"mapping": map[string]any{"id": "key"}}, in: in(rec)})
		wantLines(t, r, "out", strings.Replace(rec, `"id"`, `"key"`, 1))
	})
	t.Run("filter", func(t *testing.T) {
		r := run(t, tc{pipe: "filter", params: map[string]any{"expr": "item['p'] > 1"}, in: in(rec), disabled: []string{"rejected"}})
		wantLines(t, r, "out", rec)
	})
	t.Run("merge", func(t *testing.T) {
		r := run(t, tc{file: mergePipeline(t, "concat"), in: map[string]string{"a": rec, "b": bigInt}})
		wantLines(t, r, "out", rec+"\n"+bigInt)
	})
	t.Run("batch then unbatch", func(t *testing.T) {
		r := run(t, tc{pipe: "batch", params: map[string]any{"size": 2}, in: in(rec, decimal, bigInt)})
		wantLines(t, r, "out", "["+rec+","+decimal+"]\n["+bigInt+"]")
		r = run(t, tc{pipe: "unbatch", in: in(r.out["out"]...)})
		wantLines(t, r, "out", rec+"\n"+decimal+"\n"+bigInt)
	})
	t.Run("split, distinct, limit, skip, window", func(t *testing.T) {
		wantLines(t, run(t, tc{pipe: "split", params: map[string]any{"expr": "True"}, in: in(rec)}), "matched", rec)
		wantLines(t, run(t, tc{pipe: "distinct", in: in(rec, rec)}), "out", rec)
		wantLines(t, run(t, tc{pipe: "limit", params: map[string]any{"count": 1}, in: in(rec, rec)}), "out", rec)
		wantLines(t, run(t, tc{pipe: "skip", params: map[string]any{"count": 1}, in: in(`0`, rec)}), "out", rec)
		wantLines(t, run(t, tc{pipe: "window", params: map[string]any{"size": 1}, in: in(rec)}), "out",
			`{"window":{"index":0,"partition":null,"start":0,"end":0,"final":false,"partial":false},"items":[`+rec+`]}`)
	})
	t.Run("validate-schema", func(t *testing.T) {
		r := run(t, tc{pipe: "validate-schema", params: map[string]any{"schema": map[string]any{"type": "object", "properties": map[string]any{"id": map[string]any{"type": "integer"}}}}, in: in(rec)})
		wantLines(t, r, "valid", rec)
	})
}

func frame(index int, partition string, start, end int, final bool, items string) string {
	return fmt.Sprintf(`{"window":{"index":%d,"partition":%s,"start":%d,"end":%d,"final":%v,"partial":%v},"items":[%s]}`, index, partition, start, end, final, final, items)
}

func TestWindow(t *testing.T) {
	t.Run("tumbling", func(t *testing.T) {
		r := run(t, tc{pipe: "window", params: map[string]any{"size": 2}, in: in(`1`, `2`, `3`, `4`, `5`)})
		wantLines(t, r, "out", strings.Join([]string{frame(0, "null", 0, 1, false, "1,2"), frame(1, "null", 2, 3, false, "3,4"), frame(2, "null", 4, 4, true, "5")}, "\n"))
		r = run(t, tc{pipe: "window", params: map[string]any{"size": 2}, in: in(`1`, `2`)})
		wantLines(t, r, "out", frame(0, "null", 0, 1, false, "1,2")) // an exactly filled stream has no final frame
		wantLines(t, run(t, tc{pipe: "window", params: map[string]any{"size": 2}, in: in()}), "out", "")
	})
	t.Run("sliding overlap and end-of-stream policy", func(t *testing.T) {
		r := run(t, tc{pipe: "window", params: map[string]any{"size": 3, "step": 1}, in: in(`"a"`, `"b"`, `"c"`, `"d"`)})
		wantLines(t, r, "out", strings.Join([]string{
			frame(0, "null", 0, 2, false, `"a","b","c"`), frame(1, "null", 1, 3, false, `"b","c","d"`),
			frame(2, "null", 2, 3, true, `"c","d"`), frame(3, "null", 3, 3, true, `"d"`)}, "\n"))
		r = run(t, tc{pipe: "window", params: map[string]any{"size": 3, "step": 1, "emitPartial": false}, in: in(`"a"`, `"b"`, `"c"`, `"d"`)})
		wantLines(t, r, "out", strings.Join([]string{frame(0, "null", 0, 2, false, `"a","b","c"`), frame(1, "null", 1, 3, false, `"b","c","d"`)}, "\n"))
		// size 4, step 2 over 7 items: windows [0..3] [2..5], then started [4..6] and [6..6]
		r = run(t, tc{pipe: "window", params: map[string]any{"size": 4, "step": 2}, in: in(`0`, `1`, `2`, `3`, `4`, `5`, `6`)})
		wantLines(t, r, "out", strings.Join([]string{
			frame(0, "null", 0, 3, false, `0,1,2,3`), frame(1, "null", 2, 5, false, `2,3,4,5`),
			frame(2, "null", 4, 6, true, `4,5,6`), frame(3, "null", 6, 6, true, `6`)}, "\n"))
		// fewer items than one window
		r = run(t, tc{pipe: "window", params: map[string]any{"size": 5, "step": 2}, in: in(`0`, `1`, `2`)})
		wantLines(t, r, "out", strings.Join([]string{frame(0, "null", 0, 2, true, `0,1,2`), frame(1, "null", 2, 2, true, `2`)}, "\n"))
	})
	t.Run("sliding with partitionBy: isolation, per-partition ordinals, flush order", func(t *testing.T) {
		r := run(t, tc{pipe: "window", params: map[string]any{"size": 2, "step": 1, "partitionBy": "item['k']"},
			in: in(`{"k":"x","v":1}`, `{"k":"y","v":2}`, `{"k":"x","v":3}`, `{"k":"y","v":4}`, `{"k":"x","v":5}`, `{"k":"z","v":6}`)})
		wantLines(t, r, "out", strings.Join([]string{
			frame(0, `"x"`, 0, 1, false, `{"k":"x","v":1},{"k":"x","v":3}`),
			frame(0, `"y"`, 0, 1, false, `{"k":"y","v":2},{"k":"y","v":4}`),
			frame(1, `"x"`, 1, 2, false, `{"k":"x","v":3},{"k":"x","v":5}`),
			frame(2, `"x"`, 2, 2, true, `{"k":"x","v":5}`),
			frame(1, `"y"`, 1, 1, true, `{"k":"y","v":4}`),
			frame(0, `"z"`, 0, 0, true, `{"k":"z","v":6}`)}, "\n"))
		// partition values are compared as JSON values: 1 and 1.0 are one partition
		r = run(t, tc{pipe: "window", params: map[string]any{"size": 2, "partitionBy": "item['k']"}, in: in(`{"k":1}`, `{"k":1.0}`)})
		wantLines(t, r, "out", frame(0, `1`, 0, 1, false, `{"k":1},{"k":1.0}`))
	})
	t.Run("bounded partitions", func(t *testing.T) {
		p := map[string]any{"size": 2, "partitionBy": "item", "maxPartitions": 2}
		wantOK(t, run(t, tc{pipe: "window", params: p, in: in(`1`, `2`, `1`, `2`, `2`)}))
		wantCode(t, run(t, tc{pipe: "window", params: p, in: in(`1`, `2`, `3`)}), errs.Resource)
	})
	t.Run("parameters", func(t *testing.T) {
		wantCode(t, run(t, tc{pipe: "window", params: map[string]any{"size": 2, "step": 3}, in: in(`1`)}), errs.Param)
		wantCode(t, run(t, tc{pipe: "window", params: map[string]any{"size": 0}, in: in(`1`)}), errs.Param)
		wantCode(t, run(t, tc{pipe: "window", params: map[string]any{"size": 2, "partitionBy": "item["}, in: in(`1`)}), errs.Param)
	})
	t.Run("large sliding stream stays consistent", func(t *testing.T) {
		var lines []string
		for i := 0; i < 3000; i++ {
			lines = append(lines, fmt.Sprint(i))
		}
		r := run(t, tc{pipe: "window", params: map[string]any{"size": 7, "step": 3, "emitPartial": false}, in: in(lines...)})
		wantOK(t, r)
		if len(r.out["out"]) != (3000-7)/3+1 {
			t.Fatalf("%d frames", len(r.out["out"]))
		}
		for k, f := range r.out["out"] {
			var items []string
			for i := k * 3; i < k*3+7; i++ {
				items = append(items, fmt.Sprint(i))
			}
			if f != frame(k, "null", k*3, k*3+6, false, strings.Join(items, ",")) {
				t.Fatalf("frame %d = %s", k, f)
			}
		}
	})
}

func TestWindowProcessingTime(t *testing.T) {
	r := run(t, tc{pipe: "window-processing-time", params: map[string]any{"durationMs": 60000}, in: in(`1`, `2`, `3`)})
	wantLines(t, r, "out", frame(0, "null", 0, 2, true, "1,2,3"))
	// maxItems closes windows early (not partial); the rest is flushed at EOF
	r = run(t, tc{pipe: "window-processing-time", params: map[string]any{"durationMs": 60000, "maxItems": 2}, in: in(`1`, `2`, `3`, `4`, `5`)})
	wantLines(t, r, "out", strings.Join([]string{frame(0, "null", 0, 1, false, "1,2"), frame(1, "null", 2, 3, false, "3,4"), frame(2, "null", 4, 4, true, "5")}, "\n"))
	wantLines(t, run(t, tc{pipe: "window-processing-time", params: map[string]any{"durationMs": 5}, in: in()}), "out", "")
	wantCode(t, run(t, tc{pipe: "window-processing-time", params: map[string]any{"durationMs": 0}, in: in(`1`)}), errs.Param)
}

func TestJSONParseFormat(t *testing.T) {
	text := func(s string) map[string]string { return map[string]string{"in": s} }
	wantLines(t, run(t, tc{pipe: "json-parse", in: text("{\"n\":" + padded + "}\n" + bigInt + "\n\"x\"")}), "out", `{"n":`+padded+`}`+"\n"+bigInt+"\n"+`"x"`)
	wantLines(t, run(t, tc{pipe: "json-parse", in: text("")}), "out", "")
	for name, bad := range map[string]string{"blank line": "1\n\n2\n", "invalid JSON": "{nope}\n", "byte order mark": "\xef\xbb\xbf1\n", "two values": "1 2\n", "invalid UTF-8": "\"\xff\"\n"} {
		if r := run(t, tc{pipe: "json-parse", in: text(bad)}); r.code != errs.Format {
			t.Errorf("%s: code = %q (%v), want E_FORMAT", name, r.code, r.err)
		}
	}
	r := run(t, tc{pipe: "json-format", in: in(`{"a": `+padded+`, "s": "a b"}`, `[ 1 , `+bigInt+` ]`, `"x"`)})
	wantOK(t, r)
	if got := strings.Join(r.out["out"], ""); got != `{"a":`+padded+`,"s":"a b"}`+"\n"+`[1,`+bigInt+`]`+"\n"+`"x"`+"\n" {
		t.Errorf("json-format text = %q", got)
	}
	if r := run(t, tc{pipe: "json-format", in: in()}); r.err != nil || strings.Join(r.out["out"], "") != "" {
		t.Errorf("empty json-format = %v %q", r.err, r.out["out"])
	}
}

func TestCSV(t *testing.T) {
	text := func(s string) map[string]string { return map[string]string{"in": s} }
	dec := func(params map[string]any, s string) result {
		return run(t, tc{pipe: "csv-decode", params: params, in: text(s)})
	}
	wantLines(t, dec(nil, "\xef\xbb\xbfid,name\r\n007,\"Bond, \"\"James\"\"\nJr\"\r\n,x"), "out", `{"id":"007","name":"Bond, \"James\"\nJr"}`+"\n"+`{"id":"","name":"x"}`)
	wantLines(t, dec(map[string]any{"header": false, "delimiter": "\t"}, "a\tb\n1\t 2 \n"), "out", `["a","b"]`+"\n"+`["1"," 2 "]`)
	wantLines(t, dec(map[string]any{"header": false, "fields": []any{"x", "y"}}, "1,2\n"), "out", `{"x":"1","y":"2"}`)
	wantLines(t, dec(nil, "a,b\n"), "out", "")
	wantLines(t, dec(nil, ""), "out", "")
	for name, bad := range map[string]string{"too few": "a,b\n1\n", "too many": "a,b\n1,2,3\n", "duplicate header": "a,a\n1,2\n", "empty header": "a,\n1,2\n", "bare quote": "a\nx\"y\n"} {
		if r := dec(nil, bad); r.code != errs.Format {
			t.Errorf("%s: code = %q (%v), want E_FORMAT", name, r.code, r.err)
		}
	}
	wantCode(t, dec(map[string]any{"header": false, "fields": []any{"x", "y"}}, "1\n"), errs.Format)
	wantCode(t, dec(map[string]any{"delimiter": ",,"}, "a\n"), errs.Param)
	// a large input is decoded in a streaming fashion and completely
	var big strings.Builder
	big.WriteString("i,v\n")
	for i := 0; i < 20000; i++ {
		fmt.Fprintf(&big, "%d,value-%d\n", i, i)
	}
	if r := dec(nil, big.String()); r.err != nil || len(r.out["out"]) != 20000 || r.out["out"][19999] != `{"i":"19999","v":"value-19999"}` {
		t.Errorf("large decode: err=%v n=%d", r.err, len(r.out["out"]))
	}

	enc := func(params map[string]any, lines ...string) (string, result) {
		r := run(t, tc{pipe: "csv-encode", params: params, in: in(lines...)})
		return strings.Join(r.out["out"], ""), r
	}
	got, r := enc(nil, `{"id":`+bigInt+`,"n":`+padded+`,"s":"a,b","q":"say \"hi\"","nl":"x\ny","t":true,"z":null}`, `{"n":`+expo+`,"id":2}`)
	wantOK(t, r)
	if want := "id,n,s,q,nl,t,z\n" + bigInt + "," + padded + `,"a,b","say ""hi""",` + "\"x\ny\",true,\n2," + expo + ",,,,,\n"; got != want {
		t.Errorf("csv-encode =\n%q\nwant\n%q", got, want)
	}
	if got, r := enc(map[string]any{"fields": []any{"b", "a"}, "delimiter": ";"}, `{"a":"1;2","b":"=1+1","zz":[1]}`); r.err != nil || got != "b;a\n=1+1;\"1;2\"\n" {
		t.Errorf("fields/delimiter: %q %v", got, r.err)
	}
	if got, r := enc(map[string]any{"fields": []any{"a", "b"}}); r.err != nil || got != "a,b\n" {
		t.Errorf("empty input with fields: %q %v", got, r.err)
	}
	if got, r := enc(nil); r.err != nil || got != "" {
		t.Errorf("empty input: %q %v", got, r.err)
	}
	if got, r := enc(map[string]any{"fields": []any{"a"}, "header": false}); r.err != nil || got != "" {
		t.Errorf("empty input without header: %q %v", got, r.err)
	}
	for name, bad := range map[string][]string{"array value": {`{"a":[1]}`}, "object value": {`{"a":{}}`}, "unknown member": {`{"a":1}`, `{"b":2}`}, "non-object": {`[1,2]`}} {
		if _, r := enc(nil, bad...); r.code != errs.Runtime {
			t.Errorf("%s: code = %q (%v), want E_RUNTIME", name, r.code, r.err)
		}
	}
}

func TestValidateSchema(t *testing.T) {
	schema := map[string]any{"type": "object", "required": []any{"age"}, "properties": map[string]any{
		"age": map[string]any{"type": "integer", "minimum": 0}, "email": map[string]any{"type": "string", "format": "email"}}}
	r := run(t, tc{pipe: "validate-schema", params: map[string]any{"schema": schema},
		in: in(`{"age":3}`, `{"age":-1}`, `{"name":"x"}`, `{"age":`+bigInt+`,"email":"not an email"}`, `{"age":1.5}`, `7`)})
	wantOK(t, r)
	if got := r.lines("valid"); got != `{"age":3}`+"\n"+`{"age":`+bigInt+`,"email":"not an email"}` {
		t.Errorf("valid = %s", got) // format is an annotation; the big integer is an integer
	}
	rej := r.out["rejected"]
	if len(rej) != 4 {
		t.Fatalf("rejected = %v", rej)
	}
	for i, prefix := range []string{`{"item":{"age":-1},"errors":[{"path":"/age","message":"`, `{"item":{"name":"x"},"errors":[{"path":"","message":"`, `{"item":{"age":1.5},"errors":[{"path":"/age","message":"`, `{"item":7,"errors":[{"path":"","message":"`} {
		if !strings.HasPrefix(rej[i], prefix) {
			t.Errorf("rejected[%d] = %s, want prefix %s", i, rej[i], prefix)
		}
	}
	// rejected not connected: the first invalid item fails the run, valid ones before it were emitted
	r = run(t, tc{pipe: "validate-schema", params: map[string]any{"schema": schema}, in: in(`{"age":3}`, `{"age":-1}`), disabled: []string{"rejected"}})
	wantCode(t, r, errs.Runtime)
	// JSON Pointer escaping
	r = run(t, tc{pipe: "validate-schema", params: map[string]any{"schema": map[string]any{"properties": map[string]any{"a/b": map[string]any{"type": "string"}}}}, in: in(`{"a/b":1}`)})
	wantOK(t, r)
	if !strings.Contains(r.lines("rejected"), `"path":"/a~1b"`) {
		t.Errorf("rejected = %s", r.lines("rejected"))
	}
	wantCode(t, run(t, tc{pipe: "validate-schema", params: map[string]any{"schema": map[string]any{"type": 12}}, in: in(`1`)}), errs.Param)
	// external references are never loaded
	for _, ref := range []string{"file:///etc/passwd", "https://example.org/schema.json"} {
		wantCode(t, run(t, tc{pipe: "validate-schema", params: map[string]any{"schema": map[string]any{"$ref": ref}}, in: in(`1`)}), errs.Param)
	}
}

func TestStdinStdoutDiscard(t *testing.T) {
	oldIn, oldOut := std.Stdin, std.Stdout
	defer func() { std.Stdin, std.Stdout = oldIn, oldOut }()

	std.Stdin = strings.NewReader("{\"a\":" + padded + "}\n" + bigInt + "\n")
	wantLines(t, run(t, tc{pipe: "stdin"}), "out", `{"a":`+padded+`}`+"\n"+bigInt)
	std.Stdin = strings.NewReader("1\nnope\n")
	wantCode(t, run(t, tc{pipe: "stdin"}), errs.Format)

	var buf bytes.Buffer
	std.Stdout = &buf
	wantOK(t, run(t, tc{pipe: "stdout", in: in(`{"a":`+padded+`}`, bigInt)}))
	if buf.String() != `{"a":`+padded+`}`+"\n"+bigInt+"\n" {
		t.Errorf("stdout = %q", buf.String())
	}
	wantOK(t, run(t, tc{pipe: "discard", in: in(`1`, `2`)}))
}

func fsGrant(read, write string) manifest.Permissions {
	var p manifest.Permissions
	if read != "" {
		p.Filesystem.Read = []string{read}
	}
	if write != "" {
		p.Filesystem.Write = []string{write}
	}
	return p
}

func TestFileSourceSink(t *testing.T) {
	dir := t.TempDir()
	granted := filepath.Join(dir, "granted")
	secret := filepath.Join(dir, "secret")
	for _, d := range []string{granted, secret} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	data := `{"a":` + padded + `}` + "\n" + bigInt
	src := writeFile(t, granted, "in.ndjson", data) // no final newline: tolerated
	hidden := writeFile(t, secret, "in.ndjson", "1\n")

	wantLines(t, run(t, tc{pipe: "file-source", params: map[string]any{"path": src}, grants: fsGrant(granted, "")}), "out", data)
	wantLines(t, run(t, tc{pipe: "file-source", params: map[string]any{"path": src}, grants: fsGrant(src, "")}), "out", data)
	// refusals: no grant, a grant for another directory, a write-only grant, path traversal, symlink escape
	wantCode(t, run(t, tc{pipe: "file-source", params: map[string]any{"path": src}}), errs.Permission)
	wantCode(t, run(t, tc{pipe: "file-source", params: map[string]any{"path": hidden}, grants: fsGrant(granted, "")}), errs.Permission)
	wantCode(t, run(t, tc{pipe: "file-source", params: map[string]any{"path": src}, grants: fsGrant("", granted)}), errs.Permission)
	wantCode(t, run(t, tc{pipe: "file-source", params: map[string]any{"path": filepath.Join(granted, "..", "secret", "in.ndjson")}, grants: fsGrant(granted, "")}), errs.Permission)
	link := filepath.Join(granted, "link.ndjson")
	if err := os.Symlink(hidden, link); err == nil {
		wantCode(t, run(t, tc{pipe: "file-source", params: map[string]any{"path": link}, grants: fsGrant(granted, "")}), errs.Permission)
	}
	if r := run(t, tc{pipe: "file-source", params: map[string]any{"path": filepath.Join(granted, "missing.ndjson")}, grants: fsGrant(granted, "")}); r.err == nil || r.code == errs.Permission {
		t.Errorf("missing file: %v", r.err)
	}
	writeFile(t, granted, "bad.ndjson", "1\n{nope\n")
	wantCode(t, run(t, tc{pipe: "file-source", params: map[string]any{"path": filepath.Join(granted, "bad.ndjson")}, grants: fsGrant(granted, "")}), errs.Format)

	dst := filepath.Join(granted, "out.ndjson")
	sink := func(params map[string]any, g manifest.Permissions, lines ...string) result {
		return run(t, tc{pipe: "file-sink", params: params, grants: g, in: in(lines...)})
	}
	read := func(p string) string {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	wantOK(t, sink(map[string]any{"path": dst}, fsGrant("", granted), `{"a":`+padded+`}`, bigInt))
	if read(dst) != data+"\n" {
		t.Errorf("sink wrote %q", read(dst))
	}
	wantOK(t, sink(map[string]any{"path": dst}, fsGrant("", granted), `1`)) // replaces
	wantOK(t, sink(map[string]any{"path": dst, "append": true}, fsGrant("", granted), `2`))
	if read(dst) != "1\n2\n" {
		t.Errorf("after replace+append: %q", read(dst))
	}
	wantCode(t, sink(map[string]any{"path": dst}, manifest.Permissions{}, `1`), errs.Permission)
	wantCode(t, sink(map[string]any{"path": dst}, fsGrant(granted, ""), `1`), errs.Permission) // read grant is not a write grant
	wantCode(t, sink(map[string]any{"path": filepath.Join(secret, "out.ndjson")}, fsGrant("", granted), `1`), errs.Permission)
	if _, err := os.Stat(filepath.Join(secret, "out.ndjson")); err == nil {
		t.Error("a refused sink created its file")
	}
	if read(dst) != "1\n2\n" {
		t.Errorf("a refused sink touched the file: %q", read(dst))
	}
	// parent directories are not created
	if r := sink(map[string]any{"path": filepath.Join(granted, "no", "such", "out.ndjson")}, fsGrant("", granted), `1`); r.err == nil {
		t.Error("sink created parent directories")
	}
}

func netGrant(hosts ...string) manifest.Permissions { return manifest.Permissions{Network: hosts} }

func TestHTTPSource(t *testing.T) {
	release := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/data", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("http-source sent credentials")
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		fmt.Fprintf(w, "{\"a\":%s}\n%s\n", padded, bigInt)
	})
	mux.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "1\n")
		w.(http.Flusher).Flush()
		select { // the rest only after the first item was observed downstream
		case <-release:
		case <-r.Context().Done():
			return
		}
		fmt.Fprint(w, "2\n")
	})
	mux.HandleFunc("/missing", func(w http.ResponseWriter, r *http.Request) { http.Error(w, "no", http.StatusNotFound) })
	mux.HandleFunc("/created", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusCreated); fmt.Fprint(w, "1\n") })
	mux.HandleFunc("/bad", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "1\n{nope\n") })
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "1\n")
		w.(http.Flusher).Flush()
		select {
		case <-time.After(10 * time.Second):
		case <-r.Context().Done():
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "\"other\"\n") }))
	defer other.Close()
	mux.HandleFunc("/redirect-other", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, other.URL+"/x", http.StatusFound) })
	mux.HandleFunc("/redirect-same", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/data", http.StatusFound) })
	host := strings.TrimPrefix(srv.URL, "http://")
	otherHost := strings.TrimPrefix(other.URL, "http://")
	get := func(path string, g manifest.Permissions, extra ...any) result {
		p := map[string]any{"url": srv.URL + path}
		for i := 0; i+1 < len(extra); i += 2 {
			p[extra[i].(string)] = extra[i+1]
		}
		return run(t, tc{pipe: "http-source", params: p, grants: g})
	}

	wantLines(t, get("/data", netGrant(host)), "out", `{"a":`+padded+`}`+"\n"+bigInt)
	wantLines(t, get("/redirect-same", netGrant(host)), "out", `{"a":`+padded+`}`+"\n"+bigInt)

	// permission: no grant, a grant for another host:port
	wantCode(t, get("/data", manifest.Permissions{}), errs.Permission)
	wantCode(t, get("/data", netGrant(otherHost)), errs.Permission)
	// a redirect to a host that is not granted is refused; granted, it is followed
	wantCode(t, get("/redirect-other", netGrant(host)), errs.Permission)
	wantLines(t, get("/redirect-other", netGrant(host, otherHost)), "out", `"other"`)
	// https only for non-loopback hosts, even when granted; no credentials in URLs
	for _, u := range []string{"http://data.example.org/x.ndjson", "ftp://data.example.org/x", "http://user:pw@127.0.0.1/x"} {
		r := run(t, tc{pipe: "http-source", params: map[string]any{"url": u}, grants: netGrant("data.example.org", "127.0.0.1")})
		if r.err == nil || (r.code != errs.Permission && r.code != errs.Param) {
			t.Errorf("%s: %v (code %q), want a refusal before any request", u, r.err, r.code)
		}
	}
	// status and format errors
	wantCode(t, get("/missing", netGrant(host)), errs.Runtime)
	wantCode(t, get("/created", netGrant(host)), errs.Runtime) // only 200 is accepted
	wantCode(t, get("/bad", netGrant(host)), errs.Format)
	wantCode(t, get("/slow", netGrant(host), "timeoutMs", 150), errs.Timeout)
	wantCode(t, get("/data", netGrant(host), "timeoutMs", 0), errs.Param)

	t.Run("items are emitted while the response is still open", func(t *testing.T) {
		done := make(chan result, 1)
		first := make(chan struct{})
		go func() {
			done <- runObserved(t, tc{pipe: "http-source", params: map[string]any{"url": srv.URL + "/stream"}, grants: netGrant(host)}, first)
		}()
		select {
		case <-first: // item 1 arrived although the server has not finished
		case r := <-done:
			t.Fatalf("run ended before streaming the first item: %v %v", r.err, r.out)
		case <-time.After(10 * time.Second):
			t.Fatal("first item was not streamed while the response was open")
		}
		close(release)
		r := <-done
		wantLines(t, r, "out", "1\n2")
	})
}
