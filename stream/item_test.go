package stream

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/openflange/openflange-go/errs"
)

const bigInt = "123456789012345678901234567890"
const bigDec = "0.1000000000000000055511151231257827"

func TestParseJSON(t *testing.T) {
	for in, want := range map[string]string{
		`{"a":1}`:                 `{"a":1}`,
		"  [1, 2]  \n":            `[1, 2]`,
		`"x"`:                     `"x"`,
		bigInt:                    bigInt,
		bigDec:                    bigDec,
		`{ "a" : 1.0e5 }`:         `{ "a" : 1.0e5 }`,
		"null":                    "null",
		"{\n  \"a\": [1,\n 2]\n}": `{"a":[1,2]}`,
		`"line\nbreak"`:           `"line\nbreak"`,
		`1e1000`:                  `1e1000`,
	} {
		it, err := ParseJSON([]byte(in))
		if err != nil {
			t.Errorf("ParseJSON(%q): %v", in, err)
			continue
		}
		if it.String() != want {
			t.Errorf("ParseJSON(%q) = %q, want %q", in, it.String(), want)
		}
		if strings.ContainsAny(it.String(), "\n\r") {
			t.Errorf("item contains a raw newline: %q", it.String())
		}
	}
	for _, bad := range []string{"", "   ", "{", `{"a":}`, "1 2", `{"a":1} x`, "nul", "'x'", "\"\xff\"", "[1,]", "01"} {
		if _, err := ParseJSON([]byte(bad)); errs.CodeOf(err) != errs.Format {
			t.Errorf("ParseJSON(%q) = %v, want E_FORMAT", bad, err)
		}
	}
}

func TestMarshalAndValue(t *testing.T) {
	it, err := Marshal(map[string]any{"b": json.Number(bigInt), "a": "<&>", "c": json.RawMessage(`{"z":1,"y":2}`)})
	if err != nil {
		t.Fatal(err)
	}
	if got := it.String(); got != `{"a":"<&>","b":`+bigInt+`,"c":{"z":1,"y":2}}` {
		t.Errorf("Marshal = %s", got)
	}
	if _, err := Marshal(make(chan int)); err == nil {
		t.Error("Marshal of an unsupported value must fail")
	}
	defer func() {
		if recover() == nil {
			t.Error("MustMarshal must panic on error")
		}
	}()
	v, err := Raw([]byte(`{"n":` + bigDec + `,"l":[1,true,null,"s"]}`)).Value()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"n": json.Number(bigDec), "l": []any{json.Number("1"), true, nil, "s"}}
	if !reflect.DeepEqual(v, want) {
		t.Errorf("Value = %#v", v)
	}
	if _, err := Raw([]byte(`{bad`)).Value(); err == nil {
		t.Error("Value of invalid JSON must fail")
	}
	if String("a\"b\n<").String() != `"a\"b\n<"` {
		t.Errorf("String = %s", String("a\"b\n<"))
	}
	MustMarshal(func() {})
}

func TestItemBasics(t *testing.T) {
	var zero Item
	if zero.Len() != 0 || zero.String() != "" || len(zero.Bytes()) != 0 {
		t.Error("zero item must be an empty chunk")
	}
	it := Raw([]byte("abc"))
	if it.Len() != 3 || string(it.Bytes()) != "abc" {
		t.Error("Raw")
	}
}

func TestFieldsLossless(t *testing.T) {
	src := `{"z": ` + bigInt + `, "a":{"nested":[1, 2,{"x":"}"}]}, "s":"q\"uo,te\\", "d":` + bigDec + `,"t":true,"n":null,"e":"","u":"é"}`
	fields, ok, err := Raw([]byte(src)).Fields()
	if err != nil || !ok {
		t.Fatalf("Fields: %v %v", ok, err)
	}
	var names, vals []string
	for _, f := range fields {
		names = append(names, f.Name)
		vals = append(vals, f.Value.String())
	}
	if !reflect.DeepEqual(names, []string{"z", "a", "s", "d", "t", "n", "e", "u"}) {
		t.Errorf("order: %v", names)
	}
	wantVals := []string{bigInt, `{"nested":[1, 2,{"x":"}"}]}`, `"q\"uo,te\\"`, bigDec, "true", "null", `""`, `"é"`}
	if !reflect.DeepEqual(vals, wantVals) {
		t.Errorf("values: %q", vals)
	}
	// rebuilding keeps order and literals
	if got := Object(fields).String(); got != `{"z":`+bigInt+`,"a":{"nested":[1, 2,{"x":"}"}]},"s":"q\"uo,te\\","d":`+bigDec+`,"t":true,"n":null,"e":"","u":"é"}` {
		t.Errorf("Object = %s", got)
	}
	if got := string(AppendObject([]byte("x"), fields[:1])); got != `x{"z":`+bigInt+`}` {
		t.Errorf("AppendObject = %s", got)
	}
	if got := Object(nil).String(); got != "{}" {
		t.Errorf("empty object = %s", got)
	}
	f, ok, err := Raw([]byte(`{}`)).Fields()
	if err != nil || !ok || len(f) != 0 {
		t.Errorf("empty object: %v %v %v", f, ok, err)
	}
	f, ok, err = Raw([]byte(` { "esc\"apedA" : 1 } `)).Fields()
	if err != nil || !ok || len(f) != 1 || f[0].Name != `esc"apedA` {
		t.Errorf("escaped key: %+v %v %v", f, ok, err)
	}
	for _, notObj := range []string{`[1]`, `"s"`, `1`, `null`, `true`} {
		if _, ok, err := Raw([]byte(notObj)).Fields(); ok || err != nil {
			t.Errorf("Fields(%s): ok=%v err=%v", notObj, ok, err)
		}
	}
	for _, bad := range []string{`{"a":1`, `{"a"}`, `{a:1}`, `{"a":1,}`} {
		if _, _, err := Raw([]byte(bad)).Fields(); err == nil {
			t.Errorf("Fields(%s) must fail", bad)
		}
	}
	// a name with characters that need escaping survives Object
	o := Object([]Field{{Name: "a\"b\n", Value: Raw([]byte("1"))}})
	if v, err := o.Value(); err != nil || v.(map[string]any)["a\"b\n"] != json.Number("1") {
		t.Errorf("escaped name round trip: %s %v", o, err)
	}
}

func TestElements(t *testing.T) {
	el, ok, err := Raw([]byte(`[ ` + bigInt + `, {"a":[1,2]}, "x,]", [ ], null ]`)).Elements()
	if err != nil || !ok {
		t.Fatalf("Elements: %v %v", ok, err)
	}
	var got []string
	for _, e := range el {
		got = append(got, e.String())
	}
	if !reflect.DeepEqual(got, []string{bigInt, `{"a":[1,2]}`, `"x,]"`, `[ ]`, "null"}) {
		t.Errorf("elements: %q", got)
	}
	if got := Array(el).String(); got != `[`+bigInt+`,{"a":[1,2]},"x,]",[ ],null]` {
		t.Errorf("Array = %s", got)
	}
	if Array(nil).String() != "[]" {
		t.Error("empty array")
	}
	if el, ok, err := Raw([]byte(`[]`)).Elements(); err != nil || !ok || len(el) != 0 {
		t.Errorf("empty array elements: %v %v %v", el, ok, err)
	}
	if _, ok, err := Raw([]byte(`{"a":1}`)).Elements(); ok || err != nil {
		t.Errorf("Elements of an object: %v %v", ok, err)
	}
	if _, _, err := Raw([]byte(`[1,`)).Elements(); err == nil {
		t.Error("truncated array must fail")
	}
}

func TestBatch(t *testing.T) {
	items := []Item{String("a"), String("bb"), String("ccc")}
	b := BatchOf(items...)
	if b.Len() != 3 || b.Bytes() != 3+4+5 || b.At(1).String() != `"bb"` {
		t.Errorf("batch basics: %d %d", b.Len(), b.Bytes())
	}
	var seen []string
	for i, it := range b.All() {
		seen = append(seen, string(rune('0'+i))+it.String())
	}
	if strings.Join(seen, "") != `0"a"1"bb"2"ccc"` {
		t.Errorf("All: %v", seen)
	}
	s := b.Slice(1, 3)
	if s.Len() != 2 || s.At(0).String() != `"bb"` || s.Bytes() != 9 {
		t.Errorf("Slice: %v", s)
	}
	cp := b.Items()
	cp[0] = String("changed")
	if b.At(0).String() != `"a"` {
		t.Error("Items must return a copy")
	}
	var empty Batch
	if empty.Len() != 0 || empty.Bytes() != 0 || len(empty.Items()) != 0 {
		t.Error("zero batch")
	}
	if NewBatch(nil).Len() != 0 {
		t.Error("NewBatch(nil)")
	}
	_ = b.String()
}

func TestElementsSplit(t *testing.T) {
	for in, want := range map[string][]string{
		`[]`:                             {},
		` [ ] `:                          {},
		`[1]`:                            {"1"},
		`[1, "a,]b", {"x":[1,2]}, [3] ]`: {"1", `"a,]b"`, `{"x":[1,2]}`, "[3]"},
		`[null,true , -1.5e3,"\"\\"]`:    {"null", "true", "-1.5e3", `"\"\\"`},
		`[{"a":"}"},{"b":"{"}]`:          {`{"a":"}"}`, `{"b":"{"}`},
	} {
		for name, f := range map[string]func(Item) ([]Item, bool, error){"Elements": Item.Elements, "ValidElements": Item.ValidElements} {
			got, ok, err := f(Raw([]byte(in)))
			if err != nil || !ok || len(got) != len(want) {
				t.Fatalf("%s(%s) = %v, %v, %v", name, in, got, ok, err)
			}
			for i := range want {
				if got[i].String() != want[i] {
					t.Errorf("%s(%s)[%d] = %s, want %s", name, in, i, got[i].String(), want[i])
				}
			}
		}
	}
	if _, ok, err := Raw([]byte(`{"a":[1]}`)).Elements(); ok || err != nil {
		t.Errorf("an object: ok %v, err %v", ok, err)
	}
	for _, in := range []string{`[1,]`, `[1 2]`, `[1`, `[,1]`, `[1]x`, `["a]`} {
		if _, _, err := Raw([]byte(in)).Elements(); err == nil {
			t.Errorf("Elements(%s): no error", in)
		}
	}
}
