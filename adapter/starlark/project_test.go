package starlark

import (
	"context"
	"fmt"
	"testing"

	"go.starlark.net/syntax"

	"github.com/openflange/openflange-go/stream"
)

func TestProjectedKeysAnalysis(t *testing.T) {
	cases := []struct {
		expr string
		keys string
		ok   bool
	}{
		{`item["age"] >= 21`, "[age]", true},
		{`item["a"] + item["b"] + item["a"]`, "[a b]", true},
		{`{"x": item["a"], "n": len(item["tags"])}`, "[a tags]", true},
		{`[item["a"] for x in item["l"]]`, "[a l]", true},
		{`item`, "[]", false},
		{`item.get("a")`, "[]", false},
		{`item["a"] if "a" in item else 0`, "[]", false},
		{`item[params["k"]]`, "[]", false},
		{`len(item)`, "[]", false},
		{`[item for item in params["l"]]`, "[]", false},
		{`params["x"]`, "[]", false},
		{`item[0]`, "[]", false},
	}
	for _, c := range cases {
		e, err := syntax.ParseExpr("e", c.expr, 0)
		if err != nil {
			t.Fatal(err)
		}
		keys, ok := projectedKeys(e, "item")
		if ok != c.ok || fmt.Sprint(keys) != c.keys {
			t.Errorf("%s: keys=%v ok=%v, want %s %v", c.expr, keys, ok, c.keys, c.ok)
		}
	}
}

// Projection must be invisible: the same expression gives the same result
// (or the same error) with and without it.
func TestProjectionEquivalence(t *testing.T) {
	items := []string{
		`{"a":1,"b":"x","tags":["p","q"],"n":{"d":[1,2,{"z":null}]},"big":123456789012345678901234567890}`,
		`{"b":2}`,
		`{}`,
		`{"a":1,"a":2}`,
		`{ "a" : 1.50 , "esc\u0061ped" : true , "b" : "q\"uote" }`,
		`{"a":{"a":5},"b":[{"a":1}]}`,
		`[1,2,3]`,
		`"text"`,
		`42`,
		`null`,
	}
	exprs := []string{
		`item["a"]`, `item["a"] + 1`, `item["b"]`, `{"k": item["a"], "t": item["tags"]}`, `item["n"]["d"][2]`,
		`item["big"] * 2`, `item["escaped"]`, `[item["a"], item["b"]]`, `item["missing"]`, `type(item["a"])`,
	}
	ctx := context.Background()
	for _, expr := range exprs {
		prog, err := CompileExpr(expr, "item", "params")
		if err != nil {
			t.Fatal(err)
		}
		if prog.keys == nil {
			t.Fatalf("%s: expected projection", expr)
		}
		fast, err := prog.NewRunner(ctx, RunnerOptions{})
		if err != nil {
			t.Fatal(err)
		}
		slow, _ := prog.NewRunner(ctx, RunnerOptions{})
		slow.keys = nil
		params, _ := GoValue(map[string]any{})
		for _, raw := range items {
			it := stream.Raw([]byte(raw))
			eval := func(r *Runner) string {
				v, err := r.ItemValue(it, stream.Records)
				if err != nil {
					return "decode error: " + err.Error()
				}
				out, err := r.Call(v, params)
				if err != nil {
					return "error: " + err.Error()
				}
				b, err := AppendJSON(nil, out)
				if err != nil {
					return "encode error: " + err.Error()
				}
				return string(b)
			}
			if a, b := eval(fast), eval(slow); a != b {
				t.Errorf("%s on %s:\n projected: %s\n full:      %s", expr, raw, a, b)
			}
		}
		fast.Close()
		slow.Close()
	}
}
