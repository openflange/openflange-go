package starlark_test

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
	"go.uber.org/goleak"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/starlark"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// ---------------------------------------------------------------- values

func roundTrip(t *testing.T, in string) string {
	t.Helper()
	v, err := starlark.DecodeJSON([]byte(in))
	if err != nil {
		t.Fatalf("DecodeJSON(%s): %v", in, err)
	}
	out, err := starlark.AppendJSON(nil, v)
	if err != nil {
		t.Fatalf("AppendJSON(%s): %v", in, err)
	}
	return string(out)
}

func TestJSONRoundTrip(t *testing.T) {
	same := []string{
		`null`, `true`, `false`, `0`, `-1`, `"x"`, `[]`, `{}`,
		`123456789012345678901234567890`,
		`-98765432109876543210987654321098765432109876543210`,
		`{"z":1,"a":2,"m":[3,{"y":null,"b":true}]}`,
		`"quote \" backslash \\ newline \n tab \t"`,
		`"ünïcödé 🙂"`,
		`[1.5,-0.25,1e+100]`,
	}
	for _, s := range same {
		if got := roundTrip(t, s); got != s {
			t.Errorf("round trip of %s = %s", s, got)
		}
	}
	// formatting is normalised, values are not
	if got := roundTrip(t, " { \"a\" : [ 1 , 2 ] } "); got != `{"a":[1,2]}` {
		t.Errorf("compact form = %s", got)
	}
	if got := roundTrip(t, `"é🙂"`); got != `"é🙂"` {
		t.Errorf("escapes = %s", got)
	}
	if got := roundTrip(t, `1.0`); got != `1.0` && got != `1` {
		t.Errorf("1.0 = %s", got)
	}
}

func TestDecodeJSONTypes(t *testing.T) {
	v, err := starlark.DecodeJSON([]byte(`{"i":18446744073709551616,"f":1.5,"e":1e2,"s":"x","n":null,"l":[1],"b":true}`))
	if err != nil {
		t.Fatal(err)
	}
	d := v.(*sl.Dict)
	typ := func(k string) string {
		x, _, _ := d.Get(sl.String(k))
		return x.Type()
	}
	want := map[string]string{"i": "int", "f": "float", "e": "float", "s": "string", "n": "NoneType", "l": "list", "b": "bool"}
	for k, w := range want {
		if typ(k) != w {
			t.Errorf("%s is %s, want %s", k, typ(k), w)
		}
	}
	var keys []string
	for _, k := range d.Keys() {
		keys = append(keys, string(k.(sl.String)))
	}
	if strings.Join(keys, "") != "ifesnlb" {
		t.Errorf("member order not preserved: %v", keys)
	}
	for _, bad := range []string{``, `{`, `[1,]`, `{"a":}`, `nul`, `"unterminated`, `1 2`, `{"a":1,}`} {
		if _, err := starlark.DecodeJSON([]byte(bad)); err == nil {
			t.Errorf("DecodeJSON(%q) must fail", bad)
		}
	}
	// a literal beyond float64 is infinite inside Starlark and cannot be written back
	v, err = starlark.DecodeJSON([]byte(`1e1000`))
	if err != nil {
		t.Fatal(err)
	}
	if f, ok := v.(sl.Float); !ok || !math.IsInf(float64(f), 1) {
		t.Errorf("1e1000 = %v", v)
	}
	if _, err := starlark.AppendJSON(nil, v); errs.CodeOf(err) != errs.Runtime {
		t.Errorf("writing an infinite float: %v", err)
	}
}

func TestAppendJSONRejects(t *testing.T) {
	nonStringKey := sl.NewDict(1)
	_ = nonStringKey.SetKey(sl.MakeInt(1), sl.String("x"))
	for name, v := range map[string]sl.Value{
		"NaN":            sl.Float(math.NaN()),
		"-Inf":           sl.Float(math.Inf(-1)),
		"non-string key": nonStringKey,
		"function":       sl.NewBuiltin("f", nil),
		"set":            sl.NewSet(1),
	} {
		if _, err := starlark.AppendJSON(nil, v); errs.CodeOf(err) != errs.Runtime {
			t.Errorf("%s: want E_RUNTIME, got %v", name, err)
		}
	}
	out, err := starlark.AppendJSON(nil, sl.Tuple{sl.MakeInt(1), sl.String("a")})
	if err != nil || string(out) != `[1,"a"]` {
		t.Errorf("tuple = %s, %v", out, err)
	}
}

func TestGoValueAndToGo(t *testing.T) {
	v, err := starlark.GoValue(map[string]any{"a": int64(1), "b": []any{"x", 2.5, nil, true}, "c": map[string]any{"d": "e"}})
	if err != nil {
		t.Fatal(err)
	}
	out, err := starlark.AppendJSON(nil, v)
	if err != nil || string(out) != `{"a":1,"b":["x",2.5,null,true],"c":{"d":"e"}}` {
		t.Errorf("GoValue = %s, %v", out, err)
	}
	back, err := starlark.ToGo(v)
	if err != nil {
		t.Fatal(err)
	}
	m := back.(map[string]any)
	if m["a"] != int64(1) || len(m["b"].([]any)) != 4 || m["c"].(map[string]any)["d"] != "e" {
		t.Errorf("ToGo = %#v", back)
	}
	if _, err := starlark.GoValue(struct{}{}); err == nil {
		t.Error("GoValue of an unsupported type must fail")
	}
	if !starlark.IsKeyword("in") || !starlark.IsKeyword("def") || starlark.IsKeyword("item") {
		t.Error("IsKeyword")
	}
}

func TestItemValueByKind(t *testing.T) {
	v, err := starlark.ItemValue(raw("plain text, not JSON"), stream.Text)
	if s, ok := v.(sl.String); err != nil || !ok || string(s) != "plain text, not JSON" {
		t.Errorf("text item = %v, %v", v, err)
	}
	v, err = starlark.ItemValue(raw(`{"a":1}`), stream.Records)
	if _, ok := v.(*sl.Dict); err != nil || !ok {
		t.Errorf("record item = %v, %v", v, err)
	}
	if _, err = starlark.ItemValue(raw(`{oops`), stream.Records); errs.CodeOf(err) != errs.Format {
		t.Errorf("invalid JSON item: %v", err)
	}
}

// --------------------------------------------------------------- programs

func TestEvalExpr(t *testing.T) {
	ctx := context.Background()
	v, err := starlark.EvalExpr(ctx, `params["keep"] * 2 + len(params["name"])`, map[string]any{"params": map[string]any{"keep": int64(3), "name": "ab"}})
	if err != nil || v != int64(8) {
		t.Errorf("EvalExpr = %#v, %v", v, err)
	}
	if _, err := starlark.EvalExpr(ctx, `1 +`, nil); err == nil {
		t.Error("syntax error must fail")
	}
	if _, err := starlark.EvalExpr(ctx, `nope + 1`, nil); err == nil {
		t.Error("unresolved name must fail")
	}
	if _, err := starlark.EvalExpr(ctx, `1 // 0`, nil); errs.CodeOf(err) != errs.Runtime {
		t.Errorf("division by zero: %v", err)
	}
}

func TestProgramCompileAndRun(t *testing.T) {
	ctx := context.Background()
	// expressions are also used for `$expr` parameters, hence E_PARAM here;
	// the adapter reports a pipe's own expression as E_MANIFEST
	if _, err := starlark.CompileExpr(`item +`, "item"); errs.CodeOf(err) != errs.Param {
		t.Errorf("syntax error: %v", err)
	}
	if _, err := starlark.CompileExpr(`itm.upper()`, "item"); errs.CodeOf(err) != errs.Param || !strings.Contains(err.Error(), "item") {
		t.Errorf("unresolved name: %v", err)
	}
	if _, err := starlark.CompileScript("x.star", []byte("def process(item, params)\n    return item\n"), "process", 2); err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Errorf("script syntax error: %v", err)
	}
	// load, a missing entry point and a wrong arity surface when the module
	// is initialised
	for name, src := range map[string]string{
		"load":        "load('other.star', 'f')\ndef process(item, params):\n    return item\n",
		"no entry":    "def other(item, params):\n    return item\n",
		"wrong arity": "def process(item):\n    return item\n",
		"not a func":  "process = 1\n",
	} {
		prog, err := starlark.CompileScript("x.star", []byte(src), "process", 2)
		if err == nil {
			var r *starlark.Runner
			if r, err = prog.NewRunner(ctx, starlark.RunnerOptions{}); err == nil {
				r.Close()
			}
		}
		if err == nil {
			t.Errorf("%s: must fail", name)
		}
	}

	prog, err := starlark.CompileScript("x.star", []byte(`
counter = [0]
def helper(x):
    return x * 2
def process(item, params):
    print("seen", item)
    return helper(item) + params["add"]
`), "process", 2)
	if err != nil {
		t.Fatal(err)
	}
	var printed []string
	r, err := prog.NewRunner(ctx, starlark.RunnerOptions{Print: func(m string) { printed = append(printed, m) }})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	params, _ := starlark.GoValue(map[string]any{"add": int64(1)})
	for i := int64(1); i <= 3; i++ {
		v, err := r.Call(sl.MakeInt64(i), params)
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := v.(sl.Int).Int64(); got != i*2+1 {
			t.Errorf("call %d = %v", i, v)
		}
	}
	if len(printed) != 3 || printed[0] != "seen 1" {
		t.Errorf("print = %v", printed)
	}
	// a program can back several independent runners
	r2, err := prog.NewRunner(ctx, starlark.RunnerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Close()
	if _, err := r2.Call(sl.MakeInt(1), params); err != nil {
		t.Fatal(err)
	}
}

func TestProgramGlobalsAreFrozen(t *testing.T) {
	prog, err := starlark.CompileScript("x.star", []byte("seen = []\ndef process(item, params):\n    seen.append(item)\n    return len(seen)\n"), "process", 2)
	if err != nil {
		t.Fatal(err)
	}
	r, err := prog.NewRunner(context.Background(), starlark.RunnerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.Call(sl.MakeInt(1), sl.None); errs.CodeOf(err) != errs.Runtime || !strings.Contains(err.Error(), "frozen") {
		t.Errorf("mutating a module global must fail: %v", err)
	}
}

func TestStepLimitAndCancellation(t *testing.T) {
	prog, err := starlark.CompileScript("x.star", []byte("def process(item, params):\n    n = 0\n    for i in range(100000000):\n        n += i\n    return n\n"), "process", 2)
	if err != nil {
		t.Fatal(err)
	}
	r, err := prog.NewRunner(context.Background(), starlark.RunnerOptions{MaxSteps: 10_000})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Call(sl.None, sl.None); errs.CodeOf(err) != errs.Resource {
		t.Errorf("step limit: %v", err)
	}
	// the limit is per call: a cheap call on the same runner still works
	cheap, _ := starlark.CompileExpr("x + 1", "x")
	rc, _ := cheap.NewRunner(context.Background(), starlark.RunnerOptions{MaxSteps: 1000})
	for i := 0; i < 5000; i++ {
		if _, err := rc.Call(sl.MakeInt(i)); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	rc.Close()
	r.Close()

	ctx, cancel := context.WithCancel(context.Background())
	r, err = prog.NewRunner(ctx, starlark.RunnerOptions{MaxSteps: 1 << 60})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	time.AfterFunc(50*time.Millisecond, cancel)
	start := time.Now()
	_, err = r.Call(sl.None, sl.None)
	if err != context.Canceled {
		t.Errorf("cancellation: %v", err)
	}
	if time.Since(start) > 10*time.Second {
		t.Errorf("cancellation took %s", time.Since(start))
	}
}

// ---------------------------------------------------------------- adapter

const tail = "---\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n"

func pipeDir(t *testing.T, front string, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	files["OPENFLANGE.md"] = "---\nspec: openflange.org/pipe/v0.1\nversion: 0.1.0\n" + strings.TrimLeft(front, "\n") + tail
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

type result struct {
	outs map[string][]string
	rep  *runner.Report
	err  error
}

// run compiles the pipe in dir and runs it over the given items; outputs
// listed in disabled are left unconnected.
func run(t *testing.T, a *starlark.Adapter, dir string, params map[string]any, in []stream.Item, disabled ...string) result {
	t.Helper()
	reg := adapter.NewRegistry()
	reg.Register(a)
	plan, err := pipeline.Compile(context.Background(), dir, pipeline.Options{Registry: reg, Params: params, DisabledOutputs: disabled})
	if err != nil {
		return result{err: err}
	}
	cols := map[string]*stream.Collector{}
	outs := map[string]stream.Writer{}
	for _, p := range plan.Outputs {
		if p.Enabled {
			cols[p.Name] = &stream.Collector{}
			outs[p.Name] = cols[p.Name]
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rep, err := runner.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{plan.Inputs[0].Name: stream.FromItems(in...)}, Outputs: outs})
	res := result{outs: map[string][]string{}, rep: rep, err: err}
	for name, c := range cols {
		res.outs[name] = c.Strings()
	}
	return res
}

func items(js ...string) []stream.Item {
	out := make([]stream.Item, len(js))
	for i, s := range js {
		out[i] = raw(s)
	}
	return out
}

const exprFront = `
id: expr
inputs:
  item: {}
outputs:
  out: {}
parameters:
  suffix: {type: string, default: "!"}
implementation: {type: expression, language: starlark, expression: 'EXPR'}
`

func exprPipe(t *testing.T, expr string) string {
	return pipeDir(t, strings.Replace(exprFront, "EXPR", expr, 1), map[string]string{})
}

func TestExpressionAdapter(t *testing.T) {
	a := starlark.New()
	res := run(t, a, exprPipe(t, `item["name"].upper() + params["suffix"]`), map[string]any{"suffix": "?"}, items(`{"name":"a"}`, `{"name":"b"}`))
	if res.err != nil {
		t.Fatal(res.err)
	}
	if got := strings.Join(res.outs["out"], ","); got != `"A?","B?"` {
		t.Errorf("out = %s", got)
	}
	// None is emitted as JSON null, one output per input
	res = run(t, a, exprPipe(t, `None if item == 2 else item`), nil, items(`1`, `2`, `3`))
	if got := strings.Join(res.outs["out"], ","); res.err != nil || got != `1,null,3` {
		t.Errorf("out = %s, %v", got, res.err)
	}
	// integers keep arbitrary precision; untouched members keep their order
	res = run(t, a, exprPipe(t, `{"z": item["z"], "sq": item["n"] * item["n"], "a": item["a"]}`), nil, items(`{"n":4294967296,"z":1,"a":2}`))
	if got := strings.Join(res.outs["out"], ","); res.err != nil || got != `{"z":1,"sq":18446744073709551616,"a":2}` {
		t.Errorf("out = %s, %v", got, res.err)
	}
	// a large batch crosses batch boundaries in order
	var many []stream.Item
	for i := 0; i < 1000; i++ {
		many = append(many, stream.MustMarshal(i))
	}
	res = run(t, a, exprPipe(t, `item + 1`), nil, many)
	if res.err != nil || len(res.outs["out"]) != 1000 || res.outs["out"][0] != "1" || res.outs["out"][999] != "1000" {
		t.Errorf("1000 items: %d, %v", len(res.outs["out"]), res.err)
	}
}

func TestExpressionErrors(t *testing.T) {
	a := starlark.New()
	// evaluation error names the item
	res := run(t, a, exprPipe(t, `item["name"]`), nil, items(`{"name":"a"}`, `{"nom":"b"}`))
	if errs.CodeOf(res.err) != errs.Runtime || !strings.Contains(res.err.Error(), "item 2") {
		t.Errorf("want E_RUNTIME naming item 2, got %v", res.err)
	}
	if res.rep == nil || res.rep.State != runner.Failed {
		t.Errorf("report = %+v", res.rep)
	}
	// non-finite result
	res = run(t, a, exprPipe(t, `float("inf")`), nil, items(`1`))
	if errs.CodeOf(res.err) != errs.Runtime {
		t.Errorf("non-finite float: %v", res.err)
	}
	// fail() is E_RUNTIME
	res = run(t, a, exprPipe(t, `fail("boom")`), nil, items(`1`))
	if errs.CodeOf(res.err) != errs.Runtime || !strings.Contains(res.err.Error(), "boom") {
		t.Errorf("fail(): %v", res.err)
	}
	// syntax errors and unresolved names are found at Check, before any run
	for _, expr := range []string{`item +`, `itm.upper()`} {
		res = run(t, a, exprPipe(t, expr), nil, nil)
		if errs.CodeOf(res.err) != errs.Manifest || res.rep != nil {
			t.Errorf("%q: want E_MANIFEST at compile time, got %v", expr, res.err)
		}
	}
	// a port named like a keyword cannot be bound
	dir := pipeDir(t, "id: kw\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation: {type: expression, language: starlark, expression: '1'}\n", map[string]string{})
	if res = run(t, a, dir, nil, nil); errs.CodeOf(res.err) != errs.Manifest {
		t.Errorf("keyword port: %v", res.err)
	}
	// invalid JSON on the input is E_FORMAT
	res = run(t, a, exprPipe(t, `item`), nil, items(`{oops`))
	if errs.CodeOf(res.err) != errs.Format {
		t.Errorf("invalid input item: %v", res.err)
	}
}

const scriptFront = `
id: router
inputs:
  item: {}
outputs:
  out: {}
  odd: {required: false}
parameters:
  factor: {type: integer, default: 10}
implementation: {type: script, language: starlark, path: route.star}
`

func scriptPipe(t *testing.T, src string) string {
	return pipeDir(t, scriptFront, map[string]string{"route.star": src})
}

func TestScriptEmitAndEnabled(t *testing.T) {
	a := starlark.New()
	src := `
def process(item, params):
    if item % 2:
        if enabled("odd"):
            emit("odd", {"value": item})
        return None
    emit("out", item * params["factor"])
    emit("out", "again")
`
	res := run(t, a, scriptPipe(t, src), nil, items(`1`, `2`, `3`, `4`))
	if res.err != nil {
		t.Fatal(res.err)
	}
	if got := strings.Join(res.outs["out"], ","); got != `20,"again",40,"again"` {
		t.Errorf("out = %s", got)
	}
	if got := strings.Join(res.outs["odd"], ","); got != `{"value":1},{"value":3}` {
		t.Errorf("odd = %s", got)
	}
	// with `odd` disconnected, enabled() is False and nothing is emitted there
	res = run(t, a, scriptPipe(t, src), map[string]any{"factor": int64(2)}, items(`1`, `2`), "odd")
	if res.err != nil {
		t.Fatal(res.err)
	}
	if got := strings.Join(res.outs["out"], ","); got != `4,"again"` {
		t.Errorf("out = %s", got)
	}
	if st := res.rep.Nodes["router"].Ports.Outputs["odd"].State; st != runner.PortDisconnected {
		t.Errorf("odd port state = %s", st)
	}
}

func TestScriptEmitErrors(t *testing.T) {
	a := starlark.New()
	unguarded := "def process(item, params):\n    emit(\"odd\", item)\n"
	res := run(t, a, scriptPipe(t, unguarded), nil, items(`1`), "odd")
	e := errs.As(res.err, errs.Manifest)
	if e.Code != errs.Runtime || e.Port != "odd" || !strings.Contains(e.Hint, "enabled(") {
		t.Errorf("emit to a disabled port: %+v", e)
	}
	if at, _ := e.Details["at"].(string); !strings.Contains(at, "route.star:2") {
		t.Errorf("error position = %q", at)
	}
	res = run(t, a, scriptPipe(t, "def process(item, params):\n    emit(\"ot\", item)\n"), nil, items(`1`))
	if errs.CodeOf(res.err) != errs.Runtime || !strings.Contains(res.err.Error(), "not a declared output") {
		t.Errorf("emit to an undeclared port: %v", res.err)
	}
	res = run(t, a, scriptPipe(t, "def process(item, params):\n    emit(\"out\")\n"), nil, items(`1`))
	if errs.CodeOf(res.err) != errs.Runtime {
		t.Errorf("emit with the wrong arity: %v", res.err)
	}
	res = run(t, a, scriptPipe(t, "def process(item, params):\n    fail(\"bad record\")\n"), nil, items(`1`))
	if errs.CodeOf(res.err) != errs.Runtime || !strings.Contains(res.err.Error(), "bad record") {
		t.Errorf("fail(): %v", res.err)
	}
	// compile-time problems are reported at Check
	for name, src := range map[string]string{
		"syntax":      "def process(item, params)\n    return item\n",
		"no entry":    "def main(item, params):\n    return item\n",
		"load":        "load(\"x.star\", \"y\")\ndef process(item, params):\n    return item\n",
		"unresolved":  "def process(item, params):\n    return nope(item)\n",
		"top-level":   "x = 1 // 0\ndef process(item, params):\n    return item\n",
		"not a func":  "process = 3\n",
		"wrong arity": "def process(item):\n    return item\n",
	} {
		res = run(t, a, scriptPipe(t, src), nil, nil)
		if errs.CodeOf(res.err) != errs.Manifest || res.rep != nil {
			t.Errorf("%s: want E_MANIFEST at compile time, got %v", name, res.err)
		}
	}
}

func TestScriptReturnValue(t *testing.T) {
	a := starlark.New()
	single := "id: one\ninputs:\n  item: {}\noutputs:\n  out: {}\nimplementation: {type: script, language: starlark, path: p.star}\n"
	// a non-None return goes to the sole output, after values emitted in the call
	dir := pipeDir(t, single, map[string]string{"p.star": "def process(item, params):\n    if item == 2:\n        return None\n    emit(\"out\", \"first\")\n    return item\n"})
	res := run(t, a, dir, nil, items(`1`, `2`, `3`))
	if got := strings.Join(res.outs["out"], ","); res.err != nil || got != `"first",1,"first",3` {
		t.Errorf("out = %s, %v", got, res.err)
	}
	// custom entry point
	custom := strings.Replace(single, "path: p.star", "path: p.star, entrypoint: handle", 1)
	dir = pipeDir(t, custom, map[string]string{"p.star": "def handle(item, params):\n    return [item]\n"})
	res = run(t, a, dir, nil, items(`1`))
	if got := strings.Join(res.outs["out"], ","); res.err != nil || got != `[1]` {
		t.Errorf("out = %s, %v", got, res.err)
	}
	// two required outputs: a returned value has nowhere defined to go
	two := "id: two\ninputs:\n  item: {}\noutputs:\n  a: {}\n  b: {}\nimplementation: {type: script, language: starlark, path: p.star}\n"
	dir = pipeDir(t, two, map[string]string{"p.star": "def process(item, params):\n    return item\n"})
	res = run(t, a, dir, nil, items(`1`))
	if errs.CodeOf(res.err) != errs.Runtime || !strings.Contains(res.err.Error(), "emit(port, value)") {
		t.Errorf("return with two outputs: %v", res.err)
	}
}

func TestOneToOneEnforcement(t *testing.T) {
	a := starlark.New()
	front := "id: strict\ncardinality: one-to-one\ninputs:\n  item: {}\noutputs:\n  out: {}\nimplementation: {type: script, language: starlark, path: p.star}\n"
	ok := pipeDir(t, front, map[string]string{"p.star": "def process(item, params):\n    return item * 2\n"})
	res := run(t, a, ok, nil, items(`1`, `2`))
	if got := strings.Join(res.outs["out"], ","); res.err != nil || got != `2,4` {
		t.Errorf("out = %s, %v", got, res.err)
	}
	none := pipeDir(t, front, map[string]string{"p.star": "def process(item, params):\n    if item == 2:\n        return None\n    return item\n"})
	res = run(t, a, none, nil, items(`1`, `2`))
	if e := errs.As(res.err, errs.Manifest); e.Code != errs.Runtime || !strings.Contains(e.Message, "one-to-one") || e.Node != "strict" {
		t.Errorf("no output for an item: %+v", e)
	}
	twice := pipeDir(t, front, map[string]string{"p.star": "def process(item, params):\n    emit(\"out\", item)\n    return item\n"})
	res = run(t, a, twice, nil, items(`1`))
	if errs.CodeOf(res.err) != errs.Runtime || !strings.Contains(res.err.Error(), "one-to-one") {
		t.Errorf("two outputs for an item: %v", res.err)
	}
}

func TestAdapterStepLimit(t *testing.T) {
	a := &starlark.Adapter{MaxSteps: 5_000}
	res := run(t, a, exprPipe(t, `len([i for i in range(1000000)])`), nil, items(`1`))
	if errs.CodeOf(res.err) != errs.Resource {
		t.Errorf("want E_RESOURCE, got %v", res.err)
	}
	// the budget is per item, not per run
	var many []stream.Item
	for i := 0; i < 2000; i++ {
		many = append(many, stream.MustMarshal(i))
	}
	res = run(t, a, exprPipe(t, `len([i for i in range(100)])`), nil, many)
	if res.err != nil || len(res.outs["out"]) != 2000 {
		t.Errorf("per-item budget: %d outputs, %v", len(res.outs["out"]), res.err)
	}
}

func TestAdapterCancellation(t *testing.T) {
	reg := adapter.NewRegistry()
	reg.Register(&starlark.Adapter{MaxSteps: 1 << 60})
	dir := exprPipe(t, `[i for i in range(1 << 40)]`)
	plan, err := pipeline.Compile(context.Background(), dir, pipeline.Options{Registry: reg})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	start := time.Now()
	rep, err := runner.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"item": stream.FromItems(raw(`1`))}, DiscardUnbound: true})
	if rep.State != runner.Cancelled || errs.CodeOf(err) != errs.Cancelled {
		t.Errorf("state = %s, err = %v", rep.State, err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Errorf("cancellation took %s", d)
	}
}

func TestWindowAndTextInputs(t *testing.T) {
	a := starlark.New()
	win := "id: wc\nscope: window\nrequires: [windows]\ninputs:\n  windows: {kind: windows}\noutputs:\n  counts: {}\nimplementation: {type: script, language: starlark, path: p.star}\n"
	dir := pipeDir(t, win, map[string]string{"p.star": "def process(item, params):\n    return {\"index\": item[\"window\"][\"index\"], \"n\": len(item[\"items\"])}\n"})
	reg := adapter.NewRegistry()
	reg.Register(a)
	reg.SetFeature("windows", true)
	plan, err := pipeline.Compile(context.Background(), dir, pipeline.Options{Registry: reg})
	if err != nil {
		t.Fatal(err)
	}
	out := &stream.Collector{}
	frames := items(`{"window":{"index":0,"size":2},"items":[1,2]}`, `{"window":{"index":1,"size":2},"items":[3]}`)
	if _, err := runner.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"windows": stream.FromItems(frames...)}, Outputs: map[string]stream.Writer{"counts": out}}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(out.Strings(), ","); got != `{"index":0,"n":2},{"index":1,"n":1}` {
		t.Errorf("counts = %s", got)
	}

	text := "id: shout\ninputs:\n  text: {kind: text}\noutputs:\n  out: {kind: text}\nimplementation: {type: expression, language: starlark, expression: text.upper()}\n"
	res := run(t, a, pipeDir(t, text, map[string]string{}), nil, []stream.Item{raw("hello\nworld\n")})
	if res.err != nil || strings.Join(res.outs["out"], "") != "HELLO\nWORLD\n" {
		t.Errorf("text = %q, %v", res.outs["out"], res.err)
	}
}

func TestAdapterMetadata(t *testing.T) {
	a := starlark.New()
	plan, err := pipeline.Compile(context.Background(), exprPipe(t, `item`), pipeline.Options{Registry: func() *adapter.Registry { r := adapter.NewRegistry(); r.Register(a); return r }()})
	if err != nil {
		t.Fatal(err)
	}
	n := plan.Nodes[0]
	if n.Location != adapter.LocalGo || n.Adapter != a.Name() || n.Language != "starlark" {
		t.Errorf("node = %+v", n)
	}
	caps := a.Capabilities()
	if len(caps) < 2 {
		t.Fatalf("capabilities = %+v", caps)
	}
	for _, c := range caps {
		if c.Language != "starlark" || !c.Available || c.Location != adapter.LocalGo {
			t.Errorf("capability = %+v", c)
		}
	}
}

func raw(s string) stream.Item { return stream.Raw([]byte(s)) }
