package starlark_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/openflange/openflange-go/adapter/starlark"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
)

func batchPipe(t *testing.T, batch, extra, src string) string {
	return pipeDir(t, "id: b\nbatch: "+batch+"\n"+extra+"inputs:\n  item: {}\noutputs:\n  out: {}\n  odd: {required: false}\nparameters:\n  factor: {type: integer, default: 10}\nimplementation: {type: script, language: starlark, path: b.star}\n",
		map[string]string{"b.star": src})
}

func ints(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprint(i)
	}
	return out
}

// process_batch gets a list of 1..maxItems items and the parameters; a
// returned list goes to the sole required output, in order; emit still works.
func TestProcessBatch(t *testing.T) {
	a := starlark.New()
	dir := batchPipe(t, "{maxItems: 4}", "", `
def process_batch(items, params):
    if type(items) != "list" or len(items) < 1 or len(items) > 4:
        fail("bad slice")
    for x in items:
        if x % 2 and enabled("odd"):
            emit("odd", x)
    return [{"v": x * params["factor"], "n": len(items)} for x in items]
`)
	res := run(t, a, dir, nil, items(ints(10)...))
	if res.err != nil {
		t.Fatal(res.err)
	}
	if len(res.outs["out"]) != 10 || res.outs["out"][0] != `{"v":0,"n":4}` || res.outs["out"][9] != `{"v":90,"n":2}` {
		t.Errorf("out = %v", res.outs["out"])
	}
	if got := strings.Join(res.outs["odd"], ","); got != "1,3,5,7,9" {
		t.Errorf("odd = %s", got)
	}
	n := res.rep.Nodes["b"]
	if n.Ports.Inputs["item"].Records != 10 || n.Ports.Outputs["out"].Records != 10 {
		t.Errorf("counters count items: %+v", n.Ports)
	}
	// None emits nothing; an empty list too; a tuple is accepted; emit alone is enough
	for _, body := range []string{"    return None\n", "    return []\n", "    pass\n"} {
		res = run(t, a, batchPipe(t, "{maxItems: 4}", "", "def process_batch(items, params):\n"+body), nil, items(ints(5)...))
		if res.err != nil || len(res.outs["out"]) != 0 {
			t.Errorf("%q: %v %v", body, res.outs, res.err)
		}
	}
	res = run(t, a, batchPipe(t, "{maxItems: 4}", "", "def process_batch(items, params):\n    for x in items:\n        emit(\"out\", x)\n    return (\"t\",)\n"), nil, items(ints(5)...))
	if res.err != nil || strings.Join(res.outs["out"], ",") != "0,1,2,3,t,4,t" && strings.Join(res.outs["out"], ",") != `0,1,2,3,"t",4,"t"` {
		t.Errorf("emit + tuple: %v %v", res.outs["out"], res.err)
	}
}

func TestProcessBatchEntrypoint(t *testing.T) {
	a := starlark.New()
	// `entrypoint` overrides the default name
	dir := pipeDir(t, "id: b\nbatch: {maxItems: 3}\ninputs:\n  item: {}\noutputs:\n  out: {}\nimplementation: {type: script, language: starlark, path: b.star, entrypoint: handle}\n",
		map[string]string{"b.star": "def handle(items, params):\n    return [len(items)]\n"})
	res := run(t, a, dir, nil, items(ints(7)...))
	if res.err != nil || strings.Join(res.outs["out"], ",") != "3,3,1" {
		t.Fatalf("%v %v", res.outs, res.err)
	}
	// a batch pipe that only defines `process` is told what is expected
	res = run(t, a, batchPipe(t, "{maxItems: 3}", "", "def process(item, params):\n    return item\n"), nil, items("1"))
	if errs.CodeOf(res.err) != errs.Manifest || !strings.Contains(res.err.Error(), "process_batch") {
		t.Fatalf("missing entrypoint: %v", res.err)
	}
}

func TestProcessBatchErrors(t *testing.T) {
	a := starlark.New()
	cases := []struct{ name, extra, body, want string }{
		{"single item returned", "", "    return items[0]\n", "must return None or a list"},
		{"dict returned", "", "    return {\"a\": 1}\n", "must return None or a list"},
		{"one-to-one short", "cardinality: one-to-one\n", "    return items[1:]\n", "one-to-one"},
		{"one-to-one long", "cardinality: one-to-one\n", "    return items + [0]\n", "one-to-one"},
		{"script failure names the items", "", "    fail(\"boom\")\n", "items 1..3: boom"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := batchPipe(t, "{maxItems: 3}", c.extra, "def process_batch(items, params):\n"+c.body)
			if c.extra != "" {
				dir = pipeDir(t, "id: b\nbatch: {maxItems: 3}\n"+c.extra+"inputs:\n  item: {}\noutputs:\n  out: {}\nimplementation: {type: script, language: starlark, path: b.star}\n",
					map[string]string{"b.star": "def process_batch(items, params):\n" + c.body})
			}
			res := run(t, a, dir, nil, items(ints(7)...))
			if errs.CodeOf(res.err) != errs.Runtime || !strings.Contains(res.err.Error(), c.want) {
				t.Fatalf("want E_RUNTIME %q, got %v", c.want, res.err)
			}
		})
	}
}

func TestBatchCapability(t *testing.T) {
	a := starlark.New()
	if !a.SupportsBatch(&manifest.Implementation{Type: manifest.ImplScript, Language: "starlark"}) ||
		a.SupportsBatch(&manifest.Implementation{Type: manifest.ImplExpression, Language: "starlark"}) {
		t.Error("SupportsBatch: script only")
	}
	seen := false
	for _, c := range a.Capabilities() {
		if c.Type == manifest.ImplScript {
			seen = c.Batch
		} else if c.Batch {
			t.Errorf("%s reports batch", c.Type)
		}
	}
	if !seen {
		t.Error("the script capability does not report batch")
	}
}
