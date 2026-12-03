package exec_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/exec"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

// usagePy passes its input through and reports usage in three POSTs: two
// single objects and one body with two objects. It then probes the endpoint
// with requests that must be refused and writes the status codes to stderr.
const usagePy = `#!/usr/bin/env python3
import json, os, sys, urllib.request, urllib.error
cfg = json.load(open(os.environ["OPENFLANGE_CONFIG"]))
usage = cfg.get("usage")
def post(body, token=cfg["token"], method="POST", ctype="application/json"):
    req = urllib.request.Request(usage["url"], data=body.encode(), method=method,
        headers={"Authorization": "Bearer " + token, "Content-Type": ctype})
    try:
        return urllib.request.urlopen(req).status
    except urllib.error.HTTPError as e:
        return e.code
n = 0
for line in sys.stdin:
    n += 1
    sys.stdout.write(line)
if usage is None:
    print("no usage endpoint", file=sys.stderr)
    sys.exit(0)
codes = [
    post(json.dumps({"requests": 1, "inputTokens": 1200, "model": "mock-1", "costUsd": 0.25})),
    post(json.dumps({"requests": 2, "inputTokens": 300, "model": "mock-2", "costUsd": 0.5})),
    post('{"outputTokens": 40}\n{"outputTokens": 2, "records": %d}\n' % n, ctype="application/x-ndjson"),
    post('{"requests": 100}', token="wrong"),
    post('{"requests": 100}', method="PUT"),
    post('{"requests": 100}', ctype="text/plain"),
    post('{"requests": '),
    post('[1, 2]'),
    post('{"nested": {"secret-prompt-text": 1}}'),
    post(''),
    post(json.dumps({"pad": "x" * 70000})),
]
print("codes " + ",".join(str(c) for c in codes), file=sys.stderr)
`

func usageFront(id, impl string) string {
	return "id: " + id + "\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation: " + impl + "\npermissions: {subprocess: true}\n"
}

// The usage endpoint: opted into by the manifest, counters are summed into
// the node's usage in the run report, labels are kept, malformed and
// unauthenticated reports are refused without failing the run, and nothing
// of a payload reaches the diagnostics.
func TestUsageEndpoint(t *testing.T) {
	needPython(t)
	dir := pipeDir(t, usageFront("meter", `{type: executable, command: ["./p.py"], usage: true}`), map[string]string{"p.py": usagePy})
	plan, err := compile(t, exec.New(), dir, trusted)
	if err != nil {
		t.Fatal(err)
	}
	var diags []string
	out := &stream.Collector{}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	rep, err := runner.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": stream.FromItems(numbers(5)...)},
		Outputs:     map[string]stream.Writer{"out": out},
		Diagnostics: func(d adapter.Diagnostic) { diags = append(diags, d.Message) }})
	if err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(diags, "\n"))
	}
	if len(out.Strings()) != 5 {
		t.Fatalf("out %v", out.Strings())
	}
	all := strings.Join(diags, "\n")
	if !strings.Contains(all, "codes 204,204,204,401,405,415,400,400,400,400,413") {
		t.Errorf("status codes: %s", all)
	}
	u := rep.Nodes["meter"].Usage
	want := map[string]any{"requests": int64(3), "inputTokens": int64(1500), "outputTokens": int64(42), "records": int64(5), "model": "mock-2", "costUsd": 0.75}
	if fmt.Sprint(u) != fmt.Sprint(want) {
		t.Errorf("usage = %v, want %v", u, want)
	}
	js, _ := json.Marshal(rep)
	if !strings.Contains(string(js), `"usage":{"costUsd":0.75,"inputTokens":1500,"model":"mock-2","outputTokens":42,"records":5,"requests":3}`) {
		t.Errorf("run report: %s", js)
	}
	// payloads are never logged, not even refused ones
	for _, secret := range []string{"secret-prompt-text", "mock-1", "1200", "xxxxxxxx"} {
		if strings.Contains(all, secret) {
			t.Errorf("diagnostics contain %q:\n%s", secret, all)
		}
	}
}

// Without `usage: true` a single-port executable gets no usage member (and
// no listener); a script opts in the same way; a multi-port executable has
// the listener anyway and is offered the endpoint.
func TestUsageEndpointIsOptIn(t *testing.T) {
	needPython(t)
	probe := "#!/usr/bin/env python3\nimport json, os, sys\ncfg = json.load(open(os.environ['OPENFLANGE_CONFIG']))\nsys.stdin.read()\n" +
		"u = cfg.get('usage')\nprint(json.dumps(u['url'].startswith('http://127.0.0.1:') and u['url'].endswith('/usage') if u else None))\n"
	for name, c := range map[string]struct {
		front string
		want  string
	}{
		"plain executable": {usageFront("p", `{type: executable, command: ["./p.py"]}`), "null"},
		"opted in":         {usageFront("p", `{type: executable, command: ["./p.py"], usage: true}`), "true"},
		"opted out":        {usageFront("p", `{type: executable, command: ["./p.py"], usage: false}`), "null"},
		"script":           {usageFront("p", `{type: script, language: python, path: p.py, usage: true}`), "true"},
		"plain script":     {usageFront("p", `{type: script, language: python, path: p.py}`), "null"},
		"multi-port": {"id: p\ninputs:\n  in: {}\noutputs:\n  out: {}\n  extra: {required: false}\n" +
			"implementation: {type: executable, command: [\"./p.py\"], stdout: out}\npermissions: {subprocess: true}\n", "true"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := pipeDir(t, c.front, map[string]string{"p.py": probe})
			plan, err := compile(t, exec.New(), dir, trusted)
			if err != nil {
				t.Fatal(err)
			}
			out := &stream.Collector{}
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if _, err := runner.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"in": stream.Empty()},
				Outputs: map[string]stream.Writer{"out": out}, DiscardUnbound: true}); err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(out.Strings(), ","); got != c.want {
				t.Errorf("usage offered: %s, want %s", got, c.want)
			}
		})
	}
	// an adapter without the endpoint transport simply offers nothing
	dir := pipeDir(t, usageFront("p", `{type: executable, command: ["./p.py"], usage: true}`), map[string]string{"p.py": probe})
	res := run(t, &exec.Adapter{}, dir, trusted, stream.Empty())
	if res.err != nil || strings.Join(res.out, ",") != "null" {
		t.Errorf("no transport: %v %v", res.out, res.err)
	}
}

func TestUsageManifestKey(t *testing.T) {
	doc := func(impl string) string {
		return "---\nspec: openflange.org/pipe/v0.1\nid: p\nversion: 0.1.0\ninputs: {in: {}}\noutputs: {out: {}}\nimplementation: " + impl +
			"\n---\n# P\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n"
	}
	if m, err := manifest.Parse([]byte(doc(`{type: executable, command: ["x"], usage: true}`)), manifest.ParseOptions{}); err != nil || !m.Implementation.Usage {
		t.Errorf("executable: %v", err)
	}
	for _, impl := range []string{
		`{type: script, language: starlark, path: s.star, usage: true}`,
		`{type: executable, command: ["x"], usage: "yes"}`,
		`{type: builtin, name: "std:filter", usage: true}`,
		`{type: http, url: "https://example.com/", usage: true}`,
	} {
		if _, err := manifest.Parse([]byte(doc(impl)), manifest.ParseOptions{}); errs.CodeOf(err) != errs.Manifest {
			t.Errorf("%s: %v", impl, err)
		}
	}
}
