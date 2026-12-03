package httppipe_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/httppipe"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/httpserver"
	"github.com/openflange/openflange-go/internal/fixture"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/resolve"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/std"
	"github.com/openflange/openflange-go/stream"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// serve starts an HTTP Pipe Protocol server with the fixtures.
func serve(t *testing.T, cfg httpserver.Config) (*httpserver.Server, *httptest.Server) {
	t.Helper()
	reg := adapter.NewRegistry()
	if err := std.Register(reg); err != nil {
		t.Fatal(err)
	}
	ve, counter, err := fixture.Register(reg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Registry = reg
	srv := httpserver.New(cfg)
	for _, m := range []*manifest.Manifest{ve, counter} {
		if _, err := srv.AddManifest(context.Background(), m); err != nil {
			t.Fatal(err)
		}
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
		srv.Close()
	})
	return srv, ts
}

const attribution = "---\n\nImplements the [OpenFlange](https://openflange.org/) specification.\n"

// remotePipe writes a local manifest whose implementation is the remote
// validate-email pipe and returns its directory.
func remotePipe(t *testing.T, url, extra string) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if extra == "" {
		extra = "inputs:\n  records: {kind: records}\n  lookup: {kind: records, required: false}\noutputs:\n  valid: {kind: records}\n  rejected: {kind: records}\n  stats: {kind: records, required: false}\nparameters:\n  strict: {type: boolean, default: false}\n"
	}
	doc := "---\nspec: openflange.org/pipe/v0.1\nid: validate-email-remote\nversion: 1.0.0\n" + extra +
		"implementation:\n  type: http\n  url: " + url + "\n  pipe: validate-email\n" + attribution
	if err := os.WriteFile(filepath.Join(dir, "OPENFLANGE.md"), []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func hostOf(ts *httptest.Server) string { return strings.TrimPrefix(ts.URL, "http://") }

func grantsFor(ts *httptest.Server) manifest.Permissions {
	return manifest.Permissions{Network: []string{hostOf(ts)}, RemoteData: []string{"127.0.0.1"}}
}

type result struct {
	valid, rejected, stats []string
	rep                    *runner.Report
	err                    error
}

func records(lines ...string) stream.Reader {
	items := make([]stream.Item, len(lines))
	for i, l := range lines {
		items[i] = stream.Raw([]byte(l))
	}
	return stream.FromItems(items...)
}

func run(t *testing.T, ctx context.Context, eng *openflange.Engine, target string, o openflange.CompileOptions, in stream.Reader, stats bool) result {
	t.Helper()
	o.DisconnectedInputs = []string{"lookup"}
	if !stats {
		o.DisabledOutputs = []string{"stats"}
	}
	plan, err := eng.Compile(ctx, target, o)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	valid, rejected, st := &stream.Collector{}, &stream.Collector{}, &stream.Collector{}
	outs := map[string]stream.Writer{"valid": valid, "rejected": rejected}
	if stats {
		outs["stats"] = st
	}
	rep, err := eng.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"records": in}, Outputs: outs})
	return result{valid.Strings(), rejected.Strings(), st.Strings(), rep, err}
}

var sample = []string{`{"id":1,"email":"alice@example.com"}`, `{"id":2,"email":"not-an-address"}`, `{"id":3,"email":"Carol@example.com"}`}

func TestRemoteNodeMatchesLocalRun(t *testing.T) {
	_, ts := serve(t, httpserver.Config{BasePath: "/v1"})
	ctx := context.Background()
	// the same contract, run locally …
	local := openflange.New()
	ve, _, err := fixture.Register(local.Registry)
	if err != nil {
		t.Fatal(err)
	}
	lplan, err := local.CompileManifest(ctx, ve, openflange.CompileOptions{Params: map[string]any{"strict": true}, DisconnectedInputs: []string{"lookup"}})
	if err != nil {
		t.Fatal(err)
	}
	lv, lr, ls := &stream.Collector{}, &stream.Collector{}, &stream.Collector{}
	if _, err := local.Run(ctx, lplan, runner.Options{Inputs: map[string]stream.Reader{"records": records(sample...)},
		Outputs: map[string]stream.Writer{"valid": lv, "rejected": lr, "stats": ls}}); err != nil {
		t.Fatal(err)
	}
	// … and on the server, through the HTTP adapter
	eng := openflange.New()
	res := run(t, ctx, eng, remotePipe(t, ts.URL+"/v1", ""), openflange.CompileOptions{Grants: grantsFor(ts), Params: map[string]any{"strict": true}}, records(sample...), true)
	if res.err != nil {
		t.Fatal(res.err)
	}
	if strings.Join(res.valid, "|") != strings.Join(lv.Strings(), "|") || strings.Join(res.rejected, "|") != strings.Join(lr.Strings(), "|") ||
		strings.Join(res.stats, "|") != strings.Join(ls.Strings(), "|") {
		t.Errorf("remote and local runs differ:\nremote %v %v %v\nlocal  %v %v %v", res.valid, res.rejected, res.stats, lv.Strings(), lr.Strings(), ls.Strings())
	}
	if len(res.valid) != 1 || len(res.rejected) != 2 || res.stats[0] != `{"valid":1,"rejected":2}` {
		t.Errorf("unexpected result: %v %v %v", res.valid, res.rejected, res.stats)
	}
	// the plan says where the node runs; the report carries per-node counters
	plan, _ := eng.Compile(ctx, remotePipe(t, ts.URL+"/v1", ""), openflange.CompileOptions{Grants: grantsFor(ts)})
	if n := plan.Nodes[0]; n.Location != adapter.RemoteHTTP || n.Adapter != "http" {
		t.Errorf("plan node: location %s adapter %s", n.Location, n.Adapter)
	}
	nr := res.rep.Nodes["validate-email-remote"]
	if nr.Ports.Inputs["records"].Records != 3 || nr.Ports.Outputs["valid"].Records != 1 || nr.Ports.Outputs["rejected"].Records != 2 {
		t.Errorf("counters: %+v %+v", nr.Ports.Inputs, nr.Ports.Outputs)
	}
	usage, _ := json.Marshal(nr.Usage)
	for _, want := range []string{`"state":"completed"`, `"version":"0.1.0"`, `"revision":"`, `"server":"` + hostOf(ts) + `"`} {
		if !strings.Contains(string(usage), want) {
			t.Errorf("usage lacks %s: %s", want, usage)
		}
	}
}

func TestGrantsAreRequired(t *testing.T) {
	_, ts := serve(t, httpserver.Config{})
	eng := openflange.New()
	dir := remotePipe(t, ts.URL, "")
	for name, g := range map[string]manifest.Permissions{
		"nothing":         {},
		"network only":    {Network: []string{hostOf(ts)}},
		"remoteData only": {RemoteData: []string{"127.0.0.1"}},
		"another host":    {Network: []string{"127.0.0.1:1"}, RemoteData: []string{"127.0.0.1"}},
	} {
		_, err := eng.Compile(context.Background(), dir, openflange.CompileOptions{Grants: g})
		l := errs.Flatten(err, errs.Manifest)
		if !l.Has(errs.Permission) {
			t.Errorf("%s: want E_PERMISSION, got %v", name, err)
			continue
		}
		hints := ""
		for _, e := range l {
			hints += e.Hint + "\n"
		}
		if name == "nothing" && (!strings.Contains(hints, "--grant network="+hostOf(ts)) || !strings.Contains(hints, "--grant remoteData=127.0.0.1")) {
			t.Errorf("the hint should name the exact grants: %q", hints)
		}
	}
	// the adapter itself enforces the grants too (enforce or refuse)
	m, err := manifest.Load(filepath.Join(dir, "OPENFLANGE.md"), manifest.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	err = httppipe.New().Check(context.Background(), &adapter.Node{ID: "n", Manifest: m})
	if e := errs.As(err, ""); e.Code != errs.Permission || !strings.Contains(e.Hint, "--grant network="+hostOf(ts)+" --grant remoteData=127.0.0.1") {
		t.Errorf("adapter check: %v (%s)", err, e.Hint)
	}
}

func TestTransportSecurityRules(t *testing.T) {
	eng := openflange.New()
	trusted := openflange.CompileOptions{Trusted: true}
	for _, url := range []string{"http://pipes.example.com/v1", "http://10.0.0.5:8080", "ftp://pipes.example.com"} {
		_, err := eng.Compile(context.Background(), remotePipe(t, url, ""), trusted)
		if l := errs.Flatten(err, errs.Runtime); len(l) == 0 || (!l.Has(errs.Permission) && !l.Has(errs.Manifest)) {
			t.Errorf("%s: plain HTTP to a non-loopback host must be refused before anything is sent, got %v", url, err)
		}
	}
	// https and loopback http compile (nothing is contacted at compile time)
	for _, url := range []string{"https://pipes.example.com/v1", "http://127.0.0.1:9", "http://localhost:9/base"} {
		if _, err := eng.Compile(context.Background(), remotePipe(t, url, ""), trusted); err != nil {
			t.Errorf("%s: %v", url, err)
		}
	}
	// a public name that resolves to nothing reachable fails the node, not the process
	res := run(t, context.Background(), eng, remotePipe(t, "http://127.0.0.1:9", ""), trusted, records(sample...), false)
	if e := errs.As(res.err, ""); res.rep.State != runner.Failed || e.Node != "validate-email-remote" {
		t.Errorf("unreachable server: %s %v", res.rep.State, res.err)
	}
}

func TestRemoteFailureIsAStructuredNodeError(t *testing.T) {
	srv, ts := serve(t, httpserver.Config{})
	eng := openflange.New()
	in := records(`{"email":"a@b"}`, `{"fail":true}`, `{"email":"late@b"}`)
	res := run(t, context.Background(), eng, remotePipe(t, ts.URL, ""), openflange.CompileOptions{Grants: grantsFor(ts)}, in, false)
	e := errs.As(res.err, "")
	if res.rep.State != runner.Failed || e.Code != errs.Runtime || e.Node != "validate-email-remote" || !strings.Contains(e.Message, "lookup table is not sorted") ||
		!strings.Contains(e.Message, "validate-email on "+hostOf(ts)) || e.Port != "lookup" || e.Details["sessionState"] != "failed" {
		t.Errorf("state %s error %+v", res.rep.State, e)
	}
	if srv.Sessions() != 0 {
		t.Errorf("the remote session is still open: %d", srv.Sessions())
	}
}

func TestParameterErrorsComeBackWithTheirCode(t *testing.T) {
	_, ts := serve(t, httpserver.Config{})
	eng := openflange.New()
	// the local contract is looser than the remote one: the server refuses the value
	dir := remotePipe(t, ts.URL, "inputs:\n  records: {kind: records}\noutputs:\n  valid: {kind: records}\n  rejected: {kind: records}\nparameters:\n  strict: {type: string, default: \"yes\"}\n")
	plan, err := eng.Compile(context.Background(), dir, openflange.CompileOptions{Grants: grantsFor(ts)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"records": records(sample...)}, DiscardUnbound: true})
	if e := errs.As(err, ""); e.Code != errs.Param || !strings.Contains(e.Message, "strict") || !strings.Contains(e.Message, "HTTP 400") {
		t.Errorf("error = %+v", e)
	}
}

func TestContractMismatchIsProtocolError(t *testing.T) {
	_, ts := serve(t, httpserver.Config{})
	eng := openflange.New()
	for name, front := range map[string]string{
		"port missing remotely":    "inputs:\n  records: {kind: records}\noutputs:\n  valid: {kind: records}\n  rejected: {kind: records}\n  audit: {kind: records}\n",
		"different kind":           "inputs:\n  records: {kind: text}\noutputs:\n  valid: {kind: records}\n  rejected: {kind: records}\n",
		"remote requires an input": "outputs:\n  valid: {kind: records}\n  rejected: {kind: records}\n",
	} {
		plan, err := eng.Compile(context.Background(), remotePipe(t, ts.URL, front), openflange.CompileOptions{Grants: grantsFor(ts)})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		ins := map[string]stream.Reader{}
		if plan.Input("records") != nil {
			ins["records"] = records(sample...)
		}
		_, err = eng.Run(context.Background(), plan, runner.Options{Inputs: ins, DiscardUnbound: true})
		if e := errs.As(err, ""); e.Code != errs.Protocol || !strings.Contains(e.Message, "does not satisfy the local contract") {
			t.Errorf("%s: %+v", name, e)
		}
	}
	// a required remote output that the local contract makes optional is
	// still listed and drained, so the session completes
	dir := remotePipe(t, ts.URL, "inputs:\n  records: {kind: records}\noutputs:\n  valid: {kind: records}\n  rejected: {kind: records, required: false}\n")
	plan, err := eng.Compile(context.Background(), dir, openflange.CompileOptions{Grants: grantsFor(ts), DisabledOutputs: []string{"rejected"}})
	if err != nil {
		t.Fatal(err)
	}
	valid := &stream.Collector{}
	if _, err := eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"records": records(sample...)}, Outputs: map[string]stream.Writer{"valid": valid}}); err != nil || len(valid.Items()) != 2 {
		t.Errorf("drained required output: %v %v", err, valid.Strings())
	}
}

func TestCancellationDeletesTheSession(t *testing.T) {
	srv, ts := serve(t, httpserver.Config{})
	eng := openflange.New()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan struct{})
	var once sync.Once
	n := 0
	endless := stream.ReaderFunc(func(ctx context.Context) (stream.Batch, error) {
		n++
		if n > 3 {
			<-ctx.Done()
			return stream.Batch{}, ctx.Err()
		}
		return stream.BatchOf(stream.Raw([]byte(`{"email":"a@b"}`))), nil
	})
	plan, err := eng.Compile(ctx, remotePipe(t, ts.URL, ""), openflange.CompileOptions{Grants: grantsFor(ts), DisconnectedInputs: []string{"lookup"}, DisabledOutputs: []string{"stats"}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan *runner.Report, 1)
	go func() {
		rep, _ := eng.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"records": endless}, Outputs: map[string]stream.Writer{
			"valid":    stream.WriterFunc(func(context.Context, stream.Batch) error { once.Do(func() { close(first) }); return nil }),
			"rejected": stream.Discard}})
		done <- rep
	}()
	select {
	case <-first: // output arrived while the input is still open
	case <-time.After(20 * time.Second):
		t.Fatal("no output before input EOF")
	}
	if srv.Sessions() != 1 {
		t.Fatalf("open sessions = %d", srv.Sessions())
	}
	cancel()
	select {
	case rep := <-done:
		if rep.State != runner.Cancelled {
			t.Errorf("state = %s", rep.State)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the run did not end after cancellation")
	}
	if srv.Sessions() != 0 { // Run returns only after the DELETE was answered
		t.Errorf("the remote session was not cancelled: %d open", srv.Sessions())
	}
}

func TestDownstreamClosingEarlyCancelsTheSession(t *testing.T) {
	srv, ts := serve(t, httpserver.Config{})
	dir := remotePipe(t, ts.URL, "outputs:\n  out: {kind: records}\nparameters:\n  count: {type: integer, default: 3}\n  delayMs: {type: integer, default: 0}\n")
	// the remote pipe id is `counter`
	p := filepath.Join(dir, "OPENFLANGE.md")
	raw, _ := os.ReadFile(p)
	if err := os.WriteFile(p, bytes.Replace(raw, []byte("pipe: validate-email"), []byte("pipe: counter"), 1), 0o644); err != nil {
		t.Fatal(err)
	}
	pl := "spec: openflange.org/pipeline/v0.1\nnodes:\n  count:\n    pipe: ./remote\n    parameters: {count: 100000000}\n  head:\n    pipe: std:limit\n    inputs: {in: {from: count.outputs.out}}\n    parameters: {count: 5}\noutputs:\n  out: {from: head.outputs.out}\n"
	root := t.TempDir()
	if err := os.Rename(dir, filepath.Join(root, "remote")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "pipeline.yaml"), []byte(pl), 0o644); err != nil {
		t.Fatal(err)
	}
	eng := openflange.New()
	plan, err := eng.Compile(context.Background(), filepath.Join(root, "pipeline.yaml"), openflange.CompileOptions{Grants: grantsFor(ts)})
	if err != nil {
		t.Fatal(err)
	}
	out := &stream.Collector{}
	rep, err := eng.Run(context.Background(), plan, runner.Options{Outputs: map[string]stream.Writer{"out": out}})
	if err != nil || rep.State != runner.Completed || len(out.Items()) != 5 {
		t.Fatalf("state %s err %v items %d", rep.State, err, len(out.Items()))
	}
	if srv.Sessions() != 0 {
		t.Errorf("the endless remote source keeps running: %d sessions open", srv.Sessions())
	}
}

func TestCredentialsComeFromASecret(t *testing.T) {
	_, ts := serve(t, httpserver.Config{Token: "s3cr3t-deployment-token"})
	eng := openflange.New()
	withSecret := "inputs:\n  records: {kind: records}\n  lookup: {kind: records, required: false}\noutputs:\n  valid: {kind: records}\n  rejected: {kind: records}\n  stats: {kind: records, required: false}\npermissions:\n  secrets: [PIPES_TOKEN]\n"
	g := grantsFor(ts)
	g.Secrets = []string{"PIPES_TOKEN"}
	secrets := func(name string) (string, bool) {
		if name == "PIPES_TOKEN" {
			return "s3cr3t-deployment-token", true
		}
		return "", false
	}
	res := run(t, context.Background(), eng, remotePipe(t, ts.URL, withSecret), openflange.CompileOptions{Grants: g, Secrets: secrets}, records(sample...), false)
	if res.err != nil || len(res.valid) != 2 {
		t.Fatalf("with the secret: %v %v", res.err, res.valid)
	}
	rep, _ := json.Marshal(res.rep)
	if bytes.Contains(rep, []byte("s3cr3t")) {
		t.Error("the credential leaked into the run report")
	}
	// a wrong value: E_PERMISSION, and the value is not echoed
	res = run(t, context.Background(), eng, remotePipe(t, ts.URL, withSecret), openflange.CompileOptions{Grants: g,
		Secrets: func(string) (string, bool) { return "wrong-value-xyz", true }}, records(sample...), false)
	if e := errs.As(res.err, ""); e.Code != errs.Permission || strings.Contains(e.Error()+e.Hint, "wrong-value-xyz") {
		t.Errorf("wrong secret: %+v", e)
	}
	// no credential at all: the hint says how to supply one
	res = run(t, context.Background(), eng, remotePipe(t, ts.URL, ""), openflange.CompileOptions{Grants: grantsFor(ts)}, records(sample...), false)
	if e := errs.As(res.err, ""); e.Code != errs.Permission || !strings.Contains(e.Hint, "--credential "+hostOf(ts)) {
		t.Errorf("no credential: %+v", e)
	}
	// Adapter.Credentials supplies the token for pipes that declare no secret
	eng.Registry.Register(&httppipe.Adapter{Credentials: func(hp string) (string, bool) {
		if hp == hostOf(ts) {
			return "s3cr3t-deployment-token", true
		}
		return "", false
	}})
	res = run(t, context.Background(), eng, remotePipe(t, ts.URL, ""), openflange.CompileOptions{Grants: grantsFor(ts)}, records(sample...), false)
	if res.err != nil || len(res.valid) != 2 {
		t.Errorf("with Adapter.Credentials: %v", res.err)
	}
	// more than one secret is ambiguous
	_, err := eng.Compile(context.Background(), remotePipe(t, ts.URL, strings.Replace(withSecret, "[PIPES_TOKEN]", "[A_TOKEN, B_TOKEN]", 1)), openflange.CompileOptions{Trusted: true, ValidateOnly: true})
	if !errs.Flatten(err, errs.Runtime).Has(errs.Unsupported) {
		t.Errorf("two secrets: %v", err)
	}
}

// fake is a scriptable server for protocol violations.
type fake struct {
	t          *testing.T
	definition string
	open       func(w http.ResponseWriter)
	output     func(w http.ResponseWriter, port string)
	status     string
	deleted    atomic.Int32
	seenAuth   sync.Map // path → Authorization
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.seenAuth.Store(r.Method+" "+r.URL.Path, r.Header.Get("Authorization"))
	switch {
	case r.URL.Path == "/pipes/validate-email":
		io.WriteString(w, f.definition)
	case r.URL.Path == "/pipes/validate-email/sessions":
		io.Copy(io.Discard, r.Body)
		f.open(w)
	case strings.HasPrefix(r.URL.Path, "/sessions/s1/inputs/"):
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(204)
	case strings.HasPrefix(r.URL.Path, "/sessions/s1/outputs/"):
		f.output(w, strings.TrimPrefix(r.URL.Path, "/sessions/s1/outputs/"))
	case r.URL.Path == "/sessions/s1" && r.Method == "DELETE":
		f.deleted.Add(1)
		w.WriteHeader(204)
	case r.URL.Path == "/sessions/s1":
		io.WriteString(w, f.status)
	default:
		w.WriteHeader(404)
	}
}

const fakeDefinition = `{"spec":"openflange.org/pipe/v0.1","id":"validate-email","version":"0.1.0",
 "inputs":{"records":{"kind":"records"}},"outputs":{"valid":{"kind":"records"},"rejected":{"kind":"records"}},
 "implementation":{"type":"builtin","name":"builtin:x/validate-email"},"revision":"r1"}`

const twoPorts = "inputs:\n  records: {kind: records}\noutputs:\n  valid: {kind: records}\n  rejected: {kind: records}\n"

func TestProtocolViolationsByTheServer(t *testing.T) {
	okOpen := func(w http.ResponseWriter) {
		w.WriteHeader(201)
		io.WriteString(w, `{"sessionId":"s1","sessionToken":"tok","expiresAt":"2026-12-03T10:16:00Z"}`)
	}
	okOutput := func(w http.ResponseWriter, port string) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		io.WriteString(w, "{\"port\":\""+port+"\"}\n")
	}
	cases := []struct {
		name   string
		mod    func(f *fake)
		code   errs.Code
		msg    string
		delete bool
	}{
		{"well-behaved", func(f *fake) {}, "", "", false},
		{"definition is not JSON", func(f *fake) { f.definition = "<html>" }, errs.Protocol, "JSON definition", false},
		{"definition of another pipe", func(f *fake) {
			f.definition = strings.Replace(fakeDefinition, `"id":"validate-email"`, `"id":"other"`, 1)
		}, errs.Protocol, `id "other"`, false},
		{"definition is not a manifest", func(f *fake) { f.definition = `{"id":"validate-email"}` }, errs.Protocol, "invalid definition", false},
		{"session response without id", func(f *fake) { f.open = func(w http.ResponseWriter) { w.WriteHeader(201); io.WriteString(w, `{}`) } }, errs.Protocol, "sessionId", false},
		{"session id that is not URL-safe", func(f *fake) {
			f.open = func(w http.ResponseWriter) {
				w.WriteHeader(201)
				io.WriteString(w, `{"sessionId":"../../admin?x=1","expiresAt":"2026-12-03T10:16:00Z"}`)
			}
		}, errs.Protocol, "sessionId", false},
		{"negotiates a type that was not offered", func(f *fake) {
			f.open = func(w http.ResponseWriter) {
				w.WriteHeader(201)
				io.WriteString(w, `{"sessionId":"s1","expiresAt":"2026-12-03T10:16:00Z","formats":{"outputs":{"valid":"text/csv"}}}`)
			}
		}, errs.Protocol, "not offered", true},
		{"capacity", func(f *fake) {
			f.open = func(w http.ResponseWriter) {
				w.WriteHeader(429)
				io.WriteString(w, `{"code":"E_RESOURCE","message":"too many sessions"}`)
			}
		}, errs.Resource, "too many sessions", false},
		{"output with the wrong content type", func(f *fake) {
			f.output = func(w http.ResponseWriter, port string) {
				w.Header().Set("Content-Type", "text/html")
				io.WriteString(w, "<html>")
			}
		}, errs.Protocol, "instead of the negotiated", true},
		{"output that is not NDJSON", func(f *fake) {
			f.output = func(w http.ResponseWriter, port string) {
				w.Header().Set("Content-Type", "application/x-ndjson")
				io.WriteString(w, "not json\n")
			}
		}, errs.Format, "NDJSON line 1", true},
		{"output cut off, status completed", func(f *fake) {
			f.output = func(w http.ResponseWriter, port string) {
				w.Header().Set("Content-Type", "application/x-ndjson")
				w.Header().Set("Content-Length", "1000")
				io.WriteString(w, "{\"port\":1}\n")
				w.(http.Flusher).Flush()
				panic(http.ErrAbortHandler)
			}
		}, errs.Protocol, "cut off", true},
		{"clean streams, status failed", func(f *fake) {
			f.status = `{"sessionId":"s1","state":"failed","error":{"code":"E_RUNTIME","message":"boom at the very end"}}`
		}, errs.Runtime, "boom at the very end", false},
		{"clean streams, status cancelled", func(f *fake) { f.status = `{"sessionId":"s1","state":"cancelled"}` }, errs.Cancelled, "cancelled", false},
		{"impossible state", func(f *fake) { f.status = `{"sessionId":"s1","state":"exploded"}` }, errs.Protocol, "impossible session state", true},
		{"malformed status", func(f *fake) { f.status = `[]` }, errs.Protocol, "malformed session status", true},
		{"error code that is not a code", func(f *fake) {
			f.status = `{"sessionId":"s1","state":"failed","error":{"code":"<script>","message":"x"}}`
		}, errs.Runtime, "failed: x", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := &fake{t: t, definition: fakeDefinition, open: okOpen, output: okOutput, status: `{"sessionId":"s1","state":"completed"}`}
			c.mod(f)
			ts := httptest.NewServer(f)
			defer ts.Close()
			eng := openflange.New()
			plan, err := eng.Compile(context.Background(), remotePipe(t, ts.URL, twoPorts), openflange.CompileOptions{Grants: grantsFor(ts)})
			if err != nil {
				t.Fatal(err)
			}
			valid := &stream.Collector{}
			rep, err := eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"records": records(sample...)},
				Outputs: map[string]stream.Writer{"valid": valid, "rejected": stream.Discard}})
			if c.code == "" {
				if err != nil || rep.State != runner.Completed || strings.Join(valid.Strings(), "") != `{"port":"valid"}` {
					t.Fatalf("state %s err %v out %v", rep.State, err, valid.Strings())
				}
				// the session token, not the (absent) deployment token, authorises session requests
				if a, _ := f.seenAuth.Load("GET /sessions/s1/outputs/valid"); a != "Bearer tok" {
					t.Errorf("session requests carried %q", a)
				}
				if a, _ := f.seenAuth.Load("GET /pipes/validate-email"); a != "" {
					t.Errorf("discovery carried %q", a)
				}
				return
			}
			e := errs.As(err, "")
			if rep.State != runner.Failed || e.Code != c.code || !strings.Contains(e.Message, c.msg) {
				t.Errorf("state %s, error %+v; want %s containing %q", rep.State, e, c.code, c.msg)
			}
			if got := f.deleted.Load() > 0; got != c.delete {
				t.Errorf("DELETE sent = %v, want %v", got, c.delete)
			}
		})
	}
}

// A redirect is never followed on a request that carries a credential or a
// stream, so a token cannot be carried to another origin.
func TestRedirectsAreNotFollowed(t *testing.T) {
	var leaked atomic.Value
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Store(r.Header.Get("Authorization") + "|" + r.URL.Path)
		io.WriteString(w, fakeDefinition)
	}))
	defer other.Close()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer ts.Close()
	eng := openflange.New()
	eng.Registry.Register(&httppipe.Adapter{Credentials: func(string) (string, bool) { return "the-token", true }})
	g := grantsFor(ts)
	g.Network = append(g.Network, strings.TrimPrefix(other.URL, "http://")) // even when the other origin is granted
	plan, err := eng.Compile(context.Background(), remotePipe(t, ts.URL, twoPorts), openflange.CompileOptions{Grants: g})
	if err != nil {
		t.Fatal(err)
	}
	_, err = eng.Run(context.Background(), plan, runner.Options{Inputs: map[string]stream.Reader{"records": records(sample...)}, DiscardUnbound: true})
	if e := errs.As(err, ""); e.Code != errs.Permission && e.Code != errs.Protocol {
		t.Errorf("redirect: %+v", e)
	}
	if v := leaked.Load(); v != nil {
		t.Errorf("the request was replayed against another origin: %v", v)
	}
}

func TestURLReferenceAndLock(t *testing.T) {
	_, ts := serve(t, httpserver.Config{BasePath: "/v1"})
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ref := ts.URL + "/v1/pipes/validate-email"
	pl := fmt.Sprintf("spec: openflange.org/pipeline/v0.1\nnodes:\n  check:\n    pipe: %s\n    inputs: {records: {from: inputs.records}}\n    outputs: {rejected: {discard: true}}\n    grants: {network: [%q], remoteData: [\"127.0.0.1\"]}\noutputs:\n  valid: {from: check.outputs.valid}\n", ref, hostOf(ts))
	file := filepath.Join(root, "pipeline.yaml")
	if err := os.WriteFile(file, []byte(pl), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	eng := openflange.New()
	var warnings []string
	r := &resolve.Resolver{Registry: eng.Registry, Root: root, AllowNetwork: true, Warn: func(m string) { warnings = append(warnings, m) }}
	eng.Resolver = r
	runIt := func() ([]string, error) {
		plan, err := eng.Compile(ctx, file, openflange.CompileOptions{})
		if err != nil {
			return nil, err
		}
		n := plan.Node("check")
		if n.Location != adapter.RemoteHTTP || n.Resolved != ref || n.Version != "0.1.0" {
			t.Errorf("plan node: %+v", n)
		}
		out := &stream.Collector{}
		_, err = eng.Run(ctx, plan, runner.Options{Inputs: map[string]stream.Reader{"records": records(sample...)}, Outputs: map[string]stream.Writer{"valid": out}})
		return out.Strings(), err
	}
	out, err := runIt()
	if err != nil || len(out) != 2 {
		t.Fatalf("run by URL reference: %v %v", err, out)
	}
	// lock: integrity over the served definition body, revision recorded
	lock, err := r.LockAll(ctx, []string{file})
	if err != nil {
		t.Fatal(err)
	}
	dep := lock.Dependencies[ref]
	resp, err := http.Get(ref)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if dep == nil || dep.Resolved != ref || dep.Version != "0.1.0" || len(dep.Revision) != 12 || dep.Integrity != resolve.BytesIntegrity(body) {
		t.Fatalf("lock entry: %+v", dep)
	}
	lock.Path = filepath.Join(root, resolve.LockFileName)
	if err := lock.Save(); err != nil {
		t.Fatal(err)
	}
	// a locked run fetches the definition (a remote pipe needs its server
	// anyway) and verifies it
	locked := &resolve.Resolver{Registry: eng.Registry, Root: root, Lock: lock, Locked: true}
	eng.Resolver = locked
	if err := locked.Verify(ctx, []string{file}); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if out, err := runIt(); err != nil || len(out) != 2 {
		t.Fatalf("locked run: %v %v", err, out)
	}
	// offline means offline
	off := &resolve.Resolver{Registry: eng.Registry, Root: root, Lock: lock, Locked: true, Offline: true}
	if _, err := off.Resolve(ctx, ref, root); errs.CodeOf(err) != errs.Unsupported {
		t.Errorf("offline: %v", err)
	}
	// a changed definition is E_LOCK; a changed revision alone is a warning
	tampered := *dep
	tampered.Integrity = "sha256-" + strings.Repeat("0", 64)
	lock.Dependencies[ref] = &tampered
	bad := &resolve.Resolver{Registry: eng.Registry, Root: root, Lock: lock, Locked: true}
	if _, err := bad.Resolve(ctx, ref, root); errs.CodeOf(err) != errs.Lock {
		t.Errorf("changed definition: %v", err)
	}
	redeployed := *dep
	redeployed.Revision = "0ld0ld0ld0ld"
	lock.Dependencies[ref] = &redeployed
	var warned []string
	warn := &resolve.Resolver{Registry: eng.Registry, Root: root, Lock: lock, Locked: true, Warn: func(m string) { warned = append(warned, m) }}
	if _, err := warn.Resolve(ctx, ref, root); err != nil || len(warned) != 1 || !strings.Contains(warned[0], "revision") {
		t.Errorf("changed revision: %v %v", err, warned)
	}
	// without the grants the node is refused, with the exact flags in the hint
	noGrants := strings.Replace(pl, fmt.Sprintf("    grants: {network: [%q], remoteData: [\"127.0.0.1\"]}\n", hostOf(ts)), "", 1)
	if err := os.WriteFile(file, []byte(noGrants), 0o644); err != nil {
		t.Fatal(err)
	}
	eng.Resolver = &resolve.Resolver{Registry: eng.Registry, Root: root, AllowNetwork: true}
	_, err = eng.Compile(ctx, file, openflange.CompileOptions{})
	l := errs.Flatten(err, errs.Runtime)
	if !l.Has(errs.Permission) || !strings.Contains(l[0].Hint, "--grant network="+hostOf(ts)) || !strings.Contains(l[0].Hint, "--grant remoteData=127.0.0.1") {
		t.Errorf("missing grants: %v (hint %q)", err, l[0].Hint)
	}
	_ = pipeline.FileName
}

func TestURLReferenceWithCredential(t *testing.T) {
	_, ts := serve(t, httpserver.Config{Token: "deploy-token"})
	ref := ts.URL + "/pipes/counter"
	eng := openflange.New()
	root := t.TempDir()
	r := &resolve.Resolver{Registry: eng.Registry, Root: root, AllowNetwork: true}
	if _, err := r.Resolve(context.Background(), ref, root); errs.CodeOf(err) != errs.Permission || !strings.Contains(errs.As(err, "").Hint, "--credential "+hostOf(ts)+"=") {
		t.Errorf("without a credential: %v", err)
	}
	creds := func(hp string) (string, bool) { return "deploy-token", hp == hostOf(ts) }
	r = &resolve.Resolver{Registry: eng.Registry, Root: root, AllowNetwork: true, Credentials: creds}
	eng.Resolver = r
	eng.Registry.Register(&httppipe.Adapter{Credentials: creds})
	plan, err := eng.Compile(context.Background(), ref, openflange.CompileOptions{Grants: grantsFor(ts), Params: map[string]any{"count": int64(4)}})
	if err != nil {
		t.Fatal(err)
	}
	out := &stream.Collector{}
	if _, err := eng.Run(context.Background(), plan, runner.Options{Outputs: map[string]stream.Writer{"out": out}}); err != nil || len(out.Items()) != 4 {
		t.Errorf("run: %v %v", err, out.Strings())
	}
}
