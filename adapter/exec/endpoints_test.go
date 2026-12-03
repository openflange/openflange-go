package exec_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	osexec "os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/exec"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

// ---- the helper executable (this test binary with HELPER_MODE set) ---------

type helperConfig struct {
	Inputs  map[string]exec.PortConfig `json:"inputs"`
	Outputs map[string]exec.PortConfig `json:"outputs"`
	Token   string                     `json:"token"`
}

func helperMain(mode string) int {
	raw, err := os.ReadFile(os.Getenv("OPENFLANGE_CONFIG"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper: cannot read config:", err)
		return 2
	}
	var cfg helperConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		fmt.Fprintln(os.Stderr, "helper: bad config:", err)
		return 2
	}
	do := func(method, url, token string, body io.Reader, hdr map[string]string) (*http.Response, error) {
		req, _ := http.NewRequest(method, url, body)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for k, v := range hdr {
			if k == "Host" {
				req.Host = v
			} else {
				req.Header.Set(k, v)
			}
		}
		return http.DefaultClient.Do(req)
	}
	ndjson := map[string]string{"Content-Type": "application/x-ndjson"}
	stdout := bufio.NewWriter(os.Stdout)
	defer stdout.Flush()
	switch mode {
	case "validate":
		// records on stdin; optional lookup (GET) lists blocked ids; valid on
		// stdout; rejected POSTed; optional stats POSTed at the end
		blocked := map[string]bool{}
		var lookupDone sync.WaitGroup
		if p := cfg.Inputs["lookup"]; p.Enabled {
			lookupDone.Add(1)
			go func() {
				defer lookupDone.Done()
				resp, err := do("GET", p.URL, cfg.Token, nil, nil)
				if err != nil || resp.StatusCode != 200 {
					fmt.Fprintln(os.Stderr, "helper: lookup GET failed")
					os.Exit(3)
				}
				defer resp.Body.Close()
				sc := bufio.NewScanner(resp.Body)
				for sc.Scan() {
					blocked[sc.Text()] = true
				}
			}()
		}
		lookupDone.Wait()
		pr, pw := io.Pipe()
		posted := make(chan int, 1)
		go func() {
			resp, err := do("POST", cfg.Outputs["rejected"].URL, cfg.Token, pr, ndjson)
			if err != nil {
				posted <- -1
				return
			}
			resp.Body.Close()
			posted <- resp.StatusCode
		}()
		rej := bufio.NewWriter(pw)
		sc := bufio.NewScanner(os.Stdin)
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		nValid, nRejected := 0, 0
		for sc.Scan() {
			line := sc.Text()
			var rec struct {
				ID    json.Number `json:"id"`
				Email string      `json:"email"`
			}
			_ = json.Unmarshal([]byte(line), &rec)
			if strings.Contains(rec.Email, "@") && !blocked[rec.ID.String()] {
				fmt.Fprintln(stdout, line)
				nValid++
			} else {
				fmt.Fprintln(rej, line)
				nRejected++
			}
		}
		stdout.Flush()
		rej.Flush()
		pw.Close()
		if code := <-posted; code != 204 {
			fmt.Fprintln(os.Stderr, "helper: rejected POST returned", code)
			return 3
		}
		if p := cfg.Outputs["stats"]; p.Enabled {
			body := fmt.Sprintf("{\"valid\":%d,\"rejected\":%d}\n", nValid, nRejected)
			resp, err := do("POST", p.URL, cfg.Token, strings.NewReader(body), ndjson)
			if err != nil || resp.StatusCode != 204 {
				fmt.Fprintln(os.Stderr, "helper: stats POST failed")
				return 3
			}
			resp.Body.Close()
		}
		return 0
	case "noattach": // exits 0 without touching any endpoint
		_, _ = io.Copy(io.Discard, os.Stdin)
		return 0
	case "crash": // starts an output, writes part of it, exits non-zero
		pr, pw := io.Pipe()
		go func() { _, _ = do("POST", cfg.Outputs["rejected"].URL, cfg.Token, pr, ndjson) }()
		fmt.Fprintln(pw, `{"partial":true}`)
		time.Sleep(200 * time.Millisecond)
		fmt.Fprintln(os.Stderr, "helper: giving up")
		return 7
	case "cutoff": // a chunked POST whose connection is closed before the final chunk, then exit 0
		u := strings.TrimPrefix(cfg.Outputs["rejected"].URL, "http://")
		host, path, _ := strings.Cut(u, "/")
		c, err := net.Dial("tcp", host)
		if err != nil {
			return 3
		}
		fmt.Fprintf(c, "POST /%s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n", path, host, cfg.Token)
		fmt.Fprintf(c, "11\r\n{\"partial\":true}\n\r\n")
		time.Sleep(200 * time.Millisecond)
		c.Close()
		_, _ = io.Copy(io.Discard, os.Stdin)
		return 0
	case "probe": // exercises the status codes and reports them on stdout
		report := func(name string, resp *http.Response, err error) {
			code := -1
			body := ""
			if err == nil {
				code = resp.StatusCode
				b, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				var e struct {
					Code string `json:"code"`
				}
				_ = json.Unmarshal(b, &e)
				body = e.Code
			}
			rec, _ := json.Marshal(map[string]any{"probe": name, "status": code, "code": body})
			fmt.Fprintln(stdout, string(rec))
		}
		in, out := cfg.Inputs["lookup"].URL, cfg.Outputs["rejected"].URL
		base := in[:strings.Index(in, "/inputs/")]
		r, err := do("GET", in, "", nil, nil)
		report("no token", r, err)
		r, err = do("GET", in, "wrong-token", nil, nil)
		report("wrong token", r, err)
		r, err = do("GET", in+"?token="+cfg.Token, "", nil, nil)
		report("token in query", r, err)
		r, err = do("GET", base+"/inputs/nope", cfg.Token, nil, nil)
		report("unknown port", r, err)
		r, err = do("POST", base+"/outputs/stats", cfg.Token, strings.NewReader(""), ndjson)
		report("disabled port", r, err)
		r, err = do("GET", base+"/", cfg.Token, nil, nil)
		report("unknown path", r, err)
		r, err = do("POST", in, cfg.Token, strings.NewReader(""), ndjson)
		report("POST to an input", r, err)
		r, err = do("GET", out, cfg.Token, nil, nil)
		report("GET of an output", r, err)
		r, err = do("POST", out, cfg.Token, strings.NewReader("{}\n"), map[string]string{"Content-Type": "text/csv"})
		report("wrong content type", r, err)
		r, err = do("GET", in, cfg.Token, nil, map[string]string{"Host": "attacker.example:80"})
		report("foreign Host", r, err)
		// the rejections above did not use up the single attachment
		r, err = do("GET", in, cfg.Token, nil, nil)
		report("first input attachment", r, err)
		r, err = do("GET", in, cfg.Token, nil, nil)
		report("second input attachment", r, err)
		r, err = do("POST", out, cfg.Token, strings.NewReader("{\"n\":1}\n"), ndjson)
		report("first output attachment", r, err)
		r, err = do("POST", out, cfg.Token, strings.NewReader("{\"n\":2}\n"), ndjson)
		report("second output attachment", r, err)
		// where the token is visible to this process
		st, _ := os.Stat(os.Getenv("OPENFLANGE_CONFIG"))
		leak := strings.Contains(strings.Join(os.Args, " "), cfg.Token)
		for _, kv := range os.Environ() {
			leak = leak || strings.Contains(kv, cfg.Token)
		}
		rec, _ := json.Marshal(map[string]any{"token": cfg.Token, "configMode": st.Mode().Perm().String(), "inArgvOrEnv": leak})
		fmt.Fprintln(stdout, string(rec))
		return 0
	case "hang": // attaches an input and an output and never finishes
		go func() {
			resp, err := do("GET", cfg.Inputs["lookup"].URL, cfg.Token, nil, nil)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
			}
		}()
		pr, pw := io.Pipe()
		go func() { _, _ = do("POST", cfg.Outputs["rejected"].URL, cfg.Token, pr, ndjson) }()
		fmt.Fprintln(pw, `{"started":true}`)
		fmt.Fprintln(stdout, `{"started":true}`)
		stdout.Flush()
		select {}
	case "flood": // writes `rejected` as fast as it can; `valid` (stdout) gets one record at the end
		pr, pw := io.Pipe()
		posted := make(chan int, 1)
		go func() {
			resp, err := do("POST", cfg.Outputs["rejected"].URL, cfg.Token, pr, ndjson)
			if err != nil {
				posted <- -1
				return
			}
			posted <- resp.StatusCode
		}()
		w := bufio.NewWriterSize(pw, 64<<10)
		pad := strings.Repeat("x", 200)
		for i := 0; i < 200_000; i++ {
			fmt.Fprintf(w, "{\"n\":%d,\"pad\":\"%s\"}\n", i, pad)
		}
		w.Flush()
		pw.Close()
		if code := <-posted; code != 204 {
			return 3
		}
		fmt.Fprintln(stdout, `{"done":true}`)
		return 0
	}
	fmt.Fprintln(os.Stderr, "helper: unknown mode", mode)
	return 2
}

// ---- tests -----------------------------------------------------------------

const validateFront = `id: validate-email
inputs:
  records: {kind: records}
  lookup: {kind: records, required: false}
outputs:
  valid: {kind: records}
  rejected: {kind: records}
  stats: {kind: records, required: false}
implementation:
  type: executable
  command: [%q]
  stdin: records
  stdout: valid
  env: {HELPER_MODE: %s}
permissions: {subprocess: true}
`

func helperPipe(t *testing.T, mode string) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return pipeDir(t, fmt.Sprintf(validateFront, self, mode), map[string]string{})
}

type multiResult struct {
	valid, rejected, stats *stream.Collector
	rep                    *runner.Report
	err                    error
	diags                  []adapter.Diagnostic
}

type multiOpts struct {
	lookup   stream.Reader // nil = disconnected
	stats    bool
	rejected stream.Writer
	ctx      context.Context
	capacity int
}

func runMulti(t *testing.T, dir string, records stream.Reader, o multiOpts) multiResult {
	t.Helper()
	po := pipeline.Options{Trusted: true}
	if o.lookup == nil {
		po.DisconnectedInputs = []string{"lookup"}
	}
	if !o.stats {
		po.DisabledOutputs = []string{"stats"}
	}
	plan, err := compile(t, exec.New(), dir, po)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res := multiResult{valid: &stream.Collector{}, rejected: &stream.Collector{}, stats: &stream.Collector{}}
	ins := map[string]stream.Reader{"records": records}
	if o.lookup != nil {
		ins["lookup"] = o.lookup
	}
	outs := map[string]stream.Writer{"valid": res.valid, "rejected": res.rejected}
	if o.rejected != nil {
		outs["rejected"] = o.rejected
	}
	if o.stats {
		outs["stats"] = res.stats
	}
	ctx := o.ctx
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
	}
	var mu sync.Mutex
	res.rep, res.err = runner.Run(ctx, plan, runner.Options{Inputs: ins, Outputs: outs, PipeCapacity: o.capacity,
		Diagnostics: func(d adapter.Diagnostic) { mu.Lock(); res.diags = append(res.diags, d); mu.Unlock() }})
	return res
}

func emails() stream.Reader {
	return stream.FromItems(
		stream.Raw([]byte(`{"id":1,"email":"alice@example.com"}`)),
		stream.Raw([]byte(`{"id":2,"email":"not-an-address"}`)),
		stream.Raw([]byte(`{"id":3,"email":"carol@example.com"}`)),
		stream.Raw([]byte(`{"id":4,"email":"dave@example.com"}`)))
}

func TestMultiPortGoHelper(t *testing.T) {
	dir := helperPipe(t, "validate")
	t.Run("required ports only; optional ports disabled need no endpoint", func(t *testing.T) {
		res := runMulti(t, dir, emails(), multiOpts{})
		if res.err != nil {
			t.Fatal(res.err)
		}
		if got := strings.Join(res.valid.Strings(), "|"); got != `{"id":1,"email":"alice@example.com"}|{"id":3,"email":"carol@example.com"}|{"id":4,"email":"dave@example.com"}` {
			t.Errorf("valid = %s", got)
		}
		if got := strings.Join(res.rejected.Strings(), "|"); got != `{"id":2,"email":"not-an-address"}` {
			t.Errorf("rejected = %s", got)
		}
		n := res.rep.Nodes["validate-email"]
		if n.Ports.Outputs["rejected"].Records != 1 || n.Ports.Outputs["valid"].Records != 3 || n.Ports.Inputs["records"].Records != 4 {
			t.Errorf("per-port counters: %+v / %+v", n.Ports.Inputs, n.Ports.Outputs)
		}
	})
	t.Run("additional input (GET) and optional output (POST) enabled", func(t *testing.T) {
		res := runMulti(t, dir, emails(), multiOpts{lookup: stream.FromItems(stream.MustMarshal(3)), stats: true})
		if res.err != nil {
			t.Fatal(res.err)
		}
		if len(res.valid.Strings()) != 2 || len(res.rejected.Strings()) != 2 {
			t.Errorf("valid %v rejected %v", res.valid.Strings(), res.rejected.Strings())
		}
		if got := strings.Join(res.stats.Strings(), ""); got != `{"valid":2,"rejected":2}` {
			t.Errorf("stats = %s", got)
		}
	})
}

func TestMultiPortExitWithoutPostingIsEmptyCompletedStream(t *testing.T) {
	res := runMulti(t, helperPipe(t, "noattach"), emails(), multiOpts{lookup: stream.FromItems(stream.MustMarshal(1)), stats: true})
	if res.err != nil || res.rep.State != runner.Completed {
		t.Fatalf("state %s err %v", res.rep.State, res.err)
	}
	if len(res.valid.Items())+len(res.rejected.Items())+len(res.stats.Items()) != 0 {
		t.Errorf("expected empty outputs")
	}
	if st := res.rep.Nodes["validate-email"].Ports.Outputs["rejected"].State; st != runner.PortCompleted {
		t.Errorf("rejected port state = %s", st)
	}
}

func TestMultiPortNonZeroExitFailsNode(t *testing.T) {
	res := runMulti(t, helperPipe(t, "crash"), emails(), multiOpts{})
	e := errs.As(res.err, errs.Manifest)
	if res.rep.State != runner.Failed || e.Code != errs.Runtime || !strings.Contains(e.Message, "status 7") {
		t.Errorf("state %s err %v", res.rep.State, res.err)
	}
}

func TestMultiPortAbnormalPostIsProtocolError(t *testing.T) {
	res := runMulti(t, helperPipe(t, "cutoff"), emails(), multiOpts{})
	e := errs.As(res.err, errs.Manifest)
	if res.rep.State != runner.Failed || e.Code != errs.Protocol || e.Port != "rejected" {
		t.Errorf("state %s err %v", res.rep.State, res.err)
	}
}

func TestMultiPortStatusCodesAndTokenHandling(t *testing.T) {
	res := runMulti(t, helperPipe(t, "probe"), stream.Empty(), multiOpts{lookup: stream.FromItems(stream.MustMarshal(1))})
	if res.err != nil {
		t.Fatal(res.err)
	}
	want := map[string]int{"no token": 401, "wrong token": 401, "token in query": 401, "unknown port": 404, "disabled port": 404, "unknown path": 404,
		"POST to an input": 405, "GET of an output": 405, "wrong content type": 415, "foreign Host": 403,
		"first input attachment": 200, "second input attachment": 409, "first output attachment": 204, "second output attachment": 409}
	token := ""
	seen := 0
	for _, it := range res.valid.Items() {
		var rec struct {
			Probe       string
			Status      int
			Code        string
			Token       string
			ConfigMode  string
			InArgvOrEnv bool
		}
		if err := json.Unmarshal(it.Bytes(), &rec); err != nil {
			t.Fatal(err)
		}
		if rec.Token != "" {
			token = rec.Token
			if rec.ConfigMode != "-rw-------" || rec.InArgvOrEnv {
				t.Errorf("config mode %s, token in argv/env: %v", rec.ConfigMode, rec.InArgvOrEnv)
			}
			continue
		}
		seen++
		if want[rec.Probe] != rec.Status {
			t.Errorf("%s: status %d, want %d", rec.Probe, rec.Status, want[rec.Probe])
		}
		if rec.Status >= 400 && !strings.HasPrefix(rec.Code, "E_") {
			t.Errorf("%s: error body has no structured code (%q)", rec.Probe, rec.Code)
		}
	}
	if seen != len(want) {
		t.Errorf("saw %d probes, want %d", seen, len(want))
	}
	if got := strings.Join(res.rejected.Strings(), ""); got != `{"n":1}` {
		t.Errorf("only the first output attachment may deliver data, got %s", got)
	}
	if len(token) < 32 {
		t.Fatalf("token too short for 128 bits: %d characters", len(token))
	}
	rep, _ := json.Marshal(res.rep)
	diag, _ := json.Marshal(res.diags)
	if bytes.Contains(rep, []byte(token)) || bytes.Contains(diag, []byte(token)) {
		t.Error("the endpoint token leaked into the report or the diagnostics")
	}
}

func TestMultiPortCancellationClosesEndpoints(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	var once sync.Once
	never := stream.ReaderFunc(func(ctx context.Context) (stream.Batch, error) { <-ctx.Done(); return stream.Batch{}, ctx.Err() })
	done := make(chan multiResult, 1)
	go func() {
		done <- runMulti(t, helperPipe(t, "hang"), never, multiOpts{ctx: ctx, lookup: never,
			rejected: stream.WriterFunc(func(ctx context.Context, b stream.Batch) error { once.Do(func() { close(started) }); return nil })})
	}()
	select {
	case <-started:
	case <-time.After(30 * time.Second):
		t.Fatal("the helper never attached")
	}
	begin := time.Now()
	cancel()
	select {
	case res := <-done:
		if res.rep.State != runner.Cancelled {
			t.Errorf("state = %s (%v)", res.rep.State, res.err)
		}
		if el := time.Since(begin); el > 4*time.Second {
			t.Errorf("cancellation took %s", el)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the run did not end after cancellation")
	}
}

// A slow consumer of an additional output back-pressures the executable
// through the POST body: nothing is buffered beyond the bounded pipe.
func TestMultiPortBackpressure(t *testing.T) {
	var n int64
	slow := stream.WriterFunc(func(ctx context.Context, b stream.Batch) error {
		if n < 2000 {
			time.Sleep(2 * time.Millisecond) // slow at first: the helper must wait
		}
		n += int64(b.Len())
		return nil
	})
	res := runMulti(t, helperPipe(t, "flood"), stream.Empty(), multiOpts{rejected: slow, capacity: 4})
	if res.err != nil {
		t.Fatal(res.err)
	}
	if n != 200_000 || len(res.valid.Items()) != 1 {
		t.Errorf("rejected %d records, valid %d", n, len(res.valid.Items()))
	}
}

// The specification's shell example, driven by plain curl.
func TestMultiPortShellAndCurl(t *testing.T) {
	for _, tool := range []string{"curl", "jq", "mkfifo"} {
		if _, err := osexec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}
	script := `#!/bin/sh
# records containing "@" are valid; the rest is POSTed to the rejected endpoint
set -eu
url=$(jq -r '.outputs.rejected.url' "$OPENFLANGE_CONFIG")
lookup=$(jq -r '.inputs.lookup.url // empty' "$OPENFLANGE_CONFIG")
hdr=$(mktemp)
trap 'rm -f "$hdr" "$fifo"' EXIT
printf 'Authorization: Bearer %s\n' "$(jq -r '.token' "$OPENFLANGE_CONFIG")" > "$hdr"
fifo=$(mktemp -u)
mkfifo "$fifo"
if [ -n "$lookup" ]; then
  curl -sS -f -H @"$hdr" "$lookup" >&2   # additional input: GET, shown on stderr
fi
curl -sS -f -X POST -H @"$hdr" -H 'Content-Type: application/x-ndjson' -T "$fifo" "$url" &
exec 3>"$fifo"
while IFS= read -r line; do
  case "$line" in
    *@*) printf '%s\n' "$line" ;;
    *)   printf '%s\n' "$line" >&3 ;;
  esac
done
exec 3>&-
wait
`
	front := `id: validate-email
inputs:
  records: {kind: records}
  lookup: {kind: records, required: false}
outputs:
  valid: {kind: records}
  rejected: {kind: records}
  stats: {kind: records, required: false}
implementation: {type: executable, command: ["./validate.sh"], stdin: records, stdout: valid}
permissions: {subprocess: true}
`
	dir := pipeDir(t, front, map[string]string{"validate.sh": script})
	res := runMulti(t, dir, emails(), multiOpts{lookup: stream.FromItems(stream.Raw([]byte(`{"blocked":3}`)))})
	if res.err != nil {
		t.Fatalf("%v\ndiagnostics: %+v", res.err, res.diags)
	}
	if len(res.valid.Items()) != 3 || strings.Join(res.rejected.Strings(), "") != `{"id":2,"email":"not-an-address"}` {
		t.Errorf("valid %v rejected %v", res.valid.Strings(), res.rejected.Strings())
	}
	sawLookup := false
	for _, d := range res.diags {
		sawLookup = sawLookup || strings.Contains(d.Message, `{"blocked":3}`)
	}
	if !sawLookup {
		t.Errorf("curl did not receive the additional input: %+v", res.diags)
	}
}
