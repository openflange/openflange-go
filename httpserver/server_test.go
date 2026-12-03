package httpserver_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/httpserver"
	"github.com/openflange/openflange-go/internal/fixture"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/std"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type harness struct {
	t    *testing.T
	srv  *httpserver.Server
	ts   *httptest.Server
	base string
	hc   *http.Client
	logs *[]httpserver.Access
	mu   *sync.Mutex
}

func newHarness(t *testing.T, cfg httpserver.Config) *harness {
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
	mu := &sync.Mutex{}
	logs := &[]httpserver.Access{}
	cfg.Log = func(a httpserver.Access) { mu.Lock(); *logs = append(*logs, a); mu.Unlock() }
	srv := httpserver.New(cfg)
	for _, m := range []*manifest.Manifest{ve, counter} {
		if _, err := srv.AddManifest(context.Background(), m); err != nil {
			t.Fatal(err)
		}
	}
	ts := httptest.NewUnstartedServer(srv)
	ts.Listener = smallBuffers{ts.Listener}
	ts.Start()
	// small socket buffers on both sides, so that what is "in transit" in the
	// kernel is small and backpressure is observable
	tr := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(16 << 10)
			_ = tc.SetWriteBuffer(16 << 10)
		}
		return c, err
	}}
	t.Cleanup(func() {
		tr.CloseIdleConnections()
		ts.CloseClientConnections()
		ts.Close()
		srv.Close()
	})
	return &harness{t: t, srv: srv, ts: ts, base: ts.URL + cfg.BasePath, hc: &http.Client{Transport: tr}, logs: logs, mu: mu}
}

type smallBuffers struct{ net.Listener }

func (l smallBuffers) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(16 << 10)
		_ = tc.SetWriteBuffer(16 << 10)
	}
	return c, err
}

type reply struct {
	status int
	header http.Header
	body   []byte
	err    errs.Error
}

func (h *harness) do(method, path, token string, body io.Reader, hdr ...string) reply {
	h.t.Helper()
	req, err := http.NewRequest(method, h.base+path, body)
	if err != nil {
		h.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := h.hc.Do(req)
	if err != nil {
		h.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	r := reply{status: resp.StatusCode, header: resp.Header, body: b}
	if resp.StatusCode >= 400 {
		_ = json.Unmarshal(b, &r.err)
	}
	return r
}

type opened struct {
	SessionID    string
	SessionToken string
	ExpiresAt    time.Time
	URLs         struct {
		Self    string
		Inputs  map[string]string
		Outputs map[string]string
	}
	Formats struct{ Inputs, Outputs map[string]string }
}

func (h *harness) open(pipe, body string) opened {
	h.t.Helper()
	r := h.do("POST", "/pipes/"+pipe+"/sessions", "", strings.NewReader(body), "Content-Type", "application/json")
	if r.status != 201 {
		h.t.Fatalf("open session: %d %s", r.status, r.body)
	}
	var o opened
	if err := json.Unmarshal(r.body, &o); err != nil {
		h.t.Fatal(err)
	}
	return o
}

type sessionStatus struct {
	SessionID     string
	State         string
	Error         *errs.Error
	PartialOutput bool
	Ports         struct {
		Inputs, Outputs map[string]struct {
			State          string
			Records, Bytes int64
		}
	}
}

func (h *harness) status(o opened) sessionStatus {
	h.t.Helper()
	r := h.do("GET", "/sessions/"+o.SessionID, o.SessionToken, nil)
	if r.status != 200 {
		h.t.Fatalf("status: %d %s", r.status, r.body)
	}
	var st sessionStatus
	if err := json.Unmarshal(r.body, &st); err != nil {
		h.t.Fatal(err)
	}
	return st
}

// waitState polls the status until the session is in one of the states.
func (h *harness) waitState(o opened, states ...string) sessionStatus {
	h.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		st := h.status(o)
		for _, s := range states {
			if st.State == s {
				return st
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("session stayed %q, want one of %v", st.State, states)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// get starts an output GET and returns the response (headers received).
func (h *harness) get(o opened, port string) *http.Response {
	h.t.Helper()
	req, _ := http.NewRequest("GET", h.base+"/sessions/"+o.SessionID+"/outputs/"+port, nil)
	req.Header.Set("Authorization", "Bearer "+o.SessionToken)
	req.Header.Set("Accept", "application/x-ndjson")
	resp, err := h.hc.Do(req)
	if err != nil {
		h.t.Fatalf("GET %s: %v", port, err)
	}
	return resp
}

// post sends an input stream; the result arrives on the channel.
func (h *harness) post(o opened, port string, body io.Reader) chan reply {
	ch := make(chan reply, 1)
	go func() {
		req, _ := http.NewRequest("POST", h.base+"/sessions/"+o.SessionID+"/inputs/"+port, body)
		req.Header.Set("Authorization", "Bearer "+o.SessionToken)
		req.Header.Set("Content-Type", "application/x-ndjson")
		resp, err := h.hc.Do(req)
		if err != nil {
			ch <- reply{status: -1}
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		r := reply{status: resp.StatusCode, header: resp.Header, body: b}
		_ = json.Unmarshal(b, &r.err)
		ch <- r
	}()
	return ch
}

const twoRecords = "{\"id\":1,\"email\":\"alice@example.com\"}\n{\"id\":2,\"email\":\"not-an-address\"}\n"

func TestDiscovery(t *testing.T) {
	h := newHarness(t, httpserver.Config{BasePath: "/v1"})
	r := h.do("GET", "/pipes", "", nil)
	if r.status != 200 || r.header.Get("Cache-Control") != "no-store" || r.header.Get("X-Accel-Buffering") != "no" || !strings.HasPrefix(r.header.Get("Content-Type"), "application/json") {
		t.Fatalf("list: %d %v", r.status, r.header)
	}
	var list struct {
		Spec  string
		Pipes []struct{ ID, Version, Title, URL string }
	}
	if err := json.Unmarshal(r.body, &list); err != nil {
		t.Fatal(err)
	}
	if list.Spec != "openflange.org/http/v0.1" || len(list.Pipes) != 2 || list.Pipes[0].ID != "counter" || list.Pipes[1].ID != "validate-email" ||
		list.Pipes[1].Version != "0.1.0" || list.Pipes[1].URL != h.base+"/pipes/validate-email" {
		t.Errorf("list = %s", r.body)
	}
	d1 := h.do("GET", "/pipes/validate-email", "", nil)
	d2 := h.do("GET", "/pipes/validate-email", "", nil)
	if d1.status != 200 || !bytes.Equal(d1.body, d2.body) {
		t.Fatalf("definition must be byte-stable: %d", d1.status)
	}
	var def map[string]any
	if err := json.Unmarshal(d1.body, &def); err != nil {
		t.Fatal(err)
	}
	m, err := manifest.FromDefinition(def, "remote")
	if err != nil {
		t.Fatalf("the served definition is not a valid manifest: %v\n%s", err, d1.body)
	}
	if m.ID != "validate-email" || m.Inputs["lookup"].Required || !m.Outputs["rejected"].Required || m.Outputs["stats"].Required || m.Parameters["strict"] == nil {
		t.Errorf("definition lost contract details: %s", d1.body)
	}
	if rev, _ := def["revision"].(string); len(rev) != 12 {
		t.Errorf("revision = %v", def["revision"])
	}
	if impl := def["implementation"].(map[string]any); impl["name"] != "builtin:openflange-serve/validate-email" {
		t.Errorf("implementation should be opaque: %v", impl)
	}
	nf := h.do("GET", "/pipes/validate-emial", "", nil)
	if nf.status != 404 || nf.err.Code != errs.Ref || !strings.Contains(nf.err.Hint, "validate-email") {
		t.Errorf("unknown pipe: %d %+v", nf.status, nf.err)
	}
	if r := h.do("DELETE", "/pipes", "", nil); r.status != 405 || r.header.Get("Allow") != "GET" {
		t.Errorf("wrong method: %d allow=%q", r.status, r.header.Get("Allow"))
	}
	if r := h.do("GET", "/nope", "", nil); r.status != 404 {
		t.Errorf("unknown route: %d", r.status)
	}
	// the base path is part of every URL
	resp, err := http.Get(h.ts.URL + "/pipes")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Errorf("outside the base path: %d", resp.StatusCode)
	}
}

func TestSessionCreation(t *testing.T) {
	h := newHarness(t, httpserver.Config{})
	cases := []struct {
		name, pipe, body string
		status           int
		code             errs.Code
	}{
		{"exact version", "validate-email", `{"version":"0.1.0","inputs":["records"],"outputs":["valid","rejected"],"parameters":{}}`, 201, ""},
		{"range", "validate-email", `{"version":"^0.1","inputs":["records"],"outputs":["valid","rejected"]}`, 201, ""},
		{"defaults: required ports", "validate-email", `{}`, 201, ""},
		{"empty body", "validate-email", ``, 201, ""},
		{"x- extension is ignored", "validate-email", `{"x-trace":"abc"}`, 201, ""},
		{"version not satisfied", "validate-email", `{"version":"0.2.0"}`, 409, errs.Unsupported},
		{"range not satisfied", "validate-email", `{"version":">=1.0.0"}`, 409, errs.Unsupported},
		{"bad version", "validate-email", `{"version":"latest!"}`, 400, errs.Manifest},
		{"unknown member", "validate-email", `{"ports":["records"]}`, 400, errs.Manifest},
		{"not JSON", "validate-email", `{"inputs":`, 400, errs.Manifest},
		{"port named twice", "validate-email", `{"inputs":["records","records"],"outputs":["valid","rejected"]}`, 400, errs.Manifest},
		{"unknown port", "validate-email", `{"inputs":["records"],"outputs":["valid","rejected","nope"]}`, 400, errs.Manifest},
		{"required output omitted", "validate-email", `{"inputs":["records"],"outputs":["valid"]}`, 422, errs.Unconnected},
		{"required input omitted", "validate-email", `{"inputs":[],"outputs":["valid","rejected"]}`, 422, errs.Unconnected},
		{"parameter of the wrong type", "validate-email", `{"parameters":{"strict":"yes"}}`, 400, errs.Param},
		{"unknown parameter", "validate-email", `{"parameters":{"nope":1}}`, 400, errs.Param},
		{"parameter out of bounds", "counter", `{"parameters":{"count":-1}}`, 400, errs.Param},
		{"no acceptable output media type", "validate-email", `{"formats":{"outputs":{"valid":["text/csv"]}}}`, 406, errs.Media},
		{"unsupported input media type", "validate-email", `{"formats":{"inputs":{"records":["text/csv"]}}}`, 415, errs.Media},
		{"unknown pipe", "nope", `{}`, 404, errs.Ref},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := h.do("POST", "/pipes/"+c.pipe+"/sessions", "", strings.NewReader(c.body), "Content-Type", "application/json")
			if r.status != c.status || r.err.Code != c.code {
				t.Fatalf("status %d code %q, want %d %q\n%s", r.status, r.err.Code, c.status, c.code, r.body)
			}
			if r.status == 201 {
				var o opened
				_ = json.Unmarshal(r.body, &o)
				if len(o.SessionID) < 22 || len(o.SessionToken) < 32 || time.Until(o.ExpiresAt) < 30*time.Second || time.Until(o.ExpiresAt) > 61*time.Second {
					t.Errorf("response = %s", r.body)
				}
				if o.URLs.Self != h.base+"/sessions/"+o.SessionID || o.URLs.Inputs["records"] != o.URLs.Self+"/inputs/records" ||
					o.URLs.Outputs["valid"] != o.URLs.Self+"/outputs/valid" || o.Formats.Outputs["rejected"] != "application/x-ndjson" {
					t.Errorf("urls/formats = %s", r.body)
				}
				if _, has := o.URLs.Outputs["stats"]; has {
					t.Errorf("an optional output that was not requested must not be enabled: %s", r.body)
				}
				if st := h.status(o); st.State != "pending" || st.Ports.Outputs["stats"].State != "disconnected" || st.Ports.Inputs["records"].State != "connected" {
					t.Errorf("status of a new session: %+v", st)
				}
				if d := h.do("DELETE", "/sessions/"+o.SessionID, o.SessionToken, nil); d.status != 204 {
					t.Errorf("delete: %d", d.status)
				}
			}
		})
	}
	// the jsonl alias is negotiated as the client spelled it
	o := h.open("validate-email", `{"formats":{"inputs":{"records":["text/csv","application/jsonl"]},"outputs":{"valid":["application/jsonl"]}}}`)
	if o.Formats.Inputs["records"] != "application/jsonl" || o.Formats.Outputs["valid"] != "application/jsonl" {
		t.Errorf("formats = %+v", o.Formats)
	}
	h.do("DELETE", "/sessions/"+o.SessionID, o.SessionToken, nil)
}

func TestSessionHappyPathConcurrentStreams(t *testing.T) {
	h := newHarness(t, httpserver.Config{})
	o := h.open("validate-email", `{"version":"0.1.0","inputs":["records"],"outputs":["valid","rejected","stats"],"parameters":{}}`)
	valid, rejected, stats := h.get(o, "valid"), h.get(o, "rejected"), h.get(o, "stats")
	if valid.StatusCode != 200 || valid.Header.Get("Content-Type") != "application/x-ndjson" || valid.Header.Get("Cache-Control") != "no-store" ||
		valid.Header.Get("X-Accel-Buffering") != "no" {
		t.Fatalf("output response: %d %v", valid.StatusCode, valid.Header)
	}
	in := h.post(o, "records", strings.NewReader(twoRecords))
	read := func(r *http.Response) string {
		defer r.Body.Close()
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("output did not end cleanly: %v", err)
		}
		return string(b)
	}
	if got := read(valid); got != "{\"id\":1,\"email\":\"alice@example.com\"}\n" {
		t.Errorf("valid = %q", got)
	}
	if got := read(rejected); got != "{\"id\":2,\"email\":\"not-an-address\"}\n" {
		t.Errorf("rejected = %q", got)
	}
	if got := read(stats); got != "{\"valid\":1,\"rejected\":1}\n" {
		t.Errorf("stats = %q", got)
	}
	if valid.Trailer.Get(httpserver.StatusTrailer) != "completed" {
		t.Errorf("trailer = %v", valid.Trailer)
	}
	if r := <-in; r.status != 204 {
		t.Errorf("input POST: %d %s", r.status, r.body)
	}
	st := h.waitState(o, "completed")
	if st.Error != nil || st.PartialOutput || st.Ports.Inputs["records"].Records != 2 || st.Ports.Inputs["records"].State != "completed" ||
		st.Ports.Outputs["valid"].Records != 1 || st.Ports.Outputs["rejected"].Records != 1 || st.Ports.Outputs["stats"].State != "completed" ||
		st.Ports.Inputs["lookup"].State != "disconnected" || st.Ports.Inputs["records"].Bytes == 0 {
		t.Errorf("status = %+v", st)
	}
	// a terminal session refuses attachments but keeps answering status and DELETE
	if r := h.do("GET", "/sessions/"+o.SessionID+"/outputs/valid", o.SessionToken, nil); r.status != 409 {
		t.Errorf("attach to a terminal session: %d", r.status)
	}
	if r := h.do("DELETE", "/sessions/"+o.SessionID, o.SessionToken, nil); r.status != 204 {
		t.Errorf("delete of a terminal session: %d", r.status)
	}
	if st := h.status(o); st.State != "completed" {
		t.Errorf("DELETE must not change a terminal state: %s", st.State)
	}
}

func TestOutputStreamsBeforeInputEOF(t *testing.T) {
	h := newHarness(t, httpserver.Config{})
	o := h.open("validate-email", `{}`)
	valid, rejected := h.get(o, "valid"), h.get(o, "rejected")
	defer valid.Body.Close()
	defer rejected.Body.Close()
	pr, pw := io.Pipe()
	in := h.post(o, "records", pr)
	br := bufio.NewReader(valid.Body)
	for i := 0; i < 3; i++ {
		rec := fmt.Sprintf("{\"i\":%d,\"email\":\"a@b\"}\n", i)
		if _, err := io.WriteString(pw, rec); err != nil {
			t.Fatal(err)
		}
		line, err := br.ReadString('\n') // arrives while the input is still open
		if err != nil || line != rec {
			t.Fatalf("record %d: %q %v", i, line, err)
		}
	}
	if st := h.status(o); st.State != "running" || st.Ports.Outputs["valid"].State != "active" || st.Ports.Outputs["valid"].Records != 3 {
		t.Errorf("status mid-stream: %+v", st)
	}
	select {
	case r := <-in:
		t.Fatalf("the input POST was answered before its EOF: %d", r.status)
	default:
	}
	pw.Close()
	if r := <-in; r.status != 204 {
		t.Fatalf("input: %d", r.status)
	}
	if rest, err := io.ReadAll(br); err != nil || len(rest) != 0 {
		t.Errorf("tail %q %v", rest, err)
	}
	_, _ = io.Copy(io.Discard, rejected.Body)
	h.waitState(o, "completed")
}

// A reader that does not read stops the pipe, and through it the server
// stops reading the input: memory stays bounded and nothing is dropped.
func TestSlowReaderBackpressure(t *testing.T) {
	h := newHarness(t, httpserver.Config{PortBuffer: 2})
	o := h.open("validate-email", `{}`)
	valid, rejected := h.get(o, "valid"), h.get(o, "rejected")
	defer rejected.Body.Close()
	const total = 8_000
	rec := `{"email":"someone@example.com","pad":"` + strings.Repeat("x", 1000) + `"}` + "\n"
	pr, pw := io.Pipe()
	var sent atomic.Int64
	go func() {
		for i := 0; i < total; i++ {
			if _, err := io.WriteString(pw, rec); err != nil {
				return
			}
			sent.Add(1)
		}
		pw.Close()
	}()
	in := h.post(o, "records", pr)
	// nobody reads `valid`: the sender must stall
	var stalledAt int64
	for stable := 0; stable < 20; {
		time.Sleep(10 * time.Millisecond)
		if n := sent.Load(); n == stalledAt && n > 0 {
			stable++
		} else {
			stalledAt, stable = n, 0
		}
	}
	// in transit: two port buffers and the runner's edge of at most 2+2
	// batches of 256 records, plus the (small) socket buffers
	if stalledAt > 3000 {
		t.Fatalf("the sender was not back-pressured: %d of %d records accepted with no reader", stalledAt, total)
	}
	t.Logf("sender stalled after %d of %d records (%.1f MiB in transit)", stalledAt, total, float64(stalledAt)*float64(len(rec))/(1<<20))
	n := 0
	sc := bufio.NewScanner(valid.Body)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		n++
	}
	valid.Body.Close()
	if n != total || sc.Err() != nil {
		t.Errorf("received %d of %d records (%v)", n, total, sc.Err())
	}
	if r := <-in; r.status != 204 {
		t.Errorf("input: %d", r.status)
	}
	_, _ = io.Copy(io.Discard, rejected.Body)
	if st := h.waitState(o, "completed"); st.Ports.Outputs["valid"].Records != total {
		t.Errorf("counters: %+v", st.Ports.Outputs)
	}
}

func TestClientDisconnectOnInputCancels(t *testing.T) {
	h := newHarness(t, httpserver.Config{})
	o := h.open("validate-email", `{}`)
	valid, rejected := h.get(o, "valid"), h.get(o, "rejected")
	defer valid.Body.Close()
	defer rejected.Body.Close()
	// a raw connection that sends part of a chunked body and then drops
	c, err := net.Dial("tcp", strings.TrimPrefix(h.ts.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(c, "POST /sessions/%s/inputs/records HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n", o.SessionID, o.SessionToken)
	fmt.Fprintf(c, "10\r\n{\"email\":\"a@b\"}\n\r\n")
	br := bufio.NewReader(valid.Body)
	if line, err := br.ReadString('\n'); err != nil || line != "{\"email\":\"a@b\"}\n" {
		t.Fatalf("first record: %q %v", line, err)
	}
	c.Close()
	st := h.waitState(o, "cancelled")
	if st.Error == nil || st.Error.Code != errs.Cancelled || st.Error.Port != "records" || !st.PartialOutput {
		t.Errorf("status = %+v (%+v)", st, st.Error)
	}
	// the open outputs are aborted, not ended cleanly
	if _, err := io.ReadAll(br); err == nil {
		t.Error("the output of a cancelled session ended like a complete stream")
	}
}

func TestClientDisconnectOnOutputCancels(t *testing.T) {
	h := newHarness(t, httpserver.Config{})
	o := h.open("validate-email", `{}`)
	valid, rejected := h.get(o, "valid"), h.get(o, "rejected")
	defer rejected.Body.Close()
	pr, pw := io.Pipe()
	defer pw.Close()
	in := h.post(o, "records", pr)
	_, _ = io.WriteString(pw, "{\"email\":\"a@b\"}\n")
	br := bufio.NewReader(valid.Body)
	if _, err := br.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	valid.Body.Close() // the reader goes away before EOF
	st := h.waitState(o, "cancelled")
	if st.Error == nil || st.Error.Code != errs.Cancelled || st.Error.Port != "valid" {
		t.Errorf("status = %+v (%+v)", st, st.Error)
	}
	// the open input is answered with an error instead of 204
	if r := <-in; r.status == 204 {
		t.Errorf("the input of a cancelled session was acknowledged: %d", r.status)
	}
}

func TestUnusedOptionalPortsNeedNoAttachment(t *testing.T) {
	h := newHarness(t, httpserver.Config{})
	o := h.open("validate-email", `{"inputs":["records"],"outputs":["valid","rejected"]}`)
	if r := h.do("GET", "/sessions/"+o.SessionID+"/outputs/stats", o.SessionToken, nil); r.status != 404 || r.err.Code != errs.Ref {
		t.Errorf("optional output that was not enabled: %d %+v", r.status, r.err)
	}
	if r := h.do("POST", "/sessions/"+o.SessionID+"/inputs/lookup", o.SessionToken, strings.NewReader(""), "Content-Type", "application/x-ndjson"); r.status != 404 {
		t.Errorf("optional input that was not enabled: %d", r.status)
	}
	if r := h.do("GET", "/sessions/"+o.SessionID+"/outputs/nope", o.SessionToken, nil); r.status != 404 {
		t.Errorf("unknown port: %d", r.status)
	}
	valid, rejected := h.get(o, "valid"), h.get(o, "rejected")
	in := h.post(o, "records", strings.NewReader(twoRecords))
	for _, r := range []*http.Response{valid, rejected} {
		_, _ = io.Copy(io.Discard, r.Body)
		r.Body.Close()
	}
	<-in
	h.waitState(o, "completed") // nobody read `stats`, nobody sent `lookup`
}

func TestMidstreamFailure(t *testing.T) {
	h := newHarness(t, httpserver.Config{})
	o := h.open("validate-email", `{}`)
	valid, rejected := h.get(o, "valid"), h.get(o, "rejected")
	defer rejected.Body.Close()
	pr, pw := io.Pipe()
	in := h.post(o, "records", pr)
	_, _ = io.WriteString(pw, "{\"email\":\"a@b\"}\n")
	br := bufio.NewReader(valid.Body)
	if line, _ := br.ReadString('\n'); line != "{\"email\":\"a@b\"}\n" {
		t.Fatalf("partial output not observable: %q", line)
	}
	_, _ = io.WriteString(pw, "{\"fail\":true}\n")
	st := h.waitState(o, "failed")
	if st.Error == nil || st.Error.Code != errs.Runtime || !strings.Contains(st.Error.Message, "lookup table is not sorted") || !st.PartialOutput ||
		st.Ports.Outputs["valid"].Records != 1 || st.Ports.Outputs["valid"].State != "failed" {
		t.Errorf("status = %+v (%+v)", st, st.Error)
	}
	// the truncated output must not look complete
	if _, err := io.ReadAll(br); err == nil {
		t.Error("the output of a failed session ended like a complete stream")
	}
	valid.Body.Close()
	// the open input is answered with the session's error
	_, _ = io.WriteString(pw, "{\"email\":\"late@b\"}\n")
	pw.Close()
	if r := <-in; r.status != 500 || r.err.Code != errs.Runtime {
		t.Errorf("input of a failed session: %d %+v", r.status, r.err)
	}
	// and a late attachment is refused
	if r := h.do("GET", "/sessions/"+o.SessionID+"/outputs/valid", o.SessionToken, nil); r.status != 409 {
		t.Errorf("late attach: %d", r.status)
	}
}

func TestInvalidInputDataFailsSession(t *testing.T) {
	h := newHarness(t, httpserver.Config{})
	o := h.open("validate-email", `{}`)
	valid, rejected := h.get(o, "valid"), h.get(o, "rejected")
	defer valid.Body.Close()
	defer rejected.Body.Close()
	r := <-h.post(o, "records", strings.NewReader("{\"email\":\"a@b\"}\nthis is not JSON\n"))
	if r.status != 400 || r.err.Code != errs.Format || r.err.Port != "records" {
		t.Errorf("input: %d %+v", r.status, r.err)
	}
	if st := h.waitState(o, "failed"); st.Error.Code != errs.Format {
		t.Errorf("status = %+v", st.Error)
	}
}

func TestDeleteCancelsAndIsIdempotent(t *testing.T) {
	h := newHarness(t, httpserver.Config{Retention: 300 * time.Millisecond})
	o := h.open("counter", `{"parameters":{"count":1000000,"delayMs":5}}`)
	out := h.get(o, "out")
	br := bufio.NewReader(out.Body)
	if _, err := br.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	if h.srv.Sessions() != 1 {
		t.Errorf("open sessions = %d", h.srv.Sessions())
	}
	for i := 0; i < 3; i++ {
		if r := h.do("DELETE", "/sessions/"+o.SessionID, o.SessionToken, nil); r.status != 204 {
			t.Fatalf("delete #%d: %d", i+1, r.status)
		}
	}
	st := h.status(o)
	if st.State != "cancelled" || st.Error == nil || st.Error.Code != errs.Cancelled {
		t.Errorf("status = %+v (%+v)", st, st.Error)
	}
	if _, err := io.ReadAll(br); err == nil {
		t.Error("the output of a deleted session ended like a complete stream")
	}
	out.Body.Close()
	if h.srv.Sessions() != 0 {
		t.Errorf("open sessions after delete = %d", h.srv.Sessions())
	}
	// after retention every URL of the session answers 410
	time.Sleep(450 * time.Millisecond)
	for _, c := range [][2]string{{"GET", ""}, {"DELETE", ""}, {"GET", "/outputs/out"}} {
		if r := h.do(c[0], "/sessions/"+o.SessionID+c[1], o.SessionToken, nil); r.status != 410 {
			t.Errorf("%s %s after retention: %d", c[0], c[1], r.status)
		}
	}
	if r := h.do("GET", "/sessions/never-existed", "x", nil); r.status != 404 {
		t.Errorf("unknown session: %d", r.status)
	}
	// a pending session can be deleted too: nothing ran
	p := h.open("counter", `{}`)
	if r := h.do("DELETE", "/sessions/"+p.SessionID, p.SessionToken, nil); r.status != 204 {
		t.Errorf("delete pending: %d", r.status)
	}
	if st := h.status(p); st.State != "cancelled" {
		t.Errorf("deleted pending session: %s", st.State)
	}
}

func TestDuplicateAttachment(t *testing.T) {
	h := newHarness(t, httpserver.Config{})
	o := h.open("validate-email", `{}`)
	valid, rejected := h.get(o, "valid"), h.get(o, "rejected")
	if r := h.do("GET", "/sessions/"+o.SessionID+"/outputs/valid", o.SessionToken, nil); r.status != 409 || r.err.Code != errs.Protocol {
		t.Errorf("second consumer: %d %+v", r.status, r.err)
	}
	pr, pw := io.Pipe()
	in := h.post(o, "records", pr)
	_, _ = io.WriteString(pw, "{\"email\":\"a@b\"}\n")
	if _, err := bufio.NewReader(valid.Body).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	if r := h.do("POST", "/sessions/"+o.SessionID+"/inputs/records", o.SessionToken, strings.NewReader(twoRecords), "Content-Type", "application/x-ndjson"); r.status != 409 {
		t.Errorf("second producer: %d", r.status)
	}
	pw.Close()
	if r := <-in; r.status != 204 {
		t.Errorf("first producer: %d", r.status)
	}
	for _, r := range []*http.Response{valid, rejected} {
		_, _ = io.Copy(io.Discard, r.Body)
		r.Body.Close()
	}
	st := h.waitState(o, "completed")
	// no reconnect: a port that was attached once stays taken
	if r := h.do("POST", "/sessions/"+o.SessionID+"/inputs/records", o.SessionToken, strings.NewReader(""), "Content-Type", "application/x-ndjson"); r.status != 409 {
		t.Errorf("re-attach after completion: %d", r.status)
	}
	if st.Ports.Inputs["records"].Records != 1 {
		t.Errorf("the rejected second producer delivered data: %+v", st.Ports.Inputs)
	}
}

func TestExpiry(t *testing.T) {
	h := newHarness(t, httpserver.Config{IdleTTL: 150 * time.Millisecond, Retention: 200 * time.Millisecond})
	t.Run("an idle session expires and answers 410", func(t *testing.T) {
		o := h.open("validate-email", `{}`)
		if d := time.Until(o.ExpiresAt); d > time.Second {
			t.Errorf("expiresAt is %s away", d)
		}
		time.Sleep(300 * time.Millisecond)
		for _, c := range [][2]string{{"GET", ""}, {"GET", "/outputs/valid"}, {"DELETE", ""}} {
			if r := h.do(c[0], "/sessions/"+o.SessionID+c[1], o.SessionToken, nil); r.status != 410 {
				t.Errorf("%s %s: %d", c[0], c[1], r.status)
			}
		}
		if h.srv.Sessions() != 0 {
			t.Errorf("open sessions = %d", h.srv.Sessions())
		}
	})
	t.Run("an attached session does not expire for idleness", func(t *testing.T) {
		o := h.open("counter", `{"parameters":{"count":6,"delayMs":100}}`)
		out := h.get(o, "out")
		b, err := io.ReadAll(out.Body) // 600 ms, four idle TTLs
		out.Body.Close()
		if err != nil || strings.Count(string(b), "\n") != 6 {
			t.Fatalf("stream cut short: %q %v", b, err)
		}
		h.waitState(o, "completed")
	})
	t.Run("an enabled port that is never attached fails the session", func(t *testing.T) {
		o := h.open("validate-email", `{}`)
		valid := h.get(o, "valid") // `rejected` and `records` never come
		defer valid.Body.Close()
		st := h.waitState(o, "failed")
		if st.Error.Code != errs.Timeout || st.Error.Port == "" {
			t.Errorf("error = %+v", st.Error)
		}
		if _, err := io.ReadAll(valid.Body); err == nil {
			t.Error("the output of a timed-out session ended cleanly")
		}
	})
	t.Run("a terminal session is retained, then gone", func(t *testing.T) {
		o := h.open("counter", `{"parameters":{"count":1}}`)
		out := h.get(o, "out")
		_, _ = io.Copy(io.Discard, out.Body)
		out.Body.Close()
		h.waitState(o, "completed")
		time.Sleep(350 * time.Millisecond)
		if r := h.do("GET", "/sessions/"+o.SessionID, o.SessionToken, nil); r.status != 410 || r.err.Code != errs.Timeout {
			t.Errorf("after retention: %d %+v", r.status, r.err)
		}
	})
}

func TestMaxDuration(t *testing.T) {
	h := newHarness(t, httpserver.Config{MaxDuration: 150 * time.Millisecond})
	o := h.open("counter", `{"parameters":{"count":1000,"delayMs":20}}`)
	out := h.get(o, "out")
	defer out.Body.Close()
	if _, err := io.ReadAll(out.Body); err == nil {
		t.Error("a session over its maximum duration must not be truncated silently")
	}
	if st := h.waitState(o, "failed"); st.Error.Code != errs.Timeout || !st.PartialOutput {
		t.Errorf("status = %+v (%+v)", st, st.Error)
	}
}

func TestAuthentication(t *testing.T) {
	h := newHarness(t, httpserver.Config{Token: "deployment-secret"})
	for _, c := range []struct{ name, token string }{{"no token", ""}, {"wrong token", "nope"}} {
		for _, req := range [][2]string{{"GET", "/pipes"}, {"GET", "/pipes/validate-email"}, {"POST", "/pipes/validate-email/sessions"}} {
			r := h.do(req[0], req[1], c.token, nil)
			if r.status != 401 || r.header.Get("WWW-Authenticate") != "Bearer" || r.err.Code != errs.Permission {
				t.Errorf("%s: %s %s: %d %v", c.name, req[0], req[1], r.status, r.header)
			}
		}
	}
	if r := h.do("GET", "/pipes", "deployment-secret", nil); r.status != 200 {
		t.Fatalf("with the token: %d", r.status)
	}
	open := func() opened {
		r := h.do("POST", "/pipes/counter/sessions", "deployment-secret", strings.NewReader(`{}`))
		var o opened
		if r.status != 201 || json.Unmarshal(r.body, &o) != nil {
			t.Fatalf("open: %d %s", r.status, r.body)
		}
		return o
	}
	a, b := open(), open()
	if a.SessionToken == b.SessionToken || a.SessionToken == "deployment-secret" {
		t.Fatal("session tokens must be per session")
	}
	// a session accepts its own token only: not another session's, not the
	// deployment token, not none
	for name, tok := range map[string]string{"other session's token": b.SessionToken, "deployment token": "deployment-secret", "no token": ""} {
		for _, req := range [][2]string{{"GET", ""}, {"GET", "/outputs/out"}, {"DELETE", ""}} {
			if r := h.do(req[0], "/sessions/"+a.SessionID+req[1], tok, nil); r.status != 401 {
				t.Errorf("%s: %s %s: %d", name, req[0], req[1], r.status)
			}
		}
	}
	if st := h.status(a); st.State != "pending" {
		t.Errorf("rejected requests must not affect the session: %s", st.State)
	}
	// credentials in the URL are refused outright, even valid ones
	for _, q := range []string{"?token=" + a.SessionToken, "?access_token=" + a.SessionToken, "?sessionToken=" + a.SessionToken, "?"} {
		if r := h.do("GET", "/sessions/"+a.SessionID+q, "", nil); r.status != 400 || !strings.Contains(r.err.Hint, "Authorization") {
			t.Errorf("query %q: %d %+v", q, r.status, r.err)
		}
		if r := h.do("GET", "/sessions/"+a.SessionID+q, a.SessionToken, nil); r.status != 400 {
			t.Errorf("query %q with a header token: %d", q, r.status)
		}
	}
	if r := h.do("GET", "/pipes?token=deployment-secret", "", nil); r.status != 400 {
		t.Errorf("deployment token in the query: %d", r.status)
	}
	// nothing secret reaches the access log, and session ids are abbreviated
	h.mu.Lock()
	logged, _ := json.Marshal(*h.logs)
	h.mu.Unlock()
	for _, secret := range []string{"deployment-secret", a.SessionToken, b.SessionToken, a.SessionID, b.SessionID} {
		if bytes.Contains(logged, []byte(secret)) {
			t.Errorf("the access log contains a credential or a full session id")
		}
	}
	for _, o := range []opened{a, b} {
		h.do("DELETE", "/sessions/"+o.SessionID, o.SessionToken, nil)
	}
}

func TestCapacityAndShutdown(t *testing.T) {
	h := newHarness(t, httpserver.Config{MaxSessions: 2, MaxRequestBytes: 256})
	a, b := h.open("counter", `{}`), h.open("counter", `{"parameters":{"count":100000,"delayMs":10}}`)
	r := h.do("POST", "/pipes/counter/sessions", "", strings.NewReader(`{}`))
	if r.status != 429 || r.header.Get("Retry-After") == "" || r.err.Code != errs.Resource {
		t.Errorf("over capacity: %d %v", r.status, r.header)
	}
	h.do("DELETE", "/sessions/"+a.SessionID, a.SessionToken, nil)
	c := h.open("counter", `{}`) // a terminal session no longer counts
	if r := h.do("POST", "/pipes/counter/sessions", "", strings.NewReader(`{"x-pad":"`+strings.Repeat("a", 300)+`"}`)); r.status != 413 {
		t.Errorf("oversized request: %d", r.status)
	}
	// shutdown cancels sessions and refuses new ones
	out := h.get(b, "out")
	defer out.Body.Close()
	h.srv.Close()
	if _, err := io.ReadAll(out.Body); err == nil {
		t.Error("the stream of a session cancelled by shutdown ended cleanly")
	}
	if r := h.do("GET", "/sessions/"+c.SessionID, c.SessionToken, nil); r.status != 410 {
		t.Errorf("session after shutdown: %d", r.status)
	}
	if r := h.do("POST", "/pipes/counter/sessions", "", strings.NewReader(`{}`)); r.status != 503 || r.header.Get("Retry-After") == "" {
		t.Errorf("after shutdown: %d", r.status)
	}
}

func TestMediaTypeChecksOnAttachment(t *testing.T) {
	h := newHarness(t, httpserver.Config{MaxInputBytes: 64})
	o := h.open("validate-email", `{}`)
	if r := h.do("POST", "/sessions/"+o.SessionID+"/inputs/records", o.SessionToken, strings.NewReader("a,b\n"), "Content-Type", "text/csv"); r.status != 415 || r.err.Code != errs.Media {
		t.Errorf("wrong Content-Type: %d %+v", r.status, r.err)
	}
	if r := h.do("GET", "/sessions/"+o.SessionID+"/outputs/valid", o.SessionToken, nil, "Accept", "text/csv"); r.status != 406 || r.err.Code != errs.Media {
		t.Errorf("Accept that does not admit the negotiated type: %d %+v", r.status, r.err)
	}
	if r := h.do("PUT", "/sessions/"+o.SessionID+"/inputs/records", o.SessionToken, strings.NewReader(""), "Content-Type", "application/x-ndjson"); r.status != 405 || r.header.Get("Allow") != "POST" {
		t.Errorf("PUT: %d", r.status)
	}
	// the refusals did not use up the attachments
	valid, rejected := h.get(o, "valid"), h.get(o, "rejected")
	defer valid.Body.Close()
	defer rejected.Body.Close()
	// the server's input limit fails the session with E_RESOURCE
	r := <-h.post(o, "records", strings.NewReader(strings.Repeat("{\"email\":\"a@b\"}\n", 50)))
	if r.status != 413 || r.err.Code != errs.Resource {
		t.Errorf("input over the limit: %d %+v", r.status, r.err)
	}
	if st := h.waitState(o, "failed"); st.Error.Code != errs.Resource {
		t.Errorf("status = %+v", st.Error)
	}
}

func TestServeAndShutdown(t *testing.T) {
	reg := adapter.NewRegistry()
	_, counter, err := fixture.Register(reg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httpserver.New(httpserver.Config{Registry: reg})
	if _, err := srv.AddManifest(context.Background(), counter); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.AddManifest(context.Background(), counter); errs.CodeOf(err) != errs.Duplicate {
		t.Errorf("serving the same id twice: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	base := "http://" + ln.Addr().String()
	tr := &http.Transport{}
	hc := &http.Client{Transport: tr}
	defer tr.CloseIdleConnections()
	resp, err := hc.Post(base+"/pipes/counter/sessions", "application/json", strings.NewReader(`{"parameters":{"count":100000,"delayMs":10}}`))
	if err != nil {
		t.Fatal(err)
	}
	var o opened
	_ = json.NewDecoder(resp.Body).Decode(&o)
	resp.Body.Close()
	req, _ := http.NewRequest("GET", base+"/sessions/"+o.SessionID+"/outputs/out", nil)
	req.Header.Set("Authorization", "Bearer "+o.SessionToken)
	out, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	br := bufio.NewReader(out.Body)
	if _, err := br.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	begin := time.Now()
	cancel() // graceful shutdown: the open stream is aborted, the session cancelled
	if _, err := io.ReadAll(br); err == nil {
		t.Error("the stream of a session cancelled by shutdown ended cleanly")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Serve: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return after shutdown")
	}
	if el := time.Since(begin); el > 5*time.Second {
		t.Errorf("shutdown took %s", el)
	}
}

func TestIsLoopbackAddr(t *testing.T) {
	for addr, want := range map[string]bool{"127.0.0.1:8080": true, "localhost:0": true, "[::1]:80": true, "127.5.5.5:1": true,
		"0.0.0.0:8080": false, ":8080": false, "192.168.1.5:80": false, "example.com:443": false, "[::]:80": false, "nonsense": false} {
		if got := httpserver.IsLoopbackAddr(addr); got != want {
			t.Errorf("IsLoopbackAddr(%q) = %v", addr, got)
		}
	}
}
