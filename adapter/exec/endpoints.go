package exec

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/stream"
)

// Endpoints is the baseline transport for additional ports
// (openflange.org/cli/v0.1 §6) and for usage reporting (§5.3): one
// authenticated HTTP listener on 127.0.0.1 per node execution. The executable GETs each additional input
// (the response body is the stream) and POSTs each additional output (the
// request body is the stream), sending `Authorization: Bearer <token>`.
//
// The listener is bound on an ephemeral loopback port before the process
// starts and is closed, with every open connection, when the process has
// exited. The token has 256 bits of entropy, is scoped to one node execution
// and is only ever written to the 0600 configuration file. Requests whose
// Host header is not the loopback address the listener is bound to are
// refused, so a web page cannot reach an endpoint through DNS rebinding.
type Endpoints struct{}

// NewEndpoints returns the loopback HTTP transport.
func NewEndpoints() *Endpoints { return &Endpoints{} }

type epPort struct {
	name     string
	input    bool
	media    string
	attached atomic.Bool
}

type epSession struct {
	n     *adapter.Node
	io    *adapter.IO
	token string
	base  string
	hosts map[string]bool
	ports map[string]*epPort // "inputs/<name>" | "outputs/<name>"
	srv   *http.Server
	ln    net.Listener

	ctx      context.Context // every handler
	cancel   context.CancelFunc
	inCtx    context.Context // input handlers; cancelled when the process has exited
	inCancel context.CancelFunc

	mu       sync.Mutex
	idle     *sync.Cond // signalled when active drops to zero
	active   int        // handlers currently serving an attachment
	err      error
	closing  bool
	served   chan struct{}
	stopOnce sync.Once
}

func (s *epSession) waitHandlers() {
	s.mu.Lock()
	for s.active > 0 {
		s.idle.Wait()
	}
	s.mu.Unlock()
}

func (s *epSession) handlerDone() {
	s.mu.Lock()
	s.active--
	if s.active == 0 {
		s.idle.Broadcast()
	}
	s.mu.Unlock()
}

func newEndpointToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// Start implements ExtraPorts.
func (e *Endpoints) Start(ctx context.Context, n *adapter.Node, nio *adapter.IO, inputs, outputs []string) (ExtraSession, error) {
	for _, name := range inputs {
		if len(nio.Ins(name)) > 1 {
			return nil, errs.New(errs.Unsupported, "input %q of %s has several producers; an endpoint carries exactly one stream", name, n.Manifest.ID).
				WithPort(name).WithHint("combine the producers with `std:merge` first")
		}
	}
	token, err := newEndpointToken()
	if err != nil {
		return nil, errs.New(errs.Runtime, "cannot generate the endpoint token")
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, errs.New(errs.Runtime, "cannot bind a loopback listener for the additional ports of %s", n.Manifest.ID)
	}
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	s := &epSession{n: n, io: nio, token: token, ln: ln, base: "http://127.0.0.1:" + port,
		hosts:  map[string]bool{"127.0.0.1:" + port: true, "localhost:" + port: true, "[::1]:" + port: true},
		ports:  map[string]*epPort{},
		served: make(chan struct{})}
	s.idle = sync.NewCond(&s.mu)
	s.ctx, s.cancel = context.WithCancel(ctx)
	s.inCtx, s.inCancel = context.WithCancel(s.ctx)
	for _, name := range inputs {
		s.ports["inputs/"+name] = &epPort{name: name, input: true, media: orDefault(n.Inputs[name].MediaType, n.Manifest.Inputs[name].Media()[0])}
	}
	for _, name := range outputs {
		s.ports["outputs/"+name] = &epPort{name: name, media: orDefault(n.Outputs[name].MediaType, n.Manifest.Outputs[name].Media()[0])}
	}
	s.srv = &http.Server{Handler: s, ReadHeaderTimeout: 10 * time.Second, MaxHeaderBytes: 16 << 10,
		BaseContext: func(net.Listener) context.Context { return s.ctx }}
	go func() {
		defer close(s.served)
		_ = s.srv.Serve(ln)
	}()
	// cancellation aborts the endpoint connections (cli/v0.1 §7(4))
	context.AfterFunc(s.ctx, s.stop)
	return s, nil
}

func (s *epSession) stop() { s.stopOnce.Do(func() { _ = s.srv.Close() }) }

// UsageURL implements UsageSession: every session accepts usage counters.
func (s *epSession) UsageURL() string { return s.base + usagePath }

const (
	usagePath = "/usage"
	// maxUsageBody bounds one usage report.
	maxUsageBody = 64 << 10
)

// serveUsage accepts usage counters (cli/v0.1 section 5.3): the body is one
// or more JSON objects whose members are numbers (summed per member name in
// the node's run report) or short strings (labels such as a model name; the
// last value wins). The payload is never logged and never echoed; a refused
// report does not affect the run.
func (s *epSession) serveUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		epError(w, http.StatusMethodNotAllowed, errs.New(errs.Protocol, "the usage endpoint accepts POST only"))
		return
	}
	if ct := r.Header.Get("Content-Type"); stream.CanonicalMediaType(ct) != "application/json" && stream.CanonicalMediaType(ct) != stream.MediaNDJSON {
		epError(w, http.StatusUnsupportedMediaType, errs.New(errs.Media, "the usage endpoint expects Content-Type application/json"))
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxUsageBody+1))
	if err != nil {
		epError(w, http.StatusBadRequest, errs.New(errs.Protocol, "the usage report was cut off"))
		return
	}
	if len(body) > maxUsageBody {
		epError(w, http.StatusRequestEntityTooLarge, errs.New(errs.Resource, "a usage report is at most %d bytes", maxUsageBody))
		return
	}
	reports, perr := parseUsage(body)
	if perr != nil {
		epError(w, http.StatusBadRequest, perr)
		return
	}
	for _, u := range reports {
		s.io.ReportUsage(u)
	}
	w.WriteHeader(http.StatusNoContent)
}

// parseUsage decodes one or more JSON objects of usage counters. The error
// names positions and member counts only, never values.
func parseUsage(body []byte) ([]map[string]any, *errs.Error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var out []map[string]any
	for {
		var raw any
		if err := dec.Decode(&raw); err == io.EOF {
			break
		} else if err != nil {
			return nil, errs.New(errs.Format, "usage report %d is not valid JSON", len(out)+1)
		}
		obj, ok := raw.(map[string]any)
		if !ok {
			return nil, errs.New(errs.Format, "usage report %d is not a JSON object", len(out)+1).
				WithHint("POST an object of counters such as {\"requests\": 1, \"inputTokens\": 1200}")
		}
		if len(obj) > 64 {
			return nil, errs.New(errs.Resource, "usage report %d has more than 64 members", len(out)+1)
		}
		u := make(map[string]any, len(obj))
		for k, v := range obj {
			switch t := v.(type) {
			case json.Number:
				if i, err := t.Int64(); err == nil {
					u[k] = i
				} else if f, err := t.Float64(); err == nil && !math.IsInf(f, 0) && !math.IsNaN(f) {
					u[k] = f
				} else {
					return nil, errs.New(errs.Format, "usage report %d: a counter is not a finite number", len(out)+1)
				}
			case string:
				if len(t) > 256 {
					return nil, errs.New(errs.Resource, "usage report %d: a label is longer than 256 bytes", len(out)+1)
				}
				u[k] = t
			default:
				return nil, errs.New(errs.Format, "usage report %d: members must be numbers (counters) or strings (labels)", len(out)+1)
			}
		}
		out = append(out, u)
	}
	if len(out) == 0 {
		return nil, errs.New(errs.Format, "the usage report is empty")
	}
	return out, nil
}

// Port implements ExtraSession.
func (s *epSession) Port(name string) PortConfig {
	if p, ok := s.ports["inputs/"+name]; ok {
		return PortConfig{Enabled: true, Transport: "http", URL: s.base + "/inputs/" + name, MediaType: p.media}
	}
	if p, ok := s.ports["outputs/"+name]; ok {
		return PortConfig{Enabled: true, Transport: "http", URL: s.base + "/outputs/" + name, MediaType: p.media}
	}
	return PortConfig{}
}

// Token implements ExtraSession.
func (s *epSession) Token() string { return s.token }

func (s *epSession) fail(err error) {
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}

// Finish implements ExtraSession. After a clean exit it lets output requests
// that are still being read run to their end (their data is already in
// flight), releases inputs that were not read to the end, and reports the
// first transport error. After a failed exit or a cancellation nothing is
// waited for: Close aborts every connection.
func (s *epSession) Finish(ctx context.Context, procErr error) error {
	if procErr != nil || ctx.Err() != nil {
		return nil
	}
	s.inCancel()
	s.waitHandlers() // a cancelled ctx closes the server, which ends every handler
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// A connected input the program never fetched is discarded (cli/v0.1
	// 6.3, rule 3) — legal, but never silently: a script that reads only
	// standard input does not see its other inputs.
	var unread []string
	for _, p := range s.ports {
		if p.input && !p.attached.Load() && s.io.Connected(p.name) {
			unread = append(unread, p.name)
		}
	}
	sort.Strings(unread)
	for _, name := range unread {
		s.io.Logf("warn", "input %q of %s is connected but the program never read it from its endpoint (GET inputs.%s.url in OPENFLANGE_CONFIG); its stream was discarded. Only the first-declared input of a script, or the `stdin` port of an executable, arrives on standard input",
			name, s.n.Manifest.ID, name)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close implements ExtraSession: the listener and every connection are
// closed and all handler goroutines have returned when it returns. The token
// is useless from that moment.
func (s *epSession) Close() error {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	s.cancel()
	s.stop()
	<-s.served
	s.waitHandlers()
	return nil
}

func epError(w http.ResponseWriter, status int, e *errs.Error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(e)
}

// trackedBody remembers how the request body ended.
type trackedBody struct {
	r   io.Reader
	err error
}

func (t *trackedBody) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if err != nil && err != io.EOF {
		t.err = err
	}
	return n, err
}

// ServeHTTP serves one attachment.
func (s *epSession) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.hosts[strings.ToLower(r.Host)] {
		epError(w, http.StatusForbidden, errs.New(errs.Permission, "this endpoint only answers requests addressed to its loopback address"))
		return
	}
	auth := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(auth) <= len(prefix) || !strings.EqualFold(auth[:len(prefix)], prefix) ||
		subtle.ConstantTimeCompare([]byte(strings.TrimSpace(auth[len(prefix):])), []byte(s.token)) != 1 {
		w.Header().Set("WWW-Authenticate", "Bearer")
		epError(w, http.StatusUnauthorized, errs.New(errs.Permission, "missing or wrong bearer token").
			WithHint("send `Authorization: Bearer <token>` with the token from the file named by OPENFLANGE_CONFIG"))
		return
	}
	if r.URL.Path == usagePath {
		s.serveUsage(w, r)
		return
	}
	p := s.ports[strings.TrimPrefix(r.URL.Path, "/")]
	if p == nil {
		epError(w, http.StatusNotFound, errs.New(errs.Ref, "no enabled port at %s", r.URL.Path).
			WithHint("use the `url` of an enabled port from the file named by OPENFLANGE_CONFIG; disabled ports have no endpoint"))
		return
	}
	want := http.MethodPost
	if p.input {
		want = http.MethodGet
	}
	if r.Method != want {
		w.Header().Set("Allow", want)
		dir := "an output: POST the stream as the request body"
		if p.input {
			dir = "an input: GET it and read the response body"
		}
		epError(w, http.StatusMethodNotAllowed, errs.New(errs.Protocol, "port %q is %s", p.name, dir).WithPort(p.name))
		return
	}
	if !p.input {
		if ct := r.Header.Get("Content-Type"); ct == "" || stream.CanonicalMediaType(ct) != stream.CanonicalMediaType(p.media) {
			epError(w, http.StatusUnsupportedMediaType, errs.New(errs.Media, "output %q expects Content-Type %s", p.name, p.media).WithPort(p.name))
			return
		}
	}
	s.mu.Lock()
	closing := s.closing
	if !closing {
		if !p.attached.CompareAndSwap(false, true) {
			s.mu.Unlock()
			epError(w, http.StatusConflict, errs.New(errs.Protocol, "port %q already has an attachment; exactly one is accepted and there is no reconnect", p.name).WithPort(p.name))
			return
		}
		s.active++
	}
	s.mu.Unlock()
	if closing {
		epError(w, http.StatusServiceUnavailable, errs.New(errs.Cancelled, "the node execution has ended"))
		return
	}
	defer s.handlerDone()
	if p.input {
		s.serveInput(w, r, p)
	} else {
		s.serveOutput(w, r, p)
	}
}

// serveInput streams io.In(port) as the response body. End of the body is
// end of the stream; an upstream failure aborts the connection so that a
// truncated stream cannot be mistaken for a complete one.
func (s *epSession) serveInput(w http.ResponseWriter, r *http.Request, p *epPort) {
	ctx, cancel := context.WithCancel(s.inCtx)
	defer cancel()
	defer context.AfterFunc(r.Context(), cancel)()
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", p.media)
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush()
	enc := stream.NewEncoder(p.media, w)
	in := s.io.In(p.name)
	for {
		b, err := in.Read(ctx)
		if err == io.EOF {
			return
		}
		if err != nil {
			if ctx.Err() == nil {
				s.fail(errs.As(err, errs.Runtime).WithPort(p.name))
			}
			panic(http.ErrAbortHandler)
		}
		if err := enc.Write(ctx, b); err != nil {
			// the executable stopped reading: like unread stdin, the rest is
			// discarded and the exit status decides
			panic(http.ErrAbortHandler)
		}
		if err := rc.Flush(); err != nil {
			panic(http.ErrAbortHandler)
		}
	}
}

// serveOutput reads the request body into io.Out(port) as it arrives; a full
// downstream pipe blocks the read, which is the backpressure. 204 follows the
// end of the body. A body that ends abnormally fails the node (E_PROTOCOL).
func (s *epSession) serveOutput(w http.ResponseWriter, r *http.Request, p *epPort) {
	ctx := s.ctx
	body := &trackedBody{r: r.Body}
	dec := stream.NewDecoder(p.media, body)
	out := s.io.Out(p.name)
	discard := false
	for {
		b, err := dec.Read(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			switch {
			case ctx.Err() != nil:
			case body.err == nil && errs.CodeOf(err) == errs.Format:
				e := errs.As(err, errs.Format).WithPort(p.name)
				s.fail(e)
				epError(w, http.StatusBadRequest, e)
				return
			default:
				s.fail(errs.New(errs.Protocol, "output %q ended abnormally: the POST body was cut off before its end", p.name).WithPort(p.name).
					WithHint("the executable must finish the request body (final chunk) and wait for the 204 before exiting"))
			}
			panic(http.ErrAbortHandler)
		}
		if discard {
			continue
		}
		if err := out.Write(ctx, b); err != nil {
			if errors.Is(err, stream.ErrClosed) {
				discard = true // no consumer wants more; drain so the executable is not disturbed
				continue
			}
			if ctx.Err() == nil {
				s.fail(errs.As(err, errs.Runtime).WithPort(p.name))
			}
			panic(http.ErrAbortHandler)
		}
	}
	w.WriteHeader(http.StatusNoContent)
}
