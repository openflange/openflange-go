package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/semver"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

// recorder captures status and size for the access log.
type recorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (r *recorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *recorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(p)
	r.bytes += int64(n)
	return n, err
}

// Unwrap lets http.ResponseController reach the connection.
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, e *errs.Error) {
	switch status {
	case http.StatusUnauthorized:
		w.Header().Set("WWW-Authenticate", "Bearer")
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		w.Header().Set("Retry-After", "1")
	}
	writeJSON(w, status, e)
}

// shortPath abbreviates the session id of a path for logs: ids are
// capabilities and are not written out in full.
func (s *Server) shortPath(path string) string {
	rest, ok := strings.CutPrefix(path, s.base+"/sessions/")
	if !ok {
		return path
	}
	id, tail, _ := strings.Cut(rest, "/")
	if len(id) > 6 {
		id = id[:6] + "…"
	}
	if tail != "" {
		tail = "/" + tail
	}
	return s.base + "/sessions/" + id + tail
}

// ServeHTTP implements http.Handler: the seven routes of http/v0.1 §3.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rec := &recorder{ResponseWriter: w}
	h := rec.Header()
	h.Set("Cache-Control", "no-store")
	h.Set("X-Accel-Buffering", "no")
	h.Set("X-Content-Type-Options", "nosniff")
	aborted := true
	defer func() {
		if s.cfg.Log != nil {
			d := time.Since(start)
			s.cfg.Log(Access{Time: start, Method: r.Method, Path: s.shortPath(r.URL.Path), Status: rec.status, Bytes: rec.bytes,
				Duration: d, Millis: d.Milliseconds(), Remote: r.RemoteAddr, Aborted: aborted})
		}
	}()
	s.route(rec, r)
	aborted = false
}

func (s *Server) route(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawQuery != "" || r.URL.ForceQuery {
		writeError(w, http.StatusBadRequest, errs.New(errs.Manifest, "the HTTP Pipe Protocol defines no query parameters").
			WithHint("credentials travel only in the `Authorization: Bearer <token>` header, never in the URL"))
		return
	}
	path, ok := strings.CutPrefix(r.URL.Path, s.base)
	if !ok || !strings.HasPrefix(path, "/") {
		writeError(w, http.StatusNotFound, errs.New(errs.Ref, "no such resource").WithHint("the protocol lives under %s/pipes and %s/sessions", s.base, s.base))
		return
	}
	seg := strings.Split(strings.Trim(path, "/"), "/")
	method := func(allowed ...string) bool {
		for _, m := range allowed {
			if r.Method == m {
				return true
			}
		}
		w.Header().Set("Allow", strings.Join(allowed, ", "))
		writeError(w, http.StatusMethodNotAllowed, errs.New(errs.Protocol, "%s is not allowed on %s (allowed: %s)", r.Method, s.shortPath(r.URL.Path), strings.Join(allowed, ", ")))
		return false
	}
	switch {
	case len(seg) == 1 && seg[0] == "pipes":
		if method(http.MethodGet) && s.authorize(w, r) {
			s.handleList(w, r)
		}
	case len(seg) == 2 && seg[0] == "pipes":
		if method(http.MethodGet) && s.authorize(w, r) {
			s.handleDefinition(w, seg[1])
		}
	case len(seg) == 3 && seg[0] == "pipes" && seg[2] == "sessions":
		if method(http.MethodPost) && s.authorize(w, r) {
			s.handleOpen(w, r, seg[1])
		}
	case len(seg) == 2 && seg[0] == "sessions":
		if method(http.MethodGet, http.MethodDelete) {
			if se := s.session(w, r, seg[1]); se != nil {
				if r.Method == http.MethodDelete {
					s.handleDelete(w, r, se)
				} else {
					writeJSON(w, http.StatusOK, se.status())
				}
			}
		}
	case len(seg) == 4 && seg[0] == "sessions" && seg[2] == "inputs":
		if method(http.MethodPost) {
			if se := s.session(w, r, seg[1]); se != nil {
				s.handleInput(w, r, se, seg[3])
			}
		}
	case len(seg) == 4 && seg[0] == "sessions" && seg[2] == "outputs":
		if method(http.MethodGet) {
			if se := s.session(w, r, seg[1]); se != nil {
				s.handleOutput(w, r, se, seg[3])
			}
		}
	default:
		writeError(w, http.StatusNotFound, errs.New(errs.Ref, "no such resource").WithHint("the protocol lives under %s/pipes and %s/sessions", s.base, s.base))
	}
}

// authorize checks the deployment credential for discovery and session
// creation.
func (s *Server) authorize(w http.ResponseWriter, r *http.Request) bool {
	if s.cfg.Token == "" {
		return true
	}
	if tok, ok := bearer(r); ok && sameToken(tok, s.cfg.Token) {
		return true
	}
	writeError(w, http.StatusUnauthorized, errs.New(errs.Permission, "missing or wrong bearer token").
		WithHint("send `Authorization: Bearer <token>` with the server's token"))
	return false
}

// session finds a session and checks its token: 404 unknown, 410 expired or
// cleaned up, 401 wrong token (a token is valid for its own session only).
func (s *Server) session(w http.ResponseWriter, r *http.Request, id string) *session {
	s.mu.Lock()
	se := s.sessions[id]
	_, gone := s.gone[id]
	s.mu.Unlock()
	if se == nil {
		if gone {
			if r.Method == http.MethodDelete {
				w.WriteHeader(http.StatusGone) // idempotent: already cleaned up
				return nil
			}
			writeError(w, http.StatusGone, errs.New(errs.Timeout, "the session has expired or was cleaned up").
				WithHint("open a new session; terminal sessions are kept for %s", s.cfg.Retention))
			return nil
		}
		writeError(w, http.StatusNotFound, errs.New(errs.Ref, "no such session"))
		return nil
	}
	if tok, ok := bearer(r); !ok || !sameToken(tok, se.token) {
		writeError(w, http.StatusUnauthorized, errs.New(errs.Permission, "missing or wrong session token").
			WithHint("send `Authorization: Bearer <sessionToken>` with the token returned when this session was opened"))
		return nil
	}
	return se
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	type entry struct {
		ID      string `json:"id"`
		Version string `json:"version"`
		Title   string `json:"title,omitempty"`
		URL     string `json:"url"`
	}
	out := struct {
		Spec  string  `json:"spec"`
		Pipes []entry `json:"pipes"`
	}{Spec: Spec, Pipes: []entry{}}
	base := s.publicBase(r)
	for _, p := range s.Pipes() {
		out.Pipes = append(out.Pipes, entry{ID: p.ID, Version: p.Version, Title: p.Title, URL: base + "/pipes/" + p.ID})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) pipe(w http.ResponseWriter, id string) *servedPipe {
	s.mu.Lock()
	sp := s.pipes[id]
	names := append([]string{}, s.order...)
	s.mu.Unlock()
	if sp == nil {
		e := errs.New(errs.Ref, "this server has no pipe %q", id)
		if n := errs.Nearest(id, names); n != "" {
			e = e.WithHint("did you mean %q? `GET %s/pipes` lists the served pipes", n, s.base)
		} else {
			e = e.WithHint("`GET %s/pipes` lists the served pipes", s.base)
		}
		writeError(w, http.StatusNotFound, e)
	}
	return sp
}

func (s *Server) handleDefinition(w http.ResponseWriter, id string) {
	sp := s.pipe(w, id)
	if sp == nil {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(sp.body)
}

// sessionRequest is http-session-request-v0.1.
type sessionRequest struct {
	Version    *string         `json:"version"`
	Inputs     *[]string       `json:"inputs"`
	Outputs    *[]string       `json:"outputs"`
	Parameters map[string]any  `json:"parameters"`
	Formats    *sessionFormats `json:"formats"`
}

type sessionFormats struct {
	Inputs  map[string][]string `json:"inputs"`
	Outputs map[string][]string `json:"outputs"`
}

// jsonValue converts json.Number values to int64 or float64.
func jsonValue(v any) any {
	switch t := v.(type) {
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i
		}
		if f, err := t.Float64(); err == nil && !math.IsInf(f, 0) {
			return f
		}
		return t.String()
	case map[string]any:
		for k, e := range t {
			t[k] = jsonValue(e)
		}
	case []any:
		for i, e := range t {
			t[i] = jsonValue(e)
		}
	}
	return v
}

func decodeSessionRequest(body []byte) (*sessionRequest, *errs.Error) {
	bad := func(format string, args ...any) (*sessionRequest, *errs.Error) {
		return nil, errs.New(errs.Manifest, "invalid session request: "+format, args...).
			WithHint(`expected {"version"?, "inputs"?: [ports], "outputs"?: [ports], "parameters"?: {}, "formats"?: {"inputs": {port: [mediaTypes]}, "outputs": {...}}}`)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return &sessionRequest{}, nil // an empty body opens a session with the required ports
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var raw map[string]json.RawMessage
	if err := dec.Decode(&raw); err != nil {
		return bad("the body is not a JSON object")
	}
	if dec.More() {
		return bad("unexpected data after the JSON object")
	}
	for k := range raw {
		switch k {
		case "version", "inputs", "outputs", "parameters", "formats":
		default:
			if !strings.HasPrefix(k, "x-") {
				return bad("unknown member %q", k)
			}
		}
	}
	req := &sessionRequest{}
	strict := func(data json.RawMessage, into any) error {
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber()
		d.DisallowUnknownFields()
		return d.Decode(into)
	}
	if v, ok := raw["version"]; ok {
		if err := strict(v, &req.Version); err != nil || req.Version == nil || *req.Version == "" {
			return bad("`version` must be a non-empty string")
		}
	}
	for _, k := range []string{"inputs", "outputs"} {
		v, ok := raw[k]
		if !ok {
			continue
		}
		var l []string
		if err := strict(v, &l); err != nil || l == nil {
			return bad("`%s` must be an array of port names", k)
		}
		seen := map[string]bool{}
		for _, name := range l {
			if seen[name] {
				return bad("`%s` names port %q twice", k, name)
			}
			seen[name] = true
		}
		if k == "inputs" {
			req.Inputs = &l
		} else {
			req.Outputs = &l
		}
	}
	if v, ok := raw["parameters"]; ok {
		if err := strict(v, &req.Parameters); err != nil || req.Parameters == nil {
			return bad("`parameters` must be an object")
		}
		jsonValue(req.Parameters)
	}
	if v, ok := raw["formats"]; ok {
		if err := strict(v, &req.Formats); err != nil || req.Formats == nil {
			return bad("`formats` must be {\"inputs\": {port: [mediaTypes]}, \"outputs\": {port: [mediaTypes]}}")
		}
		for _, m := range []map[string][]string{req.Formats.Inputs, req.Formats.Outputs} {
			for name, l := range m {
				if len(l) == 0 {
					return bad("`formats` for port %q must list at least one media type", name)
				}
			}
		}
	}
	return req, nil
}

// negotiate picks the first media type of the client's list (or the port's
// default) that the port supports.
func negotiate(p *manifest.Port, offered []string) (string, bool) {
	supported := p.Media()
	if len(offered) == 0 {
		return supported[0], true
	}
	for _, o := range offered {
		c := stream.CanonicalMediaType(o)
		for _, sup := range supported {
			if stream.CanonicalMediaType(sup) == c {
				return o, true
			}
		}
	}
	return "", false
}

func (s *Server) handleOpen(w http.ResponseWriter, r *http.Request, pipeID string) {
	sp := s.pipe(w, pipeID)
	if sp == nil {
		return
	}
	if ct := r.Header.Get("Content-Type"); ct != "" && !strings.HasPrefix(strings.ToLower(strings.TrimSpace(ct)), "application/json") {
		writeError(w, http.StatusUnsupportedMediaType, errs.New(errs.Media, "a session request is application/json, not %s", ct))
		return
	}
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(15 * time.Second))
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.cfg.MaxRequestBytes))
	_ = http.NewResponseController(w).SetReadDeadline(time.Time{})
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, errs.New(errs.Resource, "the session request exceeds %d bytes", s.cfg.MaxRequestBytes))
			return
		}
		writeError(w, http.StatusBadRequest, errs.New(errs.Manifest, "the session request could not be read"))
		return
	}
	req, rerr := decodeSessionRequest(body)
	if rerr != nil {
		writeError(w, http.StatusBadRequest, rerr)
		return
	}
	m := sp.manifest
	if req.Version != nil {
		ok, verr := semver.Satisfies(m.Version, *req.Version)
		if verr != nil {
			writeError(w, http.StatusBadRequest, errs.New(errs.Manifest, "invalid session request: `version` %q is neither a version nor a range", *req.Version))
			return
		}
		if !ok {
			writeError(w, http.StatusConflict, errs.New(errs.Unsupported, "this server serves %s %s, which does not satisfy the requested version %q", m.ID, m.Version, *req.Version).
				WithDetail("served", m.Version).WithHint("re-resolve the reference (`openflange update`) or ask for a range that admits %s", m.Version))
			return
		}
	}
	// enabled ports
	enabled := func(dir string, listed *[]string, decl map[string]*manifest.Port, order []string) (map[string]bool, *errs.Error, int) {
		on := map[string]bool{}
		if listed == nil {
			for _, name := range order {
				if decl[name].Required {
					on[name] = true
				}
			}
			return on, nil, 0
		}
		for _, name := range *listed {
			if decl[name] == nil {
				e := errs.New(errs.Manifest, "invalid session request: pipe %s has no %s %q", m.ID, dir, name).WithPort(name)
				if n := errs.Nearest(name, order); n != "" {
					e = e.WithHint("did you mean %q?", n)
				}
				return nil, e, http.StatusBadRequest
			}
			on[name] = true
		}
		for _, name := range order {
			if decl[name].Required && !on[name] {
				return nil, errs.New(errs.Unconnected, "required %s %q was omitted from the session", dir, name).WithPort(name).
					WithHint("list every required port; a required output you do not need must still be read to its end"), http.StatusUnprocessableEntity
			}
		}
		return on, nil, 0
	}
	inOn, e, code := enabled("input", req.Inputs, m.Inputs, m.InputOrder)
	if e != nil {
		writeError(w, code, e)
		return
	}
	outOn, e, code := enabled("output", req.Outputs, m.Outputs, m.OutputOrder)
	if e != nil {
		writeError(w, code, e)
		return
	}
	// media negotiation
	var fin, fout map[string][]string
	if req.Formats != nil {
		fin, fout = req.Formats.Inputs, req.Formats.Outputs
		for name := range fin {
			if m.Inputs[name] == nil {
				writeError(w, http.StatusBadRequest, errs.New(errs.Manifest, "invalid session request: `formats.inputs` names %q, which is not an input of %s", name, m.ID))
				return
			}
		}
		for name := range fout {
			if m.Outputs[name] == nil {
				writeError(w, http.StatusBadRequest, errs.New(errs.Manifest, "invalid session request: `formats.outputs` names %q, which is not an output of %s", name, m.ID))
				return
			}
		}
	}
	se := &session{srv: s, id: randomID(18), token: randomID(32), pipe: sp, state: statePending,
		inputs: map[string]*port{}, outputs: map[string]*port{}, runDone: make(chan struct{})}
	opts := s.options()
	for _, name := range m.InputOrder {
		if !inOn[name] {
			opts.DisconnectedInputs = append(opts.DisconnectedInputs, name)
			continue
		}
		media, ok := negotiate(m.Inputs[name], fin[name])
		if !ok {
			writeError(w, http.StatusUnsupportedMediaType, errs.New(errs.Media, "input %q accepts %s; the client offered %s", name,
				strings.Join(m.Inputs[name].Media(), ", "), strings.Join(fin[name], ", ")).WithPort(name))
			return
		}
		se.inputs[name] = &port{name: name, input: true, media: media, pipe: stream.NewPipe(s.cfg.PortBuffer)}
	}
	for _, name := range m.OutputOrder {
		if !outOn[name] {
			opts.DisabledOutputs = append(opts.DisabledOutputs, name)
			continue
		}
		media, ok := negotiate(m.Outputs[name], fout[name])
		if !ok {
			writeError(w, http.StatusNotAcceptable, errs.New(errs.Media, "output %q is available as %s; the client accepts %s", name,
				strings.Join(m.Outputs[name].Media(), ", "), strings.Join(fout[name], ", ")).WithPort(name))
			return
		}
		se.outputs[name] = &port{name: name, media: media, pipe: stream.NewPipe(s.cfg.PortBuffer)}
	}
	opts.Params = req.Parameters
	plan, cerr := sp.compile(r.Context(), opts)
	if cerr != nil {
		list := errs.Flatten(cerr, errs.Runtime)
		first := list[0]
		for _, e := range list {
			if e.Code == errs.Param {
				first = e
				break
			}
		}
		out := errs.New(first.Code, "%s", first.Message)
		out.Hint, out.Details = first.Hint, first.Details
		status := http.StatusInternalServerError
		if first.Code == errs.Param {
			status = http.StatusBadRequest
		}
		writeError(w, status, out)
		return
	}
	se.plan = plan

	s.mu.Lock()
	switch {
	case s.closed:
		s.mu.Unlock()
		writeError(w, http.StatusServiceUnavailable, errs.New(errs.Resource, "the server is shutting down"))
		return
	case s.open >= s.cfg.MaxSessions:
		s.mu.Unlock()
		writeError(w, http.StatusTooManyRequests, errs.New(errs.Resource, "the server already has %d open sessions", s.cfg.MaxSessions).
			WithHint("retry later; sessions end when their streams end or when they are deleted"))
		return
	}
	se.ctx, se.cancel = context.WithCancel(s.baseCtx)
	se.open = true
	s.open++
	s.sessions[se.id] = se
	se.mu.Lock()
	se.setTimer(s.cfg.IdleTTL, se.expire)
	expires := se.expires
	se.mu.Unlock()
	s.mu.Unlock()

	base := s.publicBase(r) + "/sessions/" + se.id
	type urls struct {
		Self    string            `json:"self"`
		Inputs  map[string]string `json:"inputs"`
		Outputs map[string]string `json:"outputs"`
	}
	type formats struct {
		Inputs  map[string]string `json:"inputs"`
		Outputs map[string]string `json:"outputs"`
	}
	resp := struct {
		SessionID    string  `json:"sessionId"`
		SessionToken string  `json:"sessionToken"`
		ExpiresAt    string  `json:"expiresAt"`
		URLs         urls    `json:"urls"`
		Formats      formats `json:"formats"`
	}{SessionID: se.id, SessionToken: se.token, ExpiresAt: expires.UTC().Format(time.RFC3339),
		URLs:    urls{Self: base, Inputs: map[string]string{}, Outputs: map[string]string{}},
		Formats: formats{Inputs: map[string]string{}, Outputs: map[string]string{}}}
	for name, p := range se.inputs {
		resp.URLs.Inputs[name] = base + "/inputs/" + name
		resp.Formats.Inputs[name] = p.media
	}
	for name, p := range se.outputs {
		resp.URLs.Outputs[name] = base + "/outputs/" + name
		resp.Formats.Outputs[name] = p.media
	}
	w.Header().Set("Location", s.base+"/sessions/"+se.id)
	writeJSON(w, http.StatusCreated, resp)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request, se *session) {
	se.finish(stateCancelled, errs.New(errs.Cancelled, "the session was cancelled by the client"))
	// resources are released in bounded time: wait for the pipe to stop
	select {
	case <-se.runDone:
	case <-time.After(10 * time.Second):
	case <-r.Context().Done():
	}
	w.WriteHeader(http.StatusNoContent)
}

// sessionGone answers an attachment that cannot proceed because the session
// ended: the session's own error when it failed.
func sessionGone(w http.ResponseWriter, se *session) {
	se.mu.Lock()
	state, e := se.state, se.err
	se.mu.Unlock()
	switch {
	case state == stateFailed && e != nil:
		writeError(w, http.StatusInternalServerError, e)
	case e != nil:
		writeError(w, http.StatusConflict, e)
	default:
		writeError(w, http.StatusConflict, errs.New(errs.Cancelled, "the session was cancelled"))
	}
}

type countingBody struct {
	r     io.Reader
	n     int64
	limit int64
	err   error // how the body ended, if not cleanly
	over  bool
}

func (c *countingBody) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	if c.limit > 0 && c.n > c.limit {
		c.over = true
		return 0, errors.New("input limit exceeded")
	}
	if err != nil && err != io.EOF {
		c.err = err
	}
	return n, err
}

// handleInput reads one input stream from the request body as the pipe
// consumes it and answers 204 at its end.
func (s *Server) handleInput(w http.ResponseWriter, r *http.Request, se *session, name string) {
	se.mu.Lock()
	p := se.inputs[name]
	se.mu.Unlock()
	if p != nil {
		if ct := r.Header.Get("Content-Type"); ct == "" || stream.CanonicalMediaType(ct) != stream.CanonicalMediaType(p.media) {
			writeError(w, http.StatusUnsupportedMediaType, errs.New(errs.Media, "input %q was negotiated as %s; send it as the Content-Type", name, p.media).WithPort(name))
			return
		}
	}
	p, e, code := se.attach(name, true)
	if e != nil {
		writeError(w, code, e)
		return
	}
	rc := http.NewResponseController(w)
	// a session that ends must not leave this handler blocked on the client
	unblock := context.AfterFunc(se.ctx, func() { _ = rc.SetReadDeadline(time.Now()) })
	defer unblock()
	body := &countingBody{r: r.Body, limit: s.cfg.MaxInputBytes}
	dec := stream.NewDecoder(p.media, body)
	discard := false
	for {
		b, err := dec.Read(se.ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			switch {
			case se.ctx.Err() != nil: // the session ended while the input was open
				sessionGone(w, se)
			case body.over:
				e := errs.New(errs.Resource, "input %q exceeds the server's limit of %d bytes", name, s.cfg.MaxInputBytes).WithPort(name)
				se.finish(stateFailed, e)
				writeError(w, http.StatusRequestEntityTooLarge, e)
			case body.err == nil && errs.CodeOf(err) == errs.Format:
				e := errs.As(err, errs.Format).WithPort(name)
				se.finish(stateFailed, e)
				writeError(w, http.StatusBadRequest, e)
			default: // the client went away mid-stream
				se.finish(stateCancelled, errs.New(errs.Cancelled, "the client disconnected from input %q before the end of the stream", name).WithPort(name))
				panic(http.ErrAbortHandler)
			}
			return
		}
		p.count.Add(b)
		if discard {
			continue
		}
		if werr := p.pipe.Write(se.ctx, b); werr != nil {
			if errors.Is(werr, stream.ErrClosed) {
				discard = true // the pipe finished without needing the rest
				continue
			}
			sessionGone(w, se)
			return
		}
	}
	p.pipe.Close()
	se.mu.Lock()
	p.ended = true
	se.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// handleOutput streams one output as the response body. The response ends
// normally at the end of the stream; when the session fails or is cancelled
// the connection is aborted, so that a truncated stream cannot be mistaken
// for a complete one.
func (s *Server) handleOutput(w http.ResponseWriter, r *http.Request, se *session, name string) {
	se.mu.Lock()
	p := se.outputs[name]
	se.mu.Unlock()
	if p != nil {
		if acc := r.Header.Get("Accept"); acc != "" && !accepts(acc, p.media) {
			writeError(w, http.StatusNotAcceptable, errs.New(errs.Media, "output %q was negotiated as %s, which the Accept header does not admit", name, p.media).WithPort(name))
			return
		}
	}
	p, e, code := se.attach(name, false)
	if e != nil {
		writeError(w, code, e)
		return
	}
	ctx, cancel := context.WithCancel(se.ctx)
	defer cancel()
	defer context.AfterFunc(r.Context(), cancel)()
	rc := http.NewResponseController(w)
	h := w.Header()
	h.Set("Content-Type", p.media)
	h.Set("Trailer", StatusTrailer)
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush() // the status line says only that streaming began
	enc := stream.NewEncoder(p.media, w)
	abort := func(disconnected bool) {
		if disconnected {
			se.finish(stateCancelled, errs.New(errs.Cancelled, "the client disconnected from output %q before the end of the stream", name).WithPort(name))
		}
		panic(http.ErrAbortHandler)
	}
	for {
		b, err := p.pipe.Read(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			abort(se.ctx.Err() == nil && r.Context().Err() != nil)
		}
		if err := enc.Write(ctx, b); err != nil {
			abort(se.ctx.Err() == nil)
		}
		p.count.Add(b)
		if err := rc.Flush(); err != nil {
			abort(se.ctx.Err() == nil)
		}
	}
	se.mu.Lock()
	p.ended = true
	se.mu.Unlock()
	se.maybeComplete()
	h.Set(StatusTrailer, stateCompleted)
}

// accepts reports whether an Accept header admits the media type.
func accepts(header, media string) bool {
	want := stream.CanonicalMediaType(media)
	major, _, _ := strings.Cut(want, "/")
	for _, part := range strings.Split(header, ",") {
		mt, params, _ := strings.Cut(strings.TrimSpace(part), ";")
		mt = strings.ToLower(strings.TrimSpace(mt))
		if q := strings.TrimSpace(params); strings.HasPrefix(q, "q=") {
			if f, err := strconv.ParseFloat(strings.TrimPrefix(q, "q="), 64); err == nil && f == 0 {
				continue
			}
		}
		if mt == "*/*" || mt == major+"/*" || stream.CanonicalMediaType(mt) == want {
			return true
		}
	}
	return false
}
