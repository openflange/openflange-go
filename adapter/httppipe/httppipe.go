// Package httppipe is the HTTP Pipe Protocol client adapter
// (openflange.org/http/v0.1): it runs a node whose implementation is
// `type: http` — or whose pipe was referenced as `https://host/base/pipes/<id>`
// — on a remote server.
//
// For one node execution the adapter discovers the remote definition and
// verifies that it satisfies the local contract, opens a session, attaches
// every enabled output (GET) and input (POST) concurrently — it never waits
// for the response to an input before reading outputs — and finally consults
// the session status, which is the authoritative outcome. A session that did
// not complete fails the node with the remote's structured error, and the
// session is DELETEd whenever the node fails or is cancelled.
//
// Security. Record data leaves the machine: the node needs the `network`
// grant for the server's host:port and `remoteData` for its host, and the
// adapter refuses to run without them. Requests go through the bounded,
// SSRF-safe client of this module: HTTPS only (plain HTTP for loopback
// only, so a bearer token is never sent in clear text to another host), no
// connections to private address ranges for public names, and no redirects
// at all on requests that carry credentials or a stream. The bearer
// credential comes from a secret — the single secret the pipe declares, or
// Adapter.Credentials — never from a parameter, and is never logged.
package httppipe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safehttp"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

// Limits and timeouts.
const (
	// MaxJSONBytes bounds every JSON response read from a server.
	MaxJSONBytes = 1 << 20
	// DefaultRequestTimeout bounds the non-streaming requests (definition,
	// session creation, status, DELETE).
	DefaultRequestTimeout = 30 * time.Second
	// settleTimeout is how long the adapter waits for a server to report a
	// terminal state after every stream has ended.
	settleTimeout = 15 * time.Second
)

// Adapter runs nodes on remote HTTP Pipe Protocol servers.
type Adapter struct {
	// Credentials returns the bearer token for a server, identified by its
	// lower-case "host:port", for nodes whose pipe declares no secret (for
	// example pipes referenced by URL). It is consulted once per node
	// execution. May be nil.
	Credentials func(hostport string) (token string, ok bool)
	// RequestTimeout bounds non-streaming requests (default
	// DefaultRequestTimeout).
	RequestTimeout time.Duration
	// IdleTimeout, when positive, cancels the session if no stream makes any
	// progress for that long (E_TIMEOUT). Default: no idle timeout, because
	// a pipe may legitimately be quiet for a long time.
	IdleTimeout time.Duration
}

// New returns the adapter with defaults.
func New() *Adapter { return &Adapter{} }

// Name implements adapter.Adapter.
func (a *Adapter) Name() string { return "http" }

// Supports implements adapter.Adapter.
func (a *Adapter) Supports(impl *manifest.Implementation) bool { return impl.Type == manifest.ImplHTTP }

// Location implements adapter.Adapter.
func (a *Adapter) Location(*manifest.Implementation) adapter.Location { return adapter.RemoteHTTP }

// Capabilities implements adapter.Adapter.
func (a *Adapter) Capabilities() []adapter.Capability {
	return []adapter.Capability{{Adapter: "http", Type: manifest.ImplHTTP, Location: adapter.RemoteHTTP, Available: true,
		Detail: "HTTP Pipe Protocol client (openflange.org/http/v0.1); HTTPS, or HTTP to loopback"}}
}

type prepared struct {
	base     string // {base} without a trailing slash
	pipe     string
	hostport string
	host     string
	loopback bool
	secret   string // name of the declared secret holding the bearer token ("" = none)
}

// Target describes where a node with an http implementation runs.
func target(m *manifest.Manifest) (*prepared, error) {
	im := m.Implementation
	u, err := safehttp.CheckURL(im.URL)
	if err != nil {
		e := errs.As(err, errs.Permission)
		return nil, errs.New(errs.Permission, "pipe %q: %s", m.ID, e.Message).
			WithHint("a remote pipe is reached over https; plain http is accepted for loopback addresses only, so that credentials and data are never sent in clear text")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, errs.New(errs.Manifest, "pipe %q: the server URL must not have a query string or fragment", m.ID)
	}
	p := &prepared{base: strings.TrimRight(u.Scheme+"://"+u.Host+u.EscapedPath(), "/"), pipe: im.Pipe, hostport: safehttp.HostPort(u),
		host: strings.ToLower(u.Hostname()), loopback: safehttp.IsLoopbackHost(u.Hostname())}
	if p.pipe == "" {
		p.pipe = m.ID
	}
	if !manifest.ValidID(p.pipe) {
		return nil, errs.New(errs.Manifest, "pipe %q: %q is not a valid remote pipe id", m.ID, p.pipe)
	}
	switch secrets := m.Permissions.Secrets; len(secrets) {
	case 0:
	case 1:
		p.secret = secrets[0]
	default:
		return nil, errs.New(errs.Unsupported, "pipe %q declares %d secrets; an http pipe has at most one, the bearer token for its server", m.ID, len(secrets)).
			WithHint("declare only the credential under `permissions.secrets`")
	}
	return p, nil
}

// Check validates the node without contacting the server: the URL, the
// transport-security rule, the grants and the port shapes.
func (a *Adapter) Check(ctx context.Context, n *adapter.Node) error {
	p, err := target(n.Manifest)
	if err != nil {
		return err
	}
	var missing []string
	if !manifest.HostAllowed(n.Grants.Network, p.hostport) {
		missing = append(missing, "--grant network="+p.hostport)
	}
	if !manifest.HostAllowed(n.Grants.RemoteData, p.host) {
		missing = append(missing, "--grant remoteData="+p.host)
	}
	if len(missing) > 0 {
		return errs.New(errs.Permission, "pipe %q runs on %s and sends record data there, which was not granted", n.Manifest.ID, p.hostport).
			WithHint("grant it with `%s` (or the node's `grants: {network: [%s], remoteData: [%s]}`)", strings.Join(missing, " "), p.hostport, p.host)
	}
	for name, in := range n.Inputs {
		if in.Enabled && in.Producers > 1 {
			return errs.New(errs.Unsupported, "input %q of remote pipe %q has %d producers; a remote input carries exactly one stream", name, n.Manifest.ID, in.Producers).
				WithPort(name).WithHint("combine the producers with `std:merge` first")
		}
	}
	n.Prepared = p
	return nil
}

// remoteError is the structured error of an error response.
func remoteError(resp *http.Response, body []byte) *errs.Error {
	var e struct {
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Port    string         `json:"port"`
		Hint    string         `json:"hint"`
		Details map[string]any `json:"details"`
	}
	if json.Unmarshal(body, &e) == nil && validCode(e.Code) && e.Message != "" {
		out := errs.New(errs.Code(e.Code), "%s", clip(e.Message, 500))
		out.Port, out.Hint = e.Port, clip(e.Hint, 300)
		return out
	}
	return nil
}

var codeRe = regexp.MustCompile(`^E_[A-Z][A-Z_]{1,30}$`)

func validCode(c string) bool { return codeRe.MatchString(c) }

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// call is one node execution against one server.
type call struct {
	a       *Adapter
	n       *adapter.Node
	io      *adapter.IO
	p       *prepared
	short   *safehttp.Client // bounded JSON requests
	streams *safehttp.Client // streaming attachments
	token   string           // deployment credential ("" = none)
	auth    string           // token for session requests
	timeout time.Duration
}

func (c *call) where() string { return c.p.pipe + " on " + c.p.hostport }

// json performs a bounded JSON request and returns status and body.
func (c *call) json(ctx context.Context, method, url, token string, body []byte) (*http.Response, []byte, error) {
	rctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(rctx, method, url, rd)
	if err != nil {
		return nil, nil, errs.New(errs.Protocol, "cannot build a request for remote pipe %s", c.where())
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.short.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		if rctx.Err() != nil {
			return nil, nil, errs.New(errs.Timeout, "remote pipe %s did not answer %s within %s", c.where(), method, c.timeout)
		}
		return nil, nil, err
	}
	defer resp.Body.Close()
	data, rerr := io.ReadAll(io.LimitReader(resp.Body, MaxJSONBytes+1))
	if rerr != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, nil, errs.New(errs.Protocol, "the response of remote pipe %s could not be read", c.where())
	}
	if len(data) > MaxJSONBytes {
		return nil, nil, errs.New(errs.Protocol, "remote pipe %s sent a JSON response larger than %d bytes", c.where(), MaxJSONBytes)
	}
	return resp, data, nil
}

// refused turns an error response into a node error.
func (c *call) refused(what string, resp *http.Response, body []byte) *errs.Error {
	re := remoteError(resp, body)
	switch resp.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		e := errs.New(errs.Permission, "remote pipe %s rejected the credentials (%s, HTTP %d)", c.where(), what, resp.StatusCode)
		if c.token == "" {
			return e.WithHint("the server requires a bearer token: declare a secret in the http pipe's `permissions.secrets` and bind it with `secrets: {NAME: {$secret: REF}}`, or pass `--credential %s=<SECRET_REF>`", c.p.hostport)
		}
		return e.WithHint("check the secret bound to this node; its value is never shown")
	case http.StatusNotFound:
		if re != nil {
			return errs.New(errs.Ref, "remote pipe %s: %s (%s, HTTP 404)", c.where(), re.Message, what).WithHint("%s", re.Hint)
		}
		return errs.New(errs.Ref, "%s has no pipe %q (%s, HTTP 404)", c.p.base, c.p.pipe, what).
			WithHint("check the server URL and pipe id; `GET %s/pipes` lists what the server offers", c.p.base)
	}
	if re != nil {
		out := errs.New(re.Code, "remote pipe %s: %s (%s, HTTP %d)", c.where(), re.Message, what, resp.StatusCode)
		out.Port, out.Hint = re.Port, re.Hint
		return out
	}
	code := errs.Protocol
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
		code = errs.Resource
	}
	return errs.New(code, "remote pipe %s answered HTTP %d (%s)", c.where(), resp.StatusCode, what)
}

type sessionInfo struct {
	SessionID    string `json:"sessionId"`
	SessionToken string `json:"sessionToken"`
	Formats      struct {
		Inputs  map[string]string `json:"inputs"`
		Outputs map[string]string `json:"outputs"`
	} `json:"formats"`
}

type sessionStatus struct {
	SessionID string `json:"sessionId"`
	State     string `json:"state"`
	Error     *struct {
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Port    string         `json:"port"`
		Hint    string         `json:"hint"`
		Details map[string]any `json:"details"`
	} `json:"error"`
	PartialOutput bool `json:"partialOutput"`
	Ports         any  `json:"ports"`
}

var sessionIDRe = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,128}$`)

// satisfies verifies that the remote definition fulfils the local contract
// (pipe/v0.1 §8.5): every local port exists remotely with the same kind, and
// the remote requires nothing the local contract does not have.
func satisfies(local, remote *manifest.Manifest) error {
	var problems []string
	check := func(dir string, lp, rp map[string]*manifest.Port) {
		for name, l := range lp {
			r := rp[name]
			switch {
			case r == nil:
				problems = append(problems, fmt.Sprintf("the remote pipe has no %s %q", dir, name))
			case r.Kind != l.Kind:
				problems = append(problems, fmt.Sprintf("%s %q is %s remotely but %s in the local contract", dir, name, r.Kind, l.Kind))
			}
		}
		for name, r := range rp {
			if lp[name] == nil && r.Required {
				problems = append(problems, fmt.Sprintf("the remote pipe requires %s %q, which the local contract does not have", dir, name))
			}
		}
	}
	check("input", local.Inputs, remote.Inputs)
	check("output", local.Outputs, remote.Outputs)
	if len(problems) == 0 {
		return nil
	}
	sort.Strings(problems)
	return errs.New(errs.Protocol, "the definition served for %s %s does not satisfy the local contract %s %s: %s",
		remote.ID, remote.Version, local.ID, local.Version, strings.Join(problems, "; ")).
		WithHint("update the local manifest to match the remote definition, or point it at a server that serves the expected contract")
}

// Run implements adapter.Adapter.
func (a *Adapter) Run(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	p, ok := n.Prepared.(*prepared)
	if !ok {
		if err := a.Check(ctx, n); err != nil {
			return err
		}
		p = n.Prepared.(*prepared)
	}
	c := &call{a: a, n: n, io: nio, p: p, timeout: a.RequestTimeout}
	if c.timeout <= 0 {
		c.timeout = DefaultRequestTimeout
	}
	allow := func(hp string) bool { return hp == p.hostport && manifest.HostAllowed(n.Grants.Network, hp) }
	c.short = safehttp.New(safehttp.Options{Timeout: c.timeout, MaxBytes: MaxJSONBytes, AllowHost: allow, NoRedirects: true})
	c.streams = safehttp.New(safehttp.Options{Timeout: -1, HeaderTimeout: -1, AllowHost: allow, NoRedirects: true})
	defer c.short.CloseIdleConnections()
	defer c.streams.CloseIdleConnections()
	if p.secret != "" {
		c.token = n.Secrets[p.secret]
		if c.token == "" {
			return errs.New(errs.Param, "secret %q of pipe %q has no value", p.secret, n.Manifest.ID).
				WithHint("bind it on the node with `secrets: {%s: {$secret: REF}}` and grant `secrets: [%s]`", p.secret, p.secret)
		}
	} else if a.Credentials != nil {
		c.token, _ = a.Credentials(p.hostport)
	}
	// defence in depth: target() already refused http:// to non-loopback hosts
	if c.token != "" && !p.loopback && !strings.HasPrefix(p.base, "https://") {
		return errs.New(errs.Permission, "refusing to send a credential to %s without TLS", p.hostport)
	}
	return c.run(ctx)
}

func (c *call) run(ctx context.Context) error {
	n, m := c.n, c.n.Manifest
	// 1. discovery
	resp, body, err := c.json(ctx, http.MethodGet, c.p.base+"/pipes/"+url.PathEscape(c.p.pipe), c.token, nil)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return c.refused("definition", resp, body)
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var def map[string]any
	if err := dec.Decode(&def); err != nil {
		return errs.New(errs.Protocol, "remote pipe %s did not serve a JSON definition", c.where())
	}
	remote, err := manifest.FromDefinition(def, c.p.base+"/pipes/"+c.p.pipe)
	if err != nil {
		return errs.New(errs.Protocol, "remote pipe %s serves an invalid definition: %s", c.where(), clip(errs.As(err, errs.Manifest).Message, 300))
	}
	if remote.ID != c.p.pipe {
		return errs.New(errs.Protocol, "remote pipe %s serves a definition with id %q", c.where(), remote.ID)
	}
	if err := satisfies(m, remote); err != nil {
		return err
	}
	revision, _ := def["revision"].(string)

	// 2. session: the enabled ports, plus whatever the remote requires
	type attach struct {
		name    string
		media   string
		enabled bool // connected locally; otherwise an empty input / a drained output
	}
	var ins, outs []attach
	for _, name := range remote.InputOrder {
		if info := n.Inputs[name]; info.Enabled {
			ins = append(ins, attach{name, orDefault(info.MediaType, m.Inputs[name].Media()[0]), true})
		} else if remote.Inputs[name].Required {
			ins = append(ins, attach{name, remote.Inputs[name].Media()[0], false})
		}
	}
	for _, name := range remote.OutputOrder {
		if info := n.Outputs[name]; info.Enabled {
			outs = append(outs, attach{name, orDefault(info.MediaType, m.Outputs[name].Media()[0]), true})
		} else if remote.Outputs[name].Required {
			outs = append(outs, attach{name, remote.Outputs[name].Media()[0], false})
		}
	}
	reqDoc := map[string]any{"version": remote.Version, "inputs": []string{}, "outputs": []string{}, "parameters": map[string]any(n.Params)}
	if n.Params == nil {
		reqDoc["parameters"] = map[string]any{}
	}
	fin, fout := map[string][]string{}, map[string][]string{}
	for _, at := range ins {
		reqDoc["inputs"] = append(reqDoc["inputs"].([]string), at.name)
		fin[at.name] = []string{at.media}
	}
	for _, at := range outs {
		reqDoc["outputs"] = append(reqDoc["outputs"].([]string), at.name)
		fout[at.name] = []string{at.media}
	}
	reqDoc["formats"] = map[string]any{"inputs": fin, "outputs": fout}
	reqBody, err := json.Marshal(reqDoc)
	if err != nil {
		return errs.New(errs.Param, "the parameters of node %q cannot be encoded as JSON", n.ID)
	}
	resp, body, err = c.json(ctx, http.MethodPost, c.p.base+"/pipes/"+url.PathEscape(c.p.pipe)+"/sessions", c.token, reqBody)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusCreated {
		return c.refused("session creation", resp, body)
	}
	var sess sessionInfo
	if err := json.Unmarshal(body, &sess); err != nil || !sessionIDRe.MatchString(sess.SessionID) {
		return errs.New(errs.Protocol, "remote pipe %s answered session creation without a valid sessionId", c.where())
	}
	c.auth = c.token // inherited authentication unless a session token was issued
	if sess.SessionToken != "" {
		c.auth = sess.SessionToken
	}
	sessURL := c.p.base + "/sessions/" + sess.SessionID
	for _, group := range []struct {
		l   []attach
		got map[string]string
	}{{ins, sess.Formats.Inputs}, {outs, sess.Formats.Outputs}} {
		for i, at := range group.l {
			if got, ok := group.got[at.name]; ok {
				if stream.CanonicalMediaType(got) != stream.CanonicalMediaType(at.media) {
					c.delete(sessURL)
					return errs.New(errs.Protocol, "remote pipe %s negotiated %s for port %q, which was not offered (%s)", c.where(), clip(got, 80), at.name, at.media).WithPort(at.name)
				}
				group.l[i].media = got
			}
		}
	}

	// 3. every enabled output and input, concurrently and independently
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		localErr  error // a local producer or consumer failed: the node's own error
		streamErr error // a stream broke or was refused: the status says why
		open      int   // outputs delivered to local consumers
		closed    int   // of those, the ones whose consumers are all gone
		progress  = make(chan struct{}, 1)
	)
	tick := func() {
		select {
		case progress <- struct{}{}:
		default:
		}
	}
	note := func(local bool, err error) {
		mu.Lock()
		if local && localErr == nil {
			localErr = err
		} else if !local && streamErr == nil {
			streamErr = err
		}
		mu.Unlock()
		if local {
			cancel()
		}
	}
	for _, at := range outs {
		if at.enabled {
			open++
		}
	}
	for _, at := range outs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local, err := c.output(sctx, sessURL, at.name, at.media, at.enabled, tick, func() {
				mu.Lock()
				closed++
				all := closed == open
				mu.Unlock()
				if all {
					cancel() // nobody wants any output any more
				}
			})
			if err != nil {
				note(local, err)
			}
		}()
	}
	for _, at := range ins {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if local, err := c.input(sctx, sessURL, at.name, at.media, at.enabled, tick); err != nil {
				note(local, err)
			}
		}()
	}
	idle := false
	if d := c.a.IdleTimeout; d > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTimer(d)
			defer t.Stop()
			for {
				select {
				case <-sctx.Done():
					return
				case <-progress:
					if !t.Stop() {
						select {
						case <-t.C:
						default:
						}
					}
					t.Reset(d)
				case <-t.C:
					mu.Lock()
					idle = true
					mu.Unlock()
					cancel()
					return
				}
			}
		}()
	}
	streamsDone := make(chan struct{})
	go func() { wg.Wait(); close(streamsDone) }()
	<-streamsDone
	cancel()

	// 4. outcome
	mu.Lock()
	lerr, serr, allClosed, timedOut := localErr, streamErr, open > 0 && closed == open, idle
	mu.Unlock()
	usage := map[string]any{"server": c.p.hostport, "pipe": remote.ID, "version": remote.Version}
	if revision != "" {
		usage["revision"] = revision
	}
	report := func(st *sessionStatus) {
		if st != nil {
			usage["state"] = st.State
			if st.Ports != nil {
				usage["ports"] = st.Ports
			}
		}
		c.io.ReportUsage(map[string]any{"http": usage})
	}
	switch {
	case ctx.Err() != nil:
		c.delete(sessURL)
		report(nil)
		return ctx.Err()
	case timedOut:
		c.delete(sessURL)
		report(nil)
		return errs.New(errs.Timeout, "remote pipe %s made no progress on any stream for %s", c.where(), c.a.IdleTimeout)
	case lerr != nil:
		c.delete(sessURL)
		report(nil)
		return lerr
	case allClosed:
		c.delete(sessURL)
		report(nil)
		return stream.ErrClosed
	}
	st, err := c.settle(ctx, sessURL, serr != nil)
	if err != nil {
		c.delete(sessURL)
		report(nil)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	report(st)
	switch st.State {
	case "completed":
		if serr != nil { // the server says completed, but a stream did not end properly here
			c.delete(sessURL)
			se := errs.As(serr, errs.Protocol)
			code := errs.Protocol
			if se.Code == errs.Format {
				code = errs.Format // the bytes arrived, but they are not the negotiated format
			}
			out := errs.New(code, "remote pipe %s reports the session as completed, but %s", c.where(), se.Message)
			out.Port = se.Port
			return out
		}
		return nil
	case "failed", "cancelled":
		code, msg, port, hint := errs.Runtime, "the session "+st.State, "", ""
		if st.State == "cancelled" {
			code = errs.Cancelled
		}
		if e := st.Error; e != nil {
			if validCode(e.Code) {
				code = errs.Code(e.Code)
			}
			if e.Message != "" {
				msg = clip(e.Message, 500)
			}
			port, hint = e.Port, clip(e.Hint, 300)
		}
		out := errs.New(code, "remote pipe %s %s: %s", c.where(), st.State, msg).WithDetail("remote", c.p.hostport).WithDetail("sessionState", st.State)
		if st.PartialOutput {
			out = out.WithDetail("partialOutput", true)
		}
		if _, declared := m.Inputs[port]; declared || m.Outputs[port] != nil {
			out.Port = port
		}
		out.Hint = hint
		return out
	}
	c.delete(sessURL)
	if serr != nil {
		return serr
	}
	return errs.New(errs.Protocol, "remote pipe %s still reports the session as %q although every stream has ended", c.where(), clip(st.State, 20))
}

// settle reads the authoritative outcome. A server finalises a session
// shortly after its last stream ends, so a non-terminal state is polled for
// a bounded time.
func (c *call) settle(ctx context.Context, sessURL string, broken bool) (*sessionStatus, error) {
	deadline := time.Now().Add(settleTimeout)
	wait := 10 * time.Millisecond
	for {
		resp, body, err := c.json(ctx, http.MethodGet, sessURL, c.auth, nil)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			return nil, c.refused("session status", resp, body)
		}
		var st sessionStatus
		if err := json.Unmarshal(body, &st); err != nil {
			return nil, errs.New(errs.Protocol, "remote pipe %s served a malformed session status", c.where())
		}
		switch st.State {
		case "completed", "failed", "cancelled":
			return &st, nil
		case "pending", "running":
		default:
			return nil, errs.New(errs.Protocol, "remote pipe %s reports the impossible session state %q", c.where(), clip(st.State, 20))
		}
		if time.Now().After(deadline) {
			return &st, nil
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if wait < 500*time.Millisecond {
			wait *= 2
		}
	}
}

// delete cancels the remote session. It runs on its own short deadline
// because the node's context is usually already cancelled.
func (c *call) delete(sessURL string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, sessURL, nil)
	if err != nil {
		return
	}
	if c.auth != "" {
		req.Header.Set("Authorization", "Bearer "+c.auth)
	}
	resp, err := c.short.Do(req)
	if err != nil {
		c.io.Logf("warn", "could not cancel the session of remote pipe %s", c.where())
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, MaxJSONBytes))
	resp.Body.Close()
}

type trackedBody struct {
	r    io.Reader
	err  error
	tick func()
}

func (t *trackedBody) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if n > 0 {
		t.tick()
	}
	if err != nil && err != io.EOF {
		t.err = err
	}
	return n, err
}

// output reads one output stream into the node's output. onGone is called
// once if the local consumers of the output have all closed; the stream is
// then drained so that the other outputs can finish. local reports that the
// error is the node's own rather than the stream's.
func (c *call) output(ctx context.Context, sessURL, name, media string, enabled bool, tick, onGone func()) (local bool, err error) {
	req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, sessURL+"/outputs/"+url.PathEscape(name), nil)
	if rerr != nil {
		return false, errs.New(errs.Protocol, "cannot build the request for output %q", name)
	}
	req.Header.Set("Accept", media)
	if c.auth != "" {
		req.Header.Set("Authorization", "Bearer "+c.auth)
	}
	resp, derr := c.streams.Do(req)
	if derr != nil {
		if ctx.Err() != nil {
			return false, nil
		}
		return false, errs.New(errs.Protocol, "output %q of remote pipe %s could not be attached: %s", name, c.where(), errs.As(derr, errs.Runtime).Message).WithPort(name)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, MaxJSONBytes))
		return false, c.refused("output "+name, resp, body).WithPort(name)
	}
	if ct := resp.Header.Get("Content-Type"); stream.CanonicalMediaType(ct) != stream.CanonicalMediaType(media) {
		return false, errs.New(errs.Protocol, "output %q of remote pipe %s arrived as %q instead of the negotiated %s", name, c.where(), clip(ct, 80), media).WithPort(name)
	}
	body := &trackedBody{r: resp.Body, tick: tick}
	dec := stream.NewDecoder(media, body)
	out := c.io.Out(name)
	if !enabled {
		out = stream.Discard // required remotely, unused locally: read to the end and drop
	}
	gone := false
	for {
		b, rerr := dec.Read(ctx)
		if rerr == io.EOF {
			return false, nil
		}
		if rerr != nil {
			switch {
			case ctx.Err() != nil:
				return false, nil
			case body.err == nil && errs.CodeOf(rerr) == errs.Format:
				return false, errs.New(errs.Format, "output %q of remote pipe %s: %s", name, c.where(), errs.As(rerr, errs.Format).Message).WithPort(name)
			}
			return false, errs.New(errs.Protocol, "output %q of remote pipe %s was cut off before its end", name, c.where()).WithPort(name)
		}
		if gone {
			continue
		}
		if werr := out.Write(ctx, b); werr != nil {
			switch {
			case errors.Is(werr, stream.ErrClosed):
				gone = true
				onGone()
			case ctx.Err() != nil:
				return false, nil
			default:
				return true, werr
			}
		}
	}
}

// input sends one input stream as a chunked request body and waits for the
// 204 that follows its end.
func (c *call) input(ctx context.Context, sessURL, name, media string, enabled bool, tick func()) (local bool, err error) {
	pr, pw := io.Pipe()
	var upstream error
	pumped := make(chan struct{})
	go func() {
		defer close(pumped)
		if !enabled {
			pw.Close() // required remotely, not connected locally: an empty stream
			return
		}
		enc := stream.NewEncoder(media, pw)
		in := c.io.In(name)
		for {
			b, rerr := in.Read(ctx)
			if rerr == io.EOF {
				pw.Close()
				return
			}
			if rerr != nil {
				if ctx.Err() == nil {
					upstream = rerr
				}
				pw.CloseWithError(errors.New("input stream aborted")) // the request body ends abnormally
				return
			}
			if werr := enc.Write(ctx, b); werr != nil {
				pw.CloseWithError(werr)
				return
			}
			tick()
		}
	}()
	req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, sessURL+"/inputs/"+url.PathEscape(name), pr)
	if rerr != nil {
		pr.Close()
		<-pumped
		return false, errs.New(errs.Protocol, "cannot build the request for input %q", name)
	}
	req.Header.Set("Content-Type", media)
	if c.auth != "" {
		req.Header.Set("Authorization", "Bearer "+c.auth)
	}
	resp, derr := c.streams.Do(req)
	pr.CloseWithError(io.ErrClosedPipe) // whatever happened, nobody reads the pipe any more
	<-pumped
	if upstream != nil {
		if resp != nil {
			resp.Body.Close()
		}
		return true, upstream
	}
	if derr != nil {
		if ctx.Err() != nil {
			return false, nil
		}
		return false, errs.New(errs.Protocol, "input %q of remote pipe %s could not be delivered: %s", name, c.where(), errs.As(derr, errs.Runtime).Message).WithPort(name)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, MaxJSONBytes))
		return false, c.refused("input "+name, resp, body).WithPort(name)
	}
	return false, nil
}

func orDefault(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
