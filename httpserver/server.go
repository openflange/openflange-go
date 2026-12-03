// Package httpserver serves OpenFlange pipes with the HTTP Pipe Protocol
// (openflange.org/http/v0.1): versioned discovery, execution sessions, one
// independent streaming request per port, an authoritative session status,
// expiry and cancellation.
//
//	srv := httpserver.New(httpserver.Config{Registry: eng.Registry, Resolver: eng.Resolver, EvalExpr: openflange.EvalExpr})
//	if _, err := srv.Add(ctx, "./examples/email/normalize-and-mask-email"); err != nil { ... }
//	err := srv.Serve(ctx, listener) // until ctx is done; sessions are cancelled on shutdown
//
// A Server is an http.Handler, so it can also be mounted in an existing
// HTTP server; call Close when done.
//
// Security model. Served pipes run with exactly the grants in Config
// (Grants / Trusted): a client can choose parameters and ports, never
// permissions, and never uploads code. Config.Token, when set, is required
// as a bearer token for discovery and session creation; every session gets
// its own random, short-lived bearer token that is valid for that session
// only. Credentials are accepted in the Authorization header only: a request
// with a query string is rejected. The server speaks plain HTTP; TLS
// termination is the operator's job, and intermediaries must not buffer
// requests or responses.
package httpserver

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/resolve"
)

// Spec is the protocol identifier carried in the pipe list.
const Spec = "openflange.org/http/v0.1"

// StatusTrailer is the advisory trailer of output responses.
const StatusTrailer = "OpenFlange-Status"

// Defaults of Config.
const (
	DefaultIdleTTL         = 60 * time.Second
	DefaultRetention       = 60 * time.Second
	DefaultMaxSessions     = 64
	DefaultMaxRequestBytes = 1 << 20
	DefaultPortBuffer      = 16
)

// Config configures a Server. The zero value of every optional field selects
// the documented default.
type Config struct {
	// Registry provides adapters and builtin pipes. Required.
	Registry *adapter.Registry
	// Resolver resolves the references of served pipelines (default: local
	// paths, std: and builtin:).
	Resolver pipeline.Resolver
	// EvalExpr evaluates `$expr` parameter bindings of served pipelines.
	EvalExpr func(ctx context.Context, expr string, params map[string]any) (any, error)
	// Grants are the permissions every served pipe runs with; Trusted grants
	// everything the pipes declare (not sandbox-enforced). Clients cannot
	// widen them.
	Grants  manifest.Permissions
	Trusted bool
	// Env and Secrets are the providers for `$env` and `$secret` bindings of
	// served pipelines (default: the process environment).
	Env     func(string) (string, bool)
	Secrets func(string) (string, bool)

	// Token, when non-empty, must be presented as `Authorization: Bearer` for
	// discovery and session creation.
	Token string
	// BasePath is the URL prefix of the protocol ("{base}" without scheme and
	// host), e.g. "/v1". Default: "".
	BasePath string
	// PublicURL is the externally visible base URL (scheme, host and base
	// path), used for the informative `url`/`urls` members when the server
	// is behind a proxy. Default: derived from each request.
	PublicURL string
	// Revision identifies the deployed implementation in definitions.
	// Default: a hash of the served pipe's package contents.
	Revision string

	// IdleTTL is how long a session may stay without any attachment before
	// it expires, and how long an enabled port may stay unattached once the
	// session has started (default 60 s).
	IdleTTL time.Duration
	// Retention is how long a terminal session stays retrievable (default
	// 60 s); afterwards its URLs answer 410.
	Retention time.Duration
	// MaxDuration bounds the total running time of a session (0 = no limit);
	// exceeding it fails the session with E_TIMEOUT.
	MaxDuration time.Duration
	// MaxSessions bounds concurrently open (non-terminal) sessions (default
	// 64); beyond it session creation answers 429.
	MaxSessions int
	// MaxRequestBytes bounds JSON request bodies (default 1 MiB).
	MaxRequestBytes int64
	// MaxInputBytes bounds each input stream (0 = no limit); exceeding it
	// fails the session with E_RESOURCE.
	MaxInputBytes int64
	// PortBuffer is the number of batches buffered between an HTTP stream
	// and the pipe, per port (default 16). Buffers are bounded: a slow
	// reader blocks the pipe, a slow pipe stops the server reading inputs.
	PortBuffer int

	// Log, when set, receives one entry per finished request. Session ids
	// are abbreviated and credentials never appear.
	Log func(Access)
}

// Access is one access-log entry.
type Access struct {
	Time     time.Time     `json:"time"`
	Method   string        `json:"method"`
	Path     string        `json:"path"`
	Status   int           `json:"status"`
	Bytes    int64         `json:"bytes"`
	Duration time.Duration `json:"-"`
	Millis   int64         `json:"durationMs"`
	Remote   string        `json:"remote"`
	// Aborted is set when a streaming response was cut off (failed or
	// cancelled session, or the client went away).
	Aborted bool `json:"aborted,omitempty"`
}

// PipeInfo describes one served pipe.
type PipeInfo struct {
	ID       string `json:"id"`
	Version  string `json:"version"`
	Title    string `json:"title,omitempty"`
	Revision string `json:"revision,omitempty"`
	// Target is what is executed (a path or reference).
	Target  string   `json:"target"`
	Inputs  []string `json:"inputs"`
	Outputs []string `json:"outputs"`
}

type servedPipe struct {
	info     PipeInfo
	manifest *manifest.Manifest // the contract: ports and parameters
	compile  func(ctx context.Context, o pipeline.Options) (*pipeline.Plan, error)
	body     []byte // served definition, byte-stable
}

// Server is an HTTP Pipe Protocol server. Create it with New.
type Server struct {
	cfg  Config
	base string

	baseCtx context.Context
	stop    context.CancelFunc

	mu       sync.Mutex
	pipes    map[string]*servedPipe
	order    []string
	sessions map[string]*session
	gone     map[string]time.Time // ids of expired / cleaned-up sessions
	open     int                  // non-terminal sessions
	closed   bool
	runs     sync.WaitGroup
}

// New creates a Server. Add pipes before serving.
func New(cfg Config) *Server {
	if cfg.IdleTTL <= 0 {
		cfg.IdleTTL = DefaultIdleTTL
	}
	if cfg.Retention <= 0 {
		cfg.Retention = DefaultRetention
	}
	if cfg.MaxSessions <= 0 {
		cfg.MaxSessions = DefaultMaxSessions
	}
	if cfg.MaxRequestBytes <= 0 {
		cfg.MaxRequestBytes = DefaultMaxRequestBytes
	}
	if cfg.PortBuffer <= 0 {
		cfg.PortBuffer = DefaultPortBuffer
	}
	if cfg.Resolver == nil && cfg.Registry != nil {
		cfg.Resolver = &pipeline.BasicResolver{Registry: cfg.Registry}
	}
	base := strings.TrimRight(cfg.BasePath, "/")
	if base != "" && !strings.HasPrefix(base, "/") {
		base = "/" + base
	}
	s := &Server{cfg: cfg, base: base, pipes: map[string]*servedPipe{}, sessions: map[string]*session{}, gone: map[string]time.Time{}}
	s.baseCtx, s.stop = context.WithCancel(context.Background())
	return s
}

func (s *Server) options() pipeline.Options {
	return pipeline.Options{Registry: s.cfg.Registry, Resolver: s.cfg.Resolver, EvalExpr: s.cfg.EvalExpr,
		Grants: s.cfg.Grants, Trusted: s.cfg.Trusted, Env: s.cfg.Env, Secrets: s.cfg.Secrets}
}

var idRe = regexp.MustCompile(`[^a-z0-9-]+`)

// pipeID derives a valid pipe id from a file or directory name.
func pipeID(name string) string {
	id := strings.Trim(idRe.ReplaceAllString(strings.ToLower(name), "-"), "-")
	if len(id) > 64 {
		id = strings.Trim(id[:64], "-")
	}
	if id == "" {
		id = "pipeline"
	}
	return id
}

// Add serves one target: a pipe directory, a manifest file, a standalone
// pipeline file, or a reference such as `std:filter`. The target is compiled
// once with the server's grants so that a pipe that cannot run (missing
// grant, missing interpreter, invalid pipeline) is refused now rather than
// in every session.
func (s *Server) Add(ctx context.Context, target string) (*PipeInfo, error) {
	if s.cfg.Registry == nil {
		return nil, errs.New(errs.Unsupported, "httpserver.Config.Registry is required")
	}
	kind, path, derr := pipeline.Detect(target)
	sp := &servedPipe{}
	sp.compile = func(ctx context.Context, o pipeline.Options) (*pipeline.Plan, error) {
		return pipeline.Compile(ctx, target, o)
	}
	plan, err := s.probe(ctx, sp)
	if err != nil {
		return nil, err
	}
	switch {
	case derr == nil && kind == pipeline.TargetPipe:
		m, err := manifest.Load(path, manifest.LoadOptions{})
		if err != nil {
			return nil, err
		}
		sp.manifest = m
	case derr == nil: // a standalone pipeline file has no manifest: derive the contract from its plan
		if plan == nil {
			return nil, errs.New(errs.Param, "pipeline %s cannot be compiled without parameter values, so its contract is unknown", target).
				WithHint("wrap it in a pipe (an OPENFLANGE.md with `implementation: {type: pipeline}`) that declares its parameters")
		}
		name := filepath.Base(filepath.Dir(path))
		if abs, err := filepath.Abs(path); err == nil {
			name = filepath.Base(filepath.Dir(abs))
		}
		def := map[string]any{"spec": manifest.Spec, "id": pipeID(name), "version": "0.0.0",
			"title":          "Pipeline " + name,
			"implementation": map[string]any{"type": "builtin", "name": "builtin:openflange-serve/" + pipeID(name)}}
		ports := func(l []*pipeline.ExternalPort) map[string]any {
			out := map[string]any{}
			for _, p := range l {
				out[p.Name] = map[string]any{"kind": string(p.Kind), "required": p.Required}
			}
			return out
		}
		if len(plan.Inputs) > 0 {
			def["inputs"] = ports(plan.Inputs)
		}
		if len(plan.Outputs) > 0 {
			def["outputs"] = ports(plan.Outputs)
		}
		m, err := manifest.FromDefinition(def, path)
		if err != nil {
			return nil, err
		}
		m.Path = ""
		sp.manifest = m
	default: // a reference
		cwd, _ := os.Getwd()
		res, err := s.cfg.Resolver.Resolve(ctx, target, cwd)
		if err != nil {
			return nil, err
		}
		sp.manifest = res.Manifest
	}
	return s.register(sp, target, plan)
}

// AddManifest serves an in-memory manifest, for example a builtin pipe an
// application registered with adapter.Registry.RegisterBuiltin.
func (s *Server) AddManifest(ctx context.Context, m *manifest.Manifest) (*PipeInfo, error) {
	if s.cfg.Registry == nil {
		return nil, errs.New(errs.Unsupported, "httpserver.Config.Registry is required")
	}
	sp := &servedPipe{manifest: m}
	sp.compile = func(ctx context.Context, o pipeline.Options) (*pipeline.Plan, error) {
		return pipeline.CompileManifest(ctx, m, o)
	}
	plan, err := s.probe(ctx, sp)
	if err != nil {
		return nil, err
	}
	target := m.Path
	if target == "" {
		target = m.Implementation.Name
	}
	if target == "" {
		target = m.ID
	}
	return s.register(sp, target, plan)
}

// probe compiles the pipe once with the server's grants. Parameter errors
// are tolerated: parameters without a default arrive with each session.
func (s *Server) probe(ctx context.Context, sp *servedPipe) (*pipeline.Plan, error) {
	o := s.options()
	o.ValidateOnly = true
	plan, cerr := sp.compile(ctx, o)
	var fatal errs.List
	for _, e := range errs.Flatten(cerr, errs.Manifest) {
		if e.Code != errs.Param {
			fatal = append(fatal, e)
		}
	}
	if len(fatal) > 0 {
		return nil, fatal
	}
	return plan, nil
}

func (s *Server) register(sp *servedPipe, target string, plan *pipeline.Plan) (*PipeInfo, error) {
	m := sp.manifest
	rev := s.cfg.Revision
	if rev == "" {
		rev = revisionOf(m, plan)
	}
	def, err := m.Definition()
	if err != nil {
		return nil, errs.New(errs.Manifest, "cannot encode the definition of %s", m.ID)
	}
	// the implementation is not disclosed: clients need the contract only
	def["implementation"] = map[string]any{"type": "builtin", "name": "builtin:openflange-serve/" + m.ID}
	if rev == "" {
		def["revision"] = nil
	} else {
		def["revision"] = rev
	}
	body, err := json.Marshal(def)
	if err != nil {
		return nil, errs.New(errs.Manifest, "cannot encode the definition of %s", m.ID)
	}
	sp.body = append(body, '\n')
	sp.info = PipeInfo{ID: m.ID, Version: m.Version, Title: m.Title, Revision: rev, Target: target,
		Inputs: append([]string{}, m.InputOrder...), Outputs: append([]string{}, m.OutputOrder...)}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, dup := s.pipes[m.ID]; dup {
		return nil, errs.New(errs.Duplicate, "two served pipes have the id %q: %s and %s", m.ID, old.info.Target, target).
			WithHint("a server exposes one pipe per id; serve them from different base paths or rename one")
	}
	s.pipes[m.ID] = sp
	s.order = append(s.order, m.ID)
	sort.Strings(s.order)
	info := sp.info
	return &info, nil
}

// AddDir serves every pipe discovered in a package directory (see
// manifest.Discover).
func (s *Server) AddDir(ctx context.Context, dir string) ([]*PipeInfo, error) {
	pkg, err := manifest.Discover(dir)
	if err != nil {
		return nil, err
	}
	if len(pkg.Pipes) == 0 {
		return nil, errs.New(errs.Ref, "no pipes found in %s", dir).WithHint("a pipe is a directory containing %s", manifest.FileName)
	}
	var out []*PipeInfo
	var all errs.List
	for _, p := range pkg.Pipes {
		info, err := s.Add(ctx, p)
		if err != nil {
			all = append(all, errs.Flatten(err, errs.Manifest)...)
			continue
		}
		out = append(out, info)
	}
	if len(all) > 0 {
		return out, all
	}
	return out, nil
}

// revisionOf hashes the contents of the served pipe and of every pipe its
// plan uses, so that the revision changes whenever behaviour may have.
func revisionOf(m *manifest.Manifest, plan *pipeline.Plan) string {
	var parts []string
	add := func(mm *manifest.Manifest) {
		if mm == nil {
			return
		}
		if in, err := resolve.Integrity(mm); err == nil {
			parts = append(parts, mm.ID+"@"+mm.Version+" "+in)
		}
	}
	add(m)
	if plan != nil {
		plan.Walk(func(_ string, n *pipeline.Node) { add(n.Manifest) })
	}
	if len(parts) == 0 {
		return ""
	}
	sort.Strings(parts)
	sum := sha256.Sum256([]byte(strings.Join(parts, "\n")))
	return hex.EncodeToString(sum[:])[:12]
}

// Pipes lists the served pipes, sorted by id.
func (s *Server) Pipes() []PipeInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PipeInfo, 0, len(s.order))
	for _, id := range s.order {
		out = append(out, s.pipes[id].info)
	}
	return out
}

// Sessions returns the number of open (non-terminal) sessions.
func (s *Server) Sessions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.open
}

// Close cancels every session, waits for their pipes to stop and releases
// all timers. New sessions are refused with 503 afterwards. Idempotent.
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	all := make([]*session, 0, len(s.sessions))
	for _, se := range s.sessions {
		all = append(all, se)
	}
	s.mu.Unlock()
	for _, se := range all {
		se.finish(stateCancelled, errs.New(errs.Cancelled, "the server is shutting down"))
		se.release()
	}
	s.stop()
	s.runs.Wait()
}

// Serve accepts connections on l until ctx is done, then cancels all
// sessions and shuts the listener down. It returns nil after a clean
// shutdown.
func (s *Server) Serve(ctx context.Context, l net.Listener) error {
	hs := &http.Server{Handler: s, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 64 << 10}
	done := make(chan error, 1)
	go func() { done <- hs.Serve(l) }()
	select {
	case err := <-done:
		s.Close()
		return err
	case <-ctx.Done():
	}
	s.Close() // sessions first: open streams are aborted, pipes stopped
	sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := hs.Shutdown(sctx); err != nil {
		_ = hs.Close()
	}
	if err := <-done; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func randomID(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic("httpserver: no entropy: " + err.Error())
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

func bearer(r *http.Request) (string, bool) {
	h := r.Header.Get("Authorization")
	const p = "Bearer "
	if len(h) <= len(p) || !strings.EqualFold(h[:len(p)], p) {
		return "", false
	}
	return strings.TrimSpace(h[len(p):]), true
}

func sameToken(got, want string) bool {
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

// publicBase returns scheme://host{base} for informative URLs.
func (s *Server) publicBase(r *http.Request) string {
	if s.cfg.PublicURL != "" {
		return strings.TrimRight(s.cfg.PublicURL, "/")
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + r.Host + s.base
}

// IsLoopbackAddr reports whether a listen address ("host:port") binds only
// loopback interfaces.
func IsLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
