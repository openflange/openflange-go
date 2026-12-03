package httpserver

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

// Session states (pipeline/v0.1 §8.6).
const (
	statePending   = "pending"
	stateRunning   = "running"
	stateCompleted = "completed"
	stateFailed    = "failed"
	stateCancelled = "cancelled"
)

// port is one enabled port of a session: a bounded pipe between the HTTP
// attachment and the running pipe.
type port struct {
	name     string
	input    bool
	media    string // negotiated media type, as the client spelled it
	pipe     *stream.Pipe
	attached bool
	ended    bool // the stream reached its end normally
	count    stream.Counter
}

type session struct {
	srv   *Server
	id    string
	token string
	pipe  *servedPipe
	plan  *pipeline.Plan

	// ctx ends when the session is cancelled, fails, or is cleaned up; it is
	// the context of the run and of every attachment.
	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.Mutex
	state      string
	err        *errs.Error
	inputs     map[string]*port
	outputs    map[string]*port
	started    bool
	runOK      bool          // the pipe finished successfully; outputs may still be draining
	runDone    chan struct{} // closed when the run goroutine has returned (or was never started)
	expires    time.Time
	timer      *time.Timer // idle expiry, then attach deadline, then retention
	maxTimer   *time.Timer
	terminalAt time.Time
	released   bool

	open bool // counted against MaxSessions; guarded by srv.mu
}

func (se *session) terminal() bool {
	return se.state == stateCompleted || se.state == stateFailed || se.state == stateCancelled
}

// setTimer replaces the session's lifecycle timer. Caller holds se.mu.
func (se *session) setTimer(d time.Duration, f func()) {
	if se.timer != nil {
		se.timer.Stop()
	}
	se.expires = time.Now().Add(d)
	se.timer = time.AfterFunc(d, f)
}

// expire removes a session that was never attached: nothing ran.
func (se *session) expire() {
	se.mu.Lock()
	if se.started || se.terminal() {
		se.mu.Unlock()
		return
	}
	se.state = stateCancelled
	se.err = errs.New(errs.Timeout, "the session expired before any port was attached")
	se.started = true // nothing will ever run
	close(se.runDone)
	se.mu.Unlock()
	se.cancel()
	se.srv.closeSession(se)
	se.release()
}

// attach binds one request to a port. It starts the pipe on the first
// attachment.
func (se *session) attach(name string, input bool) (*port, *errs.Error, int) {
	se.mu.Lock()
	defer se.mu.Unlock()
	ports := se.outputs
	if input {
		ports = se.inputs
	}
	p := ports[name]
	if p == nil {
		dir := "output"
		if input {
			dir = "input"
		}
		return nil, errs.New(errs.Ref, "%s %q is not a port of this session", dir, name).WithPort(name).
			WithHint("only the ports listed when the session was opened can be attached"), 404
	}
	if se.terminal() {
		e := errs.New(errs.Protocol, "the session is %s; ports can no longer be attached", se.state).WithPort(name)
		if se.err != nil && se.state != stateCompleted {
			e = e.WithDetail("sessionError", se.err)
		}
		return nil, e, 409
	}
	if p.attached {
		return nil, errs.New(errs.Protocol, "port %q already has an attachment; there is no reconnect in v0.1", name).WithPort(name), 409
	}
	p.attached = true
	if !se.started {
		se.started = true
		se.state = stateRunning
		se.setTimer(se.srv.cfg.IdleTTL, se.attachDeadline)
		if d := se.srv.cfg.MaxDuration; d > 0 {
			se.maxTimer = time.AfterFunc(d, func() {
				se.finish(stateFailed, errs.New(errs.Timeout, "the session exceeded the server's maximum duration of %s", d))
			})
		}
		se.srv.runs.Add(1)
		go se.run()
	}
	return p, nil, 0
}

// attachDeadline fails a started session whose enabled ports were not all
// attached in time: no progress is possible on a stream nobody carries.
func (se *session) attachDeadline() {
	se.mu.Lock()
	if se.terminal() {
		se.mu.Unlock()
		return
	}
	missing := ""
	for _, group := range []map[string]*port{se.outputs, se.inputs} {
		for name, p := range group {
			if !p.attached && (missing == "" || name < missing) {
				// an input the finished pipe never needed is not missed
				if p.input && se.runOK {
					continue
				}
				missing = name
			}
		}
	}
	se.mu.Unlock()
	if missing != "" {
		se.finish(stateFailed, errs.New(errs.Timeout, "port %q was not attached within %s of the session starting", missing, se.srv.cfg.IdleTTL).WithPort(missing).
			WithHint("attach every enabled input and output concurrently; do not wait for one request before starting another"))
	}
}

type portReader struct{ p *port }

func (r portReader) Read(ctx context.Context) (stream.Batch, error) { return r.p.pipe.Read(ctx) }
func (r portReader) CloseRead()                                     { r.p.pipe.CloseRead() }

func (se *session) run() {
	defer se.srv.runs.Done()
	defer close(se.runDone)
	ins := map[string]stream.Reader{}
	for name, p := range se.inputs {
		ins[name] = portReader{p}
	}
	outs := map[string]stream.Writer{}
	for name, p := range se.outputs {
		outs[name] = p.pipe
	}
	_, err := runner.Run(se.ctx, se.plan, runner.Options{Inputs: ins, Outputs: outs})
	for _, p := range se.inputs {
		p.pipe.CloseRead() // whatever is still being POSTed is no longer needed
	}
	if err != nil {
		e := errs.As(err, errs.Runtime)
		if se.ctx.Err() != nil && (e.Code == errs.Cancelled || errors.Is(err, context.Canceled)) {
			se.finish(stateCancelled, errs.New(errs.Cancelled, "the session was cancelled"))
		} else {
			se.finish(stateFailed, e)
		}
		return
	}
	se.mu.Lock()
	se.runOK = true
	se.mu.Unlock()
	for _, p := range se.outputs {
		p.pipe.Close() // end of stream once the buffered tail has been delivered
	}
	se.maybeComplete()
}

// maybeComplete completes the session when the pipe finished successfully
// and every enabled output was delivered to its end.
func (se *session) maybeComplete() {
	se.mu.Lock()
	if !se.runOK || se.terminal() {
		se.mu.Unlock()
		return
	}
	for _, p := range se.outputs {
		if !p.ended {
			se.mu.Unlock()
			return
		}
	}
	se.mu.Unlock()
	se.finish(stateCompleted, nil)
}

// finish moves the session to a terminal state (the first call wins), stops
// the pipe and aborts open attachments unless the session completed, and
// starts the retention period.
func (se *session) finish(state string, e *errs.Error) {
	se.mu.Lock()
	if se.terminal() {
		se.mu.Unlock()
		return
	}
	never := !se.started
	se.state, se.err, se.terminalAt = state, e, time.Now()
	if se.maxTimer != nil {
		se.maxTimer.Stop()
	}
	se.setTimer(se.srv.cfg.Retention, se.release)
	if never {
		se.started = true // nothing will ever run
		close(se.runDone)
	}
	se.mu.Unlock()
	if state != stateCompleted {
		se.cancel()
		var cause error = e
		if cause == nil {
			cause = errs.New(errs.Cancelled, "the session was cancelled")
		}
		for _, p := range se.outputs {
			p.pipe.CloseWithError(cause)
		}
	}
	se.srv.closeSession(se)
}

// release forgets the session: afterwards its URLs answer 410.
func (se *session) release() {
	se.mu.Lock()
	if se.released {
		se.mu.Unlock()
		return
	}
	se.released = true
	if se.timer != nil {
		se.timer.Stop()
	}
	if se.maxTimer != nil {
		se.maxTimer.Stop()
	}
	se.mu.Unlock()
	se.cancel()
	se.srv.forget(se)
}

// closeSession stops counting the session against MaxSessions.
func (s *Server) closeSession(se *session) {
	s.mu.Lock()
	if se.open {
		se.open = false
		s.open--
	}
	s.mu.Unlock()
}

func (s *Server) forget(se *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[se.id]; !ok {
		return
	}
	delete(s.sessions, se.id)
	now := time.Now()
	if len(s.gone) >= 4096 {
		for id, at := range s.gone {
			if now.Sub(at) > 10*time.Minute || len(s.gone) >= 8192 {
				delete(s.gone, id)
			}
		}
	}
	s.gone[se.id] = now
}

// status is the session status document (http-session-status-v0.1).
type status struct {
	SessionID     string      `json:"sessionId"`
	State         string      `json:"state"`
	Error         *errs.Error `json:"error,omitempty"`
	ExpiresAt     string      `json:"expiresAt"`
	PartialOutput bool        `json:"partialOutput"`
	Ports         statusPorts `json:"ports"`
}

type statusPorts struct {
	Inputs  map[string]portStatus `json:"inputs"`
	Outputs map[string]portStatus `json:"outputs"`
}

type portStatus struct {
	State   string `json:"state"`
	Records int64  `json:"records"`
	Bytes   int64  `json:"bytes"`
}

func (se *session) status() status {
	se.mu.Lock()
	defer se.mu.Unlock()
	st := status{SessionID: se.id, State: se.state, Ports: statusPorts{Inputs: map[string]portStatus{}, Outputs: map[string]portStatus{}}}
	if se.state == stateFailed || se.state == stateCancelled {
		st.Error = se.err
	}
	exp := se.expires
	if se.state == stateRunning {
		exp = time.Now().Add(se.srv.cfg.IdleTTL) // advisory while streams are attached
	}
	st.ExpiresAt = exp.UTC().Format(time.RFC3339)
	m := se.pipe.manifest
	one := func(p *port, enabled bool) portStatus {
		if !enabled {
			return portStatus{State: string(runner.PortDisconnected)}
		}
		ps := portStatus{Records: p.count.Records(), Bytes: p.count.Bytes()}
		switch {
		case p.ended:
			ps.State = string(runner.PortCompleted)
		case se.state == stateFailed || se.state == stateCancelled:
			ps.State = string(runner.PortFailed)
		case se.state == stateCompleted:
			ps.State = string(runner.PortCompleted)
		case ps.Records > 0 || ps.Bytes > 0:
			ps.State = string(runner.PortActive)
		default:
			ps.State = string(runner.PortConnected)
		}
		return ps
	}
	for _, name := range m.InputOrder {
		st.Ports.Inputs[name] = one(se.inputs[name], se.inputs[name] != nil)
	}
	for _, name := range m.OutputOrder {
		p := se.outputs[name]
		ps := one(p, p != nil)
		st.Ports.Outputs[name] = ps
		if se.state != stateCompleted && ps.Records+ps.Bytes > 0 {
			st.PartialOutput = true
		}
	}
	return st
}
