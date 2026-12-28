// Licensed under the Apache License, Version 2.0.

package protocol

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http/httptrace"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultConnectTimeout is how long connecting may wait for the server, unless
// configured otherwise (Config.ConnectTimeout).
const DefaultConnectTimeout = 30 * time.Second

// HeldAnswer is the shortest wait for the answer to any connecting request but
// discovery: a server that resumes may hold such an answer for up to 25
// seconds (never discovery's), and a held answer must not be cut short.
// Tests shorten it.
var HeldAnswer = 30 * time.Second

// Failure is a request that got no usable answer, for Config.Explain to put
// into the user's words.
type Failure struct {
	// Err is Go's error, or what is wrong with the answer.
	Err error
	// Server is the base URL the request went to.
	Server *url.URL
	// Answered: this server has answered as a Chargewire server before (or
	// another server of the deployment named it), so the address and the
	// connection's settings are known to be right.
	Answered bool
	// Stage is how far the request got.
	Stage Stage
	// Page is an answer that isn't a Chargewire server's: an error status
	// without a problem document. Err is nil then.
	Page *Problem
	// Refusal is a TLS alert that stands for a refusal of the client's
	// certificate (§4.4). Err is the alert.
	Refusal *Problem
	// RedirectedToTLS: the answer came from an https URL that a plain HTTP
	// server redirected to.
	RedirectedToTLS bool
}

// Stage is how far a request got.
type Stage int

const (
	// StageUnknown: not observed; Err is all there is to go by.
	StageUnknown Stage = iota
	// StageDial: no connection was made.
	StageDial
	// StageTLS: the server accepted the connection; the TLS handshake didn't finish.
	StageTLS
	// StageRequest: the request was (being) sent, and no answer came.
	StageRequest
	// StageAnswer: an answer came, and could not be read.
	StageAnswer
)

// connectTimeoutError ends a connecting request that waited too long.
type connectTimeoutError struct {
	waited time.Duration
	stage  Stage
}

func (e *connectTimeoutError) Error() string   { return "i/o timeout after " + e.waited.String() }
func (e *connectTimeoutError) Timeout() bool   { return true }
func (e *connectTimeoutError) Temporary() bool { return true }

// Is makes the error a deadline, as Go's own dial timeout is, except in the
// TLS handshake, whose timeout in Go is a plain failure to connect. Callers
// see the same status whichever of the two clocks ran out first.
func (e *connectTimeoutError) Is(target error) bool {
	return target == context.DeadlineExceeded && e.stage != StageTLS
}

var errConnectTimeout = errors.New("the connect timeout passed")

// connectWatch ends a connecting request whose answer doesn't come in time.
// Its clock covers every attempt together, and stands still while the request
// waits for something else: the client's own sign-in, or a server that said it
// is resuming.
type connectWatch struct {
	ctx     context.Context
	cancel  context.CancelCauseFunc
	timeout time.Duration

	mu      sync.Mutex
	timer   *time.Timer
	left    time.Duration
	started time.Time

	tcp, tlsDone, connected atomic.Bool
}

// watchConnecting starts the clock for req.
func (c *Client) watchConnecting(ctx context.Context, req *Request) *connectWatch {
	timeout := c.connectTimeout
	if req.Path != "" && timeout > 0 {
		timeout = max(timeout, HeldAnswer)
	}
	w := &connectWatch{timeout: timeout, left: timeout}
	w.ctx, w.cancel = context.WithCancelCause(ctx)
	w.run()
	return w
}

func (w *connectWatch) run() {
	if w == nil || w.timeout <= 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.started = time.Now()
	w.timer = time.AfterFunc(max(w.left, 0), func() { w.cancel(errConnectTimeout) })
}

func (w *connectWatch) pause() {
	if w == nil || w.timeout <= 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.timer.Stop()
	w.left -= time.Since(w.started)
}

// answered gives the request its whole time again, once it runs: the server answered.
func (w *connectWatch) answered() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.left = w.timeout
}

func (w *connectWatch) stop() {
	w.pause()
	w.cancel(nil)
}

// observe returns the context for one attempt, whose progress stage reports.
func (w *connectWatch) observe(ctx context.Context) context.Context {
	if w == nil {
		return ctx
	}
	w.tcp.Store(false)
	w.tlsDone.Store(false)
	w.connected.Store(false)
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		ConnectDone: func(_, _ string, err error) {
			if err == nil {
				w.tcp.Store(true)
			}
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			if err == nil {
				w.tlsDone.Store(true)
			}
		},
		GotConn: func(httptrace.GotConnInfo) { w.connected.Store(true) },
	})
}

func (w *connectWatch) stage(server *url.URL) Stage {
	switch {
	case w == nil:
		return StageUnknown
	case w.connected.Load() || w.tlsDone.Load():
		return StageRequest
	case !w.tcp.Load():
		return StageDial
	case server.Scheme == "https":
		return StageTLS
	}
	return StageRequest
}

// timedOut is the error when w's clock, and not the caller's context, ended the request.
func (w *connectWatch) timedOut(stage Stage) error {
	if w == nil || !errors.Is(context.Cause(w.ctx), errConnectTimeout) {
		return nil
	}
	return &connectTimeoutError{waited: w.timeout, stage: stage}
}

// server is the base URL req goes to, and whether it is known to be a
// Chargewire server.
func (c *Client) server(req *Request) (*url.URL, bool) {
	if req.BaseURL != nil {
		return req.BaseURL, !req.Connecting
	}
	return c.base, c.answered.Load()
}

// transportError is err, a request that got no usable answer, explained.
func (c *Client) transportError(req *Request, stage Stage, err error) *TransportError {
	failed := &TransportError{Op: req.Method + " " + req.Path, Err: err}
	if c.explain != nil {
		server, answered := c.server(req)
		failed.Explanation = c.explain(&Failure{Err: err, Server: server, Answered: answered, Stage: stage})
	}
	return failed
}
