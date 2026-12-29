// Licensed under the Apache License, Version 2.0.

package protocol

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"time"
)

// DefaultConnectTimeout is how long connecting may wait for the server, unless
// configured otherwise (Config.ConnectTimeout).
const DefaultConnectTimeout = 30 * time.Second

// SignInLimit is the least time each attempt of a request that signs in or
// opens a session gets, however short the connect timeout: discovery has
// answered by then, so the server is known to be one, and it may hold these
// answers while it resumes, or be slow under load. Tests shorten it.
var SignInLimit = 120 * time.Second

// LateSessionWait is how long after giving up on a session's creation the
// client still waits for its id, to close it, unless Client.Close ends the
// wait; 0: as long as it waited before giving up. Tests set it.
var LateSessionWait time.Duration

// releasedDialTimeout is how long making a TCP connection may take where no
// connect timeout applies (http.DefaultTransport's).
const releasedDialTimeout = 30 * time.Second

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
	// Opened: a session has been opened on this server, so its URL was read as
	// it was meant.
	Opened bool
	// Stage is how far the request got.
	Stage Stage
	// Page is an answer that isn't a Chargewire server's: an error status
	// without a problem document. Err is nil then.
	Page *Problem
	// Refusal is a TLS alert that stands for a refusal of the client's
	// certificate (§4.4). Err is the alert.
	Refusal *Problem
	// RedirectedTo is the host:port that the server redirected the request to,
	// which then failed or answered; RedirectedToTLS that it did so from
	// http to https.
	RedirectedTo    string
	RedirectedToTLS bool
	// Limit is set when the connect timeout, or for a server that has
	// Answered the limit of one attempt, ended the wait.
	Limit time.Duration
	// Earlier is why an earlier attempt failed, when Limit ended a later one.
	Earlier error
}

// ProxyRefusal is an HTTP proxy's refusal to connect to the server: an error
// status in answer to CONNECT.
type ProxyRefusal struct{ Status int }

func (e *ProxyRefusal) Error() string { return http.StatusText(e.Status) }

// Stage is how far a request got.
type Stage int

const (
	// StageUnknown: not observed; Err is all there is to go by.
	StageUnknown Stage = iota
	// StageDial: no connection was made.
	StageDial
	// StageProxy: a proxy accepted the connection, and hasn't connected on to
	// the server.
	StageProxy
	// StageTLS: the server accepted the connection; the TLS handshake didn't finish.
	StageTLS
	// StageRequest: the request was (being) sent, and no answer came.
	StageRequest
	// StageAnswer: an answer, or part of one, came and could not be read.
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
	return target == context.DeadlineExceeded && e.stage != StageTLS && e.stage != StageProxy
}

var errConnectTimeout = errors.New("the connect timeout passed")

// connectWatch ends a connecting request whose answer doesn't come in time.
//
// For discovery the clock runs over the attempts the server doesn't answer,
// together: that is the connect timeout. For the requests after it, each
// attempt has the whole limit. Waiting between attempts, for a Retry-After
// or for the client's own sign-in never counts.
type connectWatch struct {
	ctx        context.Context
	cancel     context.CancelCauseFunc
	limit      time.Duration // 0: none
	dial       time.Duration // for a TCP connection; 0: none
	perAttempt bool
	// passed is closed when the limit has passed. A detached request goes on
	// then (createSession); any other is cancelled.
	passed   chan struct{}
	detached bool

	mu       sync.Mutex
	timer    *time.Timer
	left     time.Duration
	started  time.Time
	furthest Stage // of the attempts since the last answer
	now      *progress
	resuming *Problem // the answer whose wait is on (waitFor)
}

// progress is how far one attempt got.
type progress struct {
	tcp, tlsStarted, tlsDone, connected, answered bool
	first, target                                 string // host:port first asked for, and of the last redirect
}

// watchConnecting makes the watch for req; begin starts its clock.
func (c *Client) watchConnecting(ctx context.Context, req *Request) *connectWatch {
	w := &connectWatch{limit: c.connectTimeout, passed: make(chan struct{}), now: &progress{}}
	if req.Path != "" && w.limit > 0 {
		w.perAttempt = true
		w.limit = max(w.limit, SignInLimit)
		w.dial = max(c.connectTimeout, releasedDialTimeout)
	}
	w.left = w.limit
	w.ctx, w.cancel = context.WithCancelCause(ctx)
	return w
}

// begin starts the clock for an attempt, and returns its context.
func (w *connectWatch) begin(ctx context.Context) context.Context {
	if w == nil {
		return ctx
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	now := &progress{} // this attempt's: a dial of an earlier one may still go on
	w.now = now
	dial := w.dial
	if w.limit > 0 {
		if w.perAttempt {
			w.left = w.limit
		} else {
			dial = max(w.left, time.Nanosecond)
		}
		w.started = time.Now()
		w.timer = time.AfterFunc(max(w.left, 0), w.pass)
	}
	set := func(change func(*progress)) {
		w.mu.Lock()
		defer w.mu.Unlock()
		change(now)
	}
	return httptrace.WithClientTrace(context.WithValue(ctx, dialTimeoutKey{}, dial), &httptrace.ClientTrace{
		GetConn: func(hostPort string) { // for the request, and again for each redirect
			set(func(p *progress) {
				first := p.first
				if first == "" {
					first = hostPort
				}
				*p = progress{first: first, target: hostPort}
			})
		},
		ConnectDone:       func(_, _ string, err error) { set(func(p *progress) { p.tcp = p.tcp || err == nil }) },
		TLSHandshakeStart: func() { set(func(p *progress) { p.tlsStarted = true }) },
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			set(func(p *progress) { p.tlsDone = p.tlsDone || err == nil })
		},
		GotConn:              func(httptrace.GotConnInfo) { set(func(p *progress) { p.connected = true }) },
		GotFirstResponseByte: func() { set(func(p *progress) { p.answered = true }) },
	})
}

func (w *connectWatch) pass() {
	close(w.passed)
	if !w.detached {
		w.cancel(errConnectTimeout)
	}
}

// end stops the clock after an attempt. An answer, whatever it says, gives
// the next attempt the whole time again.
func (w *connectWatch) end(answered bool, server *url.URL) {
	if w == nil {
		return
	}
	stage := w.stage(server)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.halt()
	w.furthest = max(w.furthest, stage)
	if answered {
		w.left, w.furthest = w.limit, StageUnknown
	}
}

// halt stops the timer; the caller holds mu.
func (w *connectWatch) halt() {
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
		w.left -= time.Since(w.started)
	}
}

func (w *connectWatch) stop() {
	w.mu.Lock()
	w.halt()
	w.mu.Unlock()
	w.cancel(nil)
}

// hasPassed reports that the limit has passed, for discovery also when the
// attempt's own dial or handshake timeout used up the last of it.
func (w *connectWatch) hasPassed() bool {
	if w == nil {
		return false
	}
	select {
	case <-w.passed:
		return true
	default:
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.limit > 0 && !w.perAttempt && w.timer == nil && w.left <= 0
}

func (w *connectWatch) waitFor(problem *Problem) {
	if w != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.resuming = problem
	}
}

func (w *connectWatch) stage(server *url.URL) Stage {
	if w == nil {
		return StageUnknown
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	switch p := *w.now; {
	case p.answered:
		return StageAnswer
	case p.connected || p.tlsDone:
		return StageRequest
	case !p.tcp:
		return StageDial
	case p.tlsStarted:
		return StageTLS
	case server.Scheme == "https":
		return StageProxy // without one, TLS starts as soon as TCP is there
	}
	return StageRequest
}

type dialTimeoutKey struct{}

// DialTimeout is how long making the TCP connection for a request with this
// context may take; 0: no limit. The time is split over a name's addresses,
// so that one that doesn't answer leaves time for the next.
func DialTimeout(ctx context.Context) time.Duration {
	if timeout, ok := ctx.Value(dialTimeoutKey{}).(time.Duration); ok {
		return timeout
	}
	return releasedDialTimeout
}

// TLSHandshakeTimeout is how long one TLS handshake may take: 10 seconds, as
// http.DefaultTransport's, or longer when that many attempts of 10 seconds
// don't fill the connect timeout.
func TLSHandshakeTimeout(connectTimeout time.Duration, attempts int) time.Duration {
	if connectTimeout <= 0 {
		return 0
	}
	return max(10*time.Second, connectTimeout/time.Duration(max(attempts, 1)))
}

// server is the base URL req goes to, and whether it is known to be a
// Chargewire server.
func (c *Client) server(req *Request) (*url.URL, bool) {
	if req.BaseURL != nil {
		return req.BaseURL, !req.Connecting
	}
	return c.base, c.answered.Load()
}

// failure describes err, on req, for Config.Explain.
func (c *Client) failure(req *Request, err error) *Failure {
	server, answered := c.server(req)
	f := &Failure{Err: err, Server: server, Answered: answered, Opened: c.opened.Load(), Stage: req.watch.stage(server)}
	if w := req.watch; w != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.now.target != w.now.first {
			f.RedirectedTo = w.now.target
			f.RedirectedToTLS = server.Scheme == "http" && w.now.tlsStarted
		}
	}
	return f
}

// transportError is a request that got no usable answer, explained.
func (c *Client) transportError(req *Request, f *Failure) *TransportError {
	failed := &TransportError{Op: req.Method + " " + req.Path, Err: f.Err}
	if c.explain != nil {
		failed.Explanation = c.explain(f)
	}
	return failed
}

// timedOut is the error of a request whose limit passed; earlier is why an
// attempt before the last failed, if one did.
func (c *Client) timedOut(req *Request, earlier error) error {
	w := req.watch
	f := c.failure(req, nil)
	w.mu.Lock()
	f.Stage = max(f.Stage, w.furthest)
	w.mu.Unlock()
	f.Err = &connectTimeoutError{waited: w.limit, stage: f.Stage}
	f.Limit = w.limit
	if timeout, ok := errors.AsType[net.Error](earlier); earlier != nil && !(ok && timeout.Timeout()) {
		f.Earlier = earlier
	}
	return c.transportError(req, f)
}

// createSession sends req, which creates a session, and decodes the answer.
// When its limit passes, the caller gets the error, but the request, which
// may have run, goes on in the background: if the session's id still comes,
// the session is closed rather than left to idle out on the server.
func (c *Client) createSession(ctx context.Context, req *Request, closeSession func(id string)) (*SessionDocument, error) {
	watch := c.watchConnecting(context.WithoutCancel(ctx), req)
	watch.detached = true
	watched := *req
	watched.watch = watch
	type answer struct {
		doc *SessionDocument
		err error
	}
	answers := make(chan answer, 1)
	go func() {
		doc := &SessionDocument{}
		_, err := c.doWatched(&watched, doc)
		answers <- answer{doc: doc, err: err}
	}()
	select {
	case a := <-answers:
		return a.doc, a.err
	case <-ctx.Done():
		watch.cancel(nil)
		if a := <-answers; a.err == nil {
			return a.doc, nil
		}
		if watch.resuming != nil { // the answer above came after its last change
			return nil, whileResuming(ctx.Err(), watch.resuming)
		}
		return nil, ctx.Err()
	case <-watch.passed:
	}
	c.late.follow(func(closed <-chan struct{}) {
		wait := LateSessionWait
		if wait <= 0 {
			wait = watch.limit
		}
		giveUp := time.NewTimer(wait)
		defer giveUp.Stop()
		var a answer
		select {
		case a = <-answers:
		case <-closed:
			watch.cancel(nil)
			a = <-answers // it may have come at the last moment
		case <-giveUp.C:
			watch.cancel(nil)
			a = <-answers
		}
		if a.err == nil && a.doc.SessionID != "" {
			closeSession(a.doc.SessionID)
		}
	})
	return nil, c.timedOut(&watched, nil)
}

// lateSessions are the waits for the ids of sessions given up on.
type lateSessions struct {
	mu      sync.Mutex
	running sync.WaitGroup
	closed  chan struct{} // made by the first wait or by close
	ended   bool
}

func (l *lateSessions) channel() chan struct{} {
	if l.closed == nil {
		l.closed = make(chan struct{})
	}
	return l.closed
}

func (l *lateSessions) follow(wait func(closed <-chan struct{})) {
	l.mu.Lock()
	defer l.mu.Unlock()
	closed := l.channel()
	l.running.Go(func() { wait(closed) })
}

// Close ends the waits for sessions that opening gave up on. One whose id is
// known by now is closed on the server first, for which Close waits (a few
// seconds at most, or until ctx is done).
func (c *Client) Close(ctx context.Context) {
	c.late.mu.Lock()
	closed := c.late.channel()
	if !c.late.ended {
		c.late.ended = true
		close(closed)
	}
	c.late.mu.Unlock()
	done := make(chan struct{})
	go func() {
		c.late.running.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// ServerName is a server as messages name it: scheme, host and port. With an
// @ after the host the host may really be a user name, and the rest a
// password with a / in it: then it names nothing.
func ServerName(base *url.URL) string {
	if MayHoldCredentials(base) {
		return "the server"
	}
	return OpenedServerName(base)
}

// ServerName is the client's server as messages name it.
func (c *Client) ServerName() string {
	if c.opened.Load() {
		return OpenedServerName(c.base)
	}
	return ServerName(c.base)
}

// OpenedServerName is ServerName for a server that a session was opened on:
// its host and port are what they look like.
func OpenedServerName(base *url.URL) string {
	port := base.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[base.Scheme]
	}
	return base.Scheme + "://" + net.JoinHostPort(base.Hostname(), port)
}

// MayHoldCredentials reports a base URL that may have been meant as
// scheme://user:password@host with a password that ends the host early.
func MayHoldCredentials(base *url.URL) bool {
	return strings.Contains(base.Path, "@") || strings.Contains(base.Fragment, "@")
}
