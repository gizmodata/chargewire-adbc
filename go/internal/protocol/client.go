// Licensed under the Apache License, Version 2.0.

package protocol

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase/gadgets"
)

// Credentials say how the client gets its access token (§4). Exactly one way
// is used: a password grant, a token exchange, a client certificate, or a
// token issued elsewhere.
type Credentials struct {
	// ClientCertificate signs in with the client_certificate grant (§4.4):
	// the TLS client certificate is the credential.
	ClientCertificate bool
	Username          string
	Password          string
	// SubjectToken is an identity provider's token for the token_exchange
	// grant.
	SubjectToken string
	// AccessToken is a Chargewire access token obtained outside the driver. It
	// is used as is and cannot be renewed.
	AccessToken string
}

// grant is the token-endpoint request these credentials make, or nil when
// they carry a ready access token.
func (c Credentials) grant() map[string]string {
	switch {
	case c.AccessToken != "":
		return nil
	case c.ClientCertificate:
		return map[string]string{"grant_type": GrantClientCertificate}
	case c.SubjectToken != "":
		return map[string]string{"grant_type": GrantTokenExchange, "subject_token": c.SubjectToken}
	default:
		return map[string]string{"grant_type": GrantPassword, "username": c.Username, "password": c.Password}
	}
}

// Config configures a Client.
type Config struct {
	// BaseURL is the protocol's base path, e.g. https://db.example.com/chargewire
	// (§2.1).
	BaseURL     *url.URL
	HTTPClient  *http.Client
	Credentials Credentials
	// MaxAttempts bounds how often a request that is safe to repeat is sent
	// (first try included).
	MaxAttempts int
	// ResumeTimeout is how long a request the server answers with
	// server_resuming is sent again, each time after the answer's Retry-After
	// (DefaultResumeRetryAfter when it has none, at least MinResumeRetryAfter
	// and at most MaxResumeRetryAfter),
	// counted from the request's first attempt. Once the next attempt would
	// start after that, the server_resuming error is returned. 0 never sends
	// such a request again. It is separate from MaxAttempts: a resuming server
	// is not a failing one.
	ResumeTimeout time.Duration
	// ConnectTimeout is how long the server may take to answer while
	// connecting: discovery, and each request that signs in or opens a session
	// (Request.Connecting), which get at least SignInLimit per attempt. 0: no
	// limit.
	// It never bounds other requests, a wait for a resuming server, or a
	// person's browser sign-in.
	ConnectTimeout time.Duration
	// Explain, when set, says in the user's words why a request got no usable
	// answer (TransportError.Explanation).
	Explain   func(*Failure) string
	UserAgent string
	Logger    *slog.Logger
	// Fallback, when set, is the spelling Discover tries next when the
	// server answers discovery at BaseURL with 404: if the server describes
	// itself in it at Fallback.Root (same scheme and host), the client speaks
	// that spelling from then on.
	Fallback *Dialect
}

// Client speaks the protocol to one server. It is safe for concurrent use;
// every session of an ADBC database shares one Client and its access token.
type Client struct {
	base        *url.URL
	http        *http.Client
	credentials Credentials
	maxAttempts int
	userAgent   string
	logger      *slog.Logger
	fallback    *Dialect
	// dialect is the spelling discovery settled on; nil for the current one.
	// Set only by Discover, before the client is shared.
	dialect *Dialect

	resumeTimeout  time.Duration
	connectTimeout time.Duration
	explain        func(*Failure) string
	// answered: the server at base has answered discovery.
	answered atomic.Bool
	// opened: a session has been opened on it, or attached to.
	opened atomic.Bool
	late   lateSessions
	// now and sleep are the clock the resume waits use (tests replace them).
	now   func() time.Time
	sleep func(ctx context.Context, d time.Duration) error

	tokenMu sync.Mutex
	// tokenGen counts the client's sign-ins: which token a lazy session's
	// first request may use (signInAfter).
	tokenGen uint64
	token    string
	renewAt  time.Time // when to replace the token; zero when its lifetime is unknown
	// expiresAt is when the token expires, from the token response's
	// expires_in or the token's own exp claim; zero when unknown.
	expiresAt time.Time
}

// NewClient returns a client for cfg.BaseURL.
func NewClient(cfg Config) *Client {
	client := &Client{
		base:           cfg.BaseURL,
		http:           cfg.HTTPClient,
		credentials:    cfg.Credentials,
		maxAttempts:    max(cfg.MaxAttempts, 1),
		userAgent:      cfg.UserAgent,
		resumeTimeout:  max(cfg.ResumeTimeout, 0),
		connectTimeout: max(cfg.ConnectTimeout, 0),
		explain:        cfg.Explain,
		now:            time.Now,
		sleep:          gadgets.SleepCtx,
		logger:         cfg.Logger,
		fallback:       cfg.Fallback,
		token:          cfg.Credentials.AccessToken,
		expiresAt:      TokenExpiry(cfg.Credentials.AccessToken),
	}
	if client.http == nil {
		client.http = http.DefaultClient
	}
	if client.logger == nil {
		client.logger = slog.New(slog.DiscardHandler)
	}
	return client
}

// BaseURL is the server's base path (§2.1).
func (c *Client) BaseURL() *url.URL {
	u := *c.base
	return &u
}

// Request is one protocol call.
type Request struct {
	Method string
	// Path is relative to the base path, e.g. "/v1/sessions".
	Path   string
	Query  url.Values
	Header http.Header
	Body   *Body
	// Idempotent marks a request that may be sent again when its response
	// is lost or the server asks for a retry: reads, deletes, and writes
	// that carry an Idempotency-Key (§6.7).
	Idempotent bool
	// Work marks a request that does work which must not be done twice: it
	// runs a statement, writes rows or commits. When it fails and an attempt got
	// no answer, the error says that the work may have been done
	// (UnansweredError).
	Work bool
	// BaseURL, when set, sends the request to another server of the same
	// deployment (a partition's location, §6.2).
	BaseURL *url.URL
	// Anonymous requests carry no access token (§3, §4.1).
	Anonymous bool
	// Trace, when set, observes the request's progress on the wire.
	Trace *httptrace.ClientTrace
	// MaxAttempts, when 1 or more, bounds how often this request is sent
	// below the client's own bound (best-effort requests such as ending a
	// session when a connection closes).
	MaxAttempts int
	// NoRenew sends the request with the token the client has, never signing
	// in for it, before (a token near its expiry) or after (invalid_token): a
	// close or cancel (ending a session, statement, prepared statement or
	// ingest) must not sign in, because a sign-in wakes a stopped server that
	// resumes on sign-in, for nobody. Nor is it sent again while the server
	// resumes (server_resuming): a resuming server holds nothing to end.
	NoRenew bool
	// Connecting marks a request that is part of connecting (discovery,
	// signing in, opening or attaching to a session): its answer must come
	// within Config.ConnectTimeout. Send it with doJSON.
	Connecting bool

	watch *connectWatch // doJSON's, for a connecting request
}

// Do sends req and returns a 2xx response, whose body the caller closes. An
// error response comes back as a *Problem, or one wrapped in an
// UnansweredError (Request.Work).
//
// Do retries what is safe to retry: transport failures and 421/429/502/503/504
// answers to idempotent requests (honouring Retry-After), with backoff and
// jitter. A request refused with invalid_token is sent again once with a
// fresh token, when the credentials can obtain one and the refusal's reason
// allows it (§4.2), unless it is a close or cancel (Request.NoRenew). A
// request answered with server_resuming is sent again, unchanged, until the
// server has resumed or the client's ResumeTimeout has passed (see
// resumeWait); those repeats don't count as attempts.
func (c *Client) Do(ctx context.Context, req *Request) (*http.Response, error) {
	backoff := gadgets.Backoff{Start: 200 * time.Millisecond, Max: 5 * time.Second, Mul: 2}
	renewed := false
	unanswered := false // an attempt so far may have reached the server, which didn't answer it
	started := c.now()
	server, _ := c.server(req)
	var lastErr error // why the attempt before failed
	// ended is the error when ctx ended: the caller's own, or the watch's.
	ended := func() error {
		if req.watch.hasPassed() {
			return c.timedOut(req, lastErr)
		}
		return ctx.Err()
	}
	for attempt := 1; ; attempt++ {
		if req.watch.hasPassed() {
			return nil, ended() // given up on: a request that may have run is not sent again
		}
		token := ""
		switch {
		case req.Anonymous:
		case req.NoRenew:
			token = c.currentToken()
		default:
			var err error
			if token, err = c.accessToken(ctx); err != nil {
				return nil, outcomeUnknown(req, unanswered, err)
			}
		}
		sent := &sends{}
		attemptCtx := ctx
		if req.Work {
			attemptCtx = sent.watch(ctx)
		}
		resp, err := c.send(req.watch.begin(attemptCtx), req, token)
		if sent.unanswered(resp) {
			unanswered = true
		}
		maxAttempts := c.maxAttempts
		if req.MaxAttempts > 0 {
			maxAttempts = min(maxAttempts, req.MaxAttempts)
		}
		canRepeat := req.Body.Replayable() && attempt < maxAttempts
		if err != nil {
			req.watch.end(false, server)
			if ctx.Err() != nil || req.watch.hasPassed() {
				return nil, ended()
			}
			if refusal := tlsAlertProblem(err); refusal != nil {
				// The server refused the client certificate at the handshake
				// (§4.4): that refusal, not an unreachable server.
				if c.explain != nil {
					f := c.failure(req, err)
					f.Refusal = refusal
					refusal.Detail = c.explain(f)
				} else {
					refusal.Detail += ": " + err.Error()
				}
				return nil, refusal
			}
			lastErr = c.transportError(req, c.failure(req, err))
			if !req.Idempotent || !canRepeat || permanent(err) {
				return nil, outcomeUnknown(req, unanswered, lastErr)
			}
			c.logger.DebugContext(ctx, "retrying after transport error", "path", req.Path, "attempt", attempt, "error", lastErr)
			if err := gadgets.SleepCtx(ctx, backoff.Next()); err != nil {
				return nil, ended()
			}
			continue
		}
		if resp.StatusCode < 300 {
			return resp, nil
		}
		problem := readProblem(resp)
		req.watch.end(true, server)
		if c.dialect != nil {
			c.dialect.problem(problem)
		}
		if lostBehindProxy(problem) {
			unanswered = true
		}
		switch {
		case problem.Code == CodeServerResuming:
			// A stopped server is starting again and did nothing with the
			// request: send the same request again once it says to, never
			// through the bounded retry below (a resume takes minutes).
			wait, ok := c.resumeWait(req, problem, started)
			if !ok {
				return nil, unansweredWork(req, unanswered, problem)
			}
			c.logger.DebugContext(ctx, "server resuming; waiting to send the request again", "path", req.Path,
				"wait", wait, "request_id", problem.RequestID)
			req.watch.waitFor(problem)
			if err := c.sleep(ctx, wait); err != nil {
				return nil, whileResuming(err, problem)
			}
			req.watch.waitFor(nil)
			attempt--
			continue
		case problem.Code == CodeInvalidToken && renewable(problem.Reason) && !renewed && !req.Anonymous &&
			!req.NoRenew && c.credentials.grant() != nil && req.Body.Replayable():
			// The token expired or the server forgot it: get a new one and
			// send the request again, once (§4.2). This is not a retry of the
			// operation, which the server refused before running it.
			renewed = true
			if err := c.renewToken(ctx, token); err != nil {
				return nil, outcomeUnknown(req, unanswered, err)
			}
			attempt--
			continue
		case req.Idempotent && canRepeat && retryableStatus(resp.StatusCode):
			wait := problem.RetryAfter
			if wait == 0 {
				wait = backoff.Next()
			}
			c.logger.DebugContext(ctx, "retrying", "path", req.Path, "attempt", attempt, "status", resp.StatusCode, "code", problem.Code, "wait", wait)
			lastErr = problem
			if err := gadgets.SleepCtx(ctx, wait); err != nil {
				return nil, ended()
			}
			continue
		}
		return nil, unansweredWork(req, unanswered, problem)
	}
}

// whileResuming is err, the end of the caller's context, during a wait for a
// server that answered with problem.
func whileResuming(err error, problem *Problem) error {
	return fmt.Errorf("%w (while waiting for the server to resume: %v)", err, problem)
}

// Waits between attempts of a request the server answers with
// server_resuming.
const (
	// DefaultResumeTimeout is how long a request is sent again while the
	// server resumes, unless configured otherwise: a server on a node that has
	// to be launched first takes minutes.
	DefaultResumeTimeout = 600 * time.Second
	// DefaultResumeRetryAfter is the wait when the answer has no Retry-After
	// (or 0).
	DefaultResumeRetryAfter = 3 * time.Second
	// MinResumeRetryAfter is the shortest wait, whatever Retry-After says: a
	// "0" must not send requests back to back for the whole resume timeout.
	MinResumeRetryAfter = time.Second
	// MaxResumeRetryAfter caps a longer Retry-After.
	MaxResumeRetryAfter = 60 * time.Second
)

// resumeWait is how long to wait before sending req again after a
// server_resuming answer, and false when it is not sent again: resume waits
// are off (ResumeTimeout 0), the next attempt would start after the
// request's resume deadline (problem's detail then says so), its body was
// streamed and can't be sent again, or it is a best-effort request with its
// own MaxAttempts (ending a session as a connection closes) or a close or
// cancel (NoRenew), which is not worth a wait for a resume.
func (c *Client) resumeWait(req *Request, problem *Problem, started time.Time) (time.Duration, bool) {
	if c.resumeTimeout <= 0 || req.MaxAttempts > 0 || req.NoRenew || !req.Body.Replayable() {
		return 0, false
	}
	wait := DefaultResumeRetryAfter
	if problem.HasRetryAfter {
		wait = max(problem.RetryAfter, MinResumeRetryAfter)
	}
	wait = min(wait, MaxResumeRetryAfter)
	if c.now().Add(wait).After(started.Add(c.resumeTimeout)) {
		suffix := fmt.Sprintf("still resuming after %s, the resume timeout", c.resumeTimeout)
		if problem.Detail == "" {
			problem.Detail = "the server is resuming (" + suffix + ")"
		} else {
			problem.Detail += " (" + suffix + ")"
		}
		return 0, false
	}
	return wait, true
}

// renewable reports an invalid_token reason after which signing in again may
// help (§4.2): none, token_expired, or one this driver doesn't know. After
// token_revoked, credentials_changed or principal_dropped someone withdrew the
// access on purpose, or the old credentials fail too: the refusal and its
// reason go to the caller instead.
func renewable(reason string) bool {
	switch reason {
	case ReasonTokenRevoked, ReasonCredentialsChanged, ReasonPrincipalDropped:
		return false
	}
	return true
}

// permanent reports a transport error that sending again cannot cure: the
// TLS handshake failed on a certificate, or met a plain-HTTP server.
func permanent(err error) bool {
	var verification *tls.CertificateVerificationError
	var alert tls.AlertError
	var authority x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var invalid x509.CertificateInvalidError
	return errors.As(err, &verification) || errors.As(err, &alert) || errors.As(err, &authority) ||
		errors.As(err, &hostname) || errors.As(err, &invalid) || SpeaksPlainHTTP(err) || BadHeader(err)
}

// SpeaksPlainHTTP reports a TLS handshake that the server answered with plain
// HTTP: the client sent only its TLS hello, and nothing else (no request, no
// credentials) reached the server.
func SpeaksPlainHTTP(err error) bool {
	if errors.Is(err, http.ErrSchemeMismatch) {
		return true
	}
	var record tls.RecordHeaderError
	return errors.As(err, &record) && string(record.RecordHeader[:]) == "HTTP/"
}

// BadHeader reports a request that was never sent: the access token has a
// character, such as a line break, that an HTTP header can't carry.
func BadHeader(err error) bool {
	return strings.Contains(err.Error(), `invalid header field value for "Authorization"`)
}

// retryableStatus is an answer that a repeat of the same request may not get.
func retryableStatus(status int) bool {
	switch status {
	case http.StatusMisdirectedRequest, http.StatusTooManyRequests, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func (c *Client) send(ctx context.Context, req *Request, token string) (*http.Response, error) {
	base := c.base
	if req.BaseURL != nil {
		base = req.BaseURL
	}
	target := *base
	target.Path = strings.TrimSuffix(base.Path, "/") + req.Path
	target.RawPath = ""
	target.RawQuery = req.Query.Encode()

	var body io.Reader
	length := int64(0)
	if req.Body != nil {
		body, length = req.Body.Open()
	}
	if req.Trace != nil {
		ctx = httptrace.WithClientTrace(ctx, req.Trace)
	}
	httpReq, err := http.NewRequestWithContext(ctx, req.Method, target.String(), body)
	if err != nil {
		return nil, err
	}
	httpReq.ContentLength = length
	for key, values := range req.Header {
		httpReq.Header[key] = values
	}
	if req.Body != nil {
		httpReq.Header.Set("Content-Type", req.Body.contentType)
	}
	if httpReq.Header.Get("Accept") == "" {
		httpReq.Header.Set("Accept", MediaTypeJSON)
	}
	if token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+token)
	}
	if c.userAgent != "" {
		httpReq.Header.Set("User-Agent", c.userAgent)
	}
	if c.dialect != nil {
		c.dialect.requestHeaders(httpReq.Header)
	}
	start := time.Now()
	resp, err := c.http.Do(httpReq)
	if err == nil {
		if c.dialect != nil {
			c.dialect.responseHeaders(resp.Header)
		}
		c.logger.DebugContext(ctx, "chargewire request", "method", req.Method, "path", req.Path,
			"status", resp.StatusCode, "request_id", resp.Header.Get("Chargewire-Request-Id"),
			"elapsed", time.Since(start))
	}
	return resp, err
}

// doJSON sends req and decodes a JSON answer into out (when out is non-nil).
func (c *Client) doJSON(ctx context.Context, req *Request, out any) (*http.Response, error) {
	if req.Connecting {
		watched := *req // the watch is this call's alone
		watched.watch = c.watchConnecting(ctx, req)
		return c.doWatched(&watched, out)
	}
	return c.exchange(ctx, req, out)
}

// doWatched is doJSON for a request that has its watch.
func (c *Client) doWatched(req *Request, out any) (*http.Response, error) {
	defer req.watch.stop()
	return c.exchange(req.watch.ctx, req, out)
}

func (c *Client) exchange(ctx context.Context, req *Request, out any) (*http.Response, error) {
	resp, err := c.Do(ctx, req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp, nil
	}
	if err := decodeInto(resp, out); err != nil {
		if req.watch.hasPassed() && ctx.Err() != nil {
			return resp, c.timedOut(req, nil)
		}
		if failed, ok := errors.AsType[*TransportError](err); ok && req.Connecting && c.explain != nil {
			f := c.failure(req, failed.Err)
			f.Stage = StageAnswer
			failed.Explanation = c.explain(f)
		}
		return resp, err
	}
	return resp, nil
}

// decodeInto decodes a JSON response body into out.
func decodeInto(resp *http.Response, out any) error {
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		op := ""
		if resp.Request != nil {
			op = resp.Request.Method + " " + resp.Request.URL.Path
		}
		return &TransportError{Op: op, Err: fmt.Errorf("decoding the response: %w", err)}
	}
	return nil
}

// TransportError is a request that got no HTTP answer, or an unreadable one.
type TransportError struct {
	Op  string
	Err error
	// Explanation, when set, is the whole error in the user's words, server
	// and Err included (Config.Explain).
	Explanation string
}

func (e *TransportError) Error() string {
	if e.Explanation != "" {
		return e.Explanation
	}
	return e.Op + ": " + e.Err.Error()
}
func (e *TransportError) Unwrap() error { return e.Err }

// Discover reads the discovery document (§3.1) and checks the server speaks
// protocol version 1. With a Fallback, a server that answers 404 is asked
// again at the fallback's root; when it describes itself there in that
// spelling, the client speaks it from then on. Otherwise the first answer's
// error stands. Call it once, before the client is shared.
func (c *Client) Discover(ctx context.Context) (*Discovery, error) {
	doc, err := c.discover(ctx, nil)
	if err != nil && c.fallback != nil && HasStatus(err, http.StatusNotFound) {
		alt := *c.base
		alt.Path, alt.RawPath = c.fallback.Root, ""
		if other, otherErr := c.discover(ctx, &alt); otherErr == nil && other.Protocol == c.fallback.Protocol {
			c.base, c.dialect = &alt, c.fallback
			doc, err = other, nil
		}
	}
	if err != nil {
		if page, ok := errors.AsType[*Problem](err); ok && page.Code == CodeClientHTTPError && c.explain != nil {
			page.Detail = c.explain(&Failure{Server: c.base, Stage: StageAnswer, Page: page})
		}
		return nil, err
	}
	want := ProtocolName
	if c.dialect != nil {
		want = c.dialect.Protocol
	}
	if doc.Protocol != want {
		return nil, fmt.Errorf("%s does not describe a Chargewire server (protocol %q). Check the host and port", ServerName(c.base), doc.Protocol)
	}
	for _, version := range doc.ProtocolVersions {
		if version == "1" {
			c.answered.Store(true)
			return doc, nil
		}
	}
	return nil, fmt.Errorf("the server at %s does not speak Chargewire version 1 (it offers %v)", ServerName(c.base), doc.ProtocolVersions)
}

// discover reads the discovery document at base (nil: the client's own).
func (c *Client) discover(ctx context.Context, base *url.URL) (*Discovery, error) {
	doc := &Discovery{}
	// The time from the request's last byte to the answer's first is about one
	// round trip: the server answers discovery at once.
	var mu sync.Mutex
	var wrote time.Time
	var rtt time.Duration
	trace := &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				mu.Lock()
				wrote = time.Now()
				mu.Unlock()
			}
		},
		GotFirstResponseByte: func() {
			mu.Lock()
			if !wrote.IsZero() {
				if d := time.Since(wrote); rtt == 0 || d < rtt {
					rtt = d
				}
			}
			mu.Unlock()
		},
	}
	req := &Request{Method: http.MethodGet, Path: "", Idempotent: true, Anonymous: true, Trace: trace, BaseURL: base,
		Connecting: true}
	if _, err := c.doJSON(ctx, req, doc); err != nil {
		return nil, err
	}
	mu.Lock()
	doc.RTT = rtt
	mu.Unlock()
	return doc, nil
}

// ServerStopped reads the discovery document again (§3.1) for its state
// only: whether a stand-in says the server is stopped now (Discovery.Stopped).
// Discovery never wakes a server, so a connection can ask before it decides
// whether to sign in.
func (c *Client) ServerStopped(ctx context.Context) (bool, error) {
	doc, err := c.discover(ctx, nil)
	if err != nil {
		return false, err
	}
	return doc.Stopped(), nil
}

// Authenticate obtains an access token now, so that wrong credentials fail
// at connect time rather than on the first statement.
func (c *Client) Authenticate(ctx context.Context) error {
	if c.credentials.grant() == nil {
		return nil
	}
	return c.renewToken(ctx, "")
}

// accessToken returns a token to send, renewing it first when it is about to
// expire. Renewing a little early keeps a long upload from being refused at
// its end (a proxy that buffers the body checks the token last).
func (c *Client) accessToken(ctx context.Context) (string, error) {
	c.tokenMu.Lock()
	token, fresh := c.token, c.tokenFresh()
	c.tokenMu.Unlock()
	if fresh {
		return token, nil
	}
	if c.credentials.grant() == nil {
		return token, nil // a token issued elsewhere: send it, the server decides
	}
	if err := c.renewToken(ctx, token); err != nil {
		return "", err
	}
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	return c.token, nil
}

// currentToken is the token in use (possibly stale).
func (c *Client) currentToken() string {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	return c.token
}

// tokenFresh reports whether the current token can still be sent. The caller
// holds tokenMu.
func (c *Client) tokenFresh() bool {
	return c.token != "" && (c.renewAt.IsZero() || time.Now().Before(c.renewAt))
}

// renewMargin is how long before its expiry a token is replaced, at most.
const renewMargin = 2 * time.Minute

// renewToken replaces stale with a new token, unless another caller already
// did.
func (c *Client) renewToken(ctx context.Context, stale string) error {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	if c.token != stale && c.tokenFresh() {
		return nil
	}
	return c.signIn(ctx)
}

// tokenGeneration is how many times the client has signed in.
func (c *Client) tokenGeneration() uint64 {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	return c.tokenGen
}

// signInAfter signs in unless the client already did after its sign-in
// number gen (tokenGeneration), so that a connection opened at gen uses a
// token issued after it opened. A token from before may have been revoked
// on purpose since (a person stopped the server, which ends the tokens issued
// until then), and a connection opened after that is a new one, which signs
// in like any. Credentials that can't sign in (a token issued elsewhere) keep
// their token.
func (c *Client) signInAfter(ctx context.Context, gen uint64) error {
	if c.credentials.grant() == nil {
		return nil
	}
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	if c.tokenGen > gen {
		return nil
	}
	return c.signIn(ctx)
}

// signIn gets a new token with the client's credentials. The caller holds
// tokenMu.
func (c *Client) signIn(ctx context.Context) error {
	grant := c.credentials.grant()
	if grant == nil {
		return errors.New("a new access token is needed, but the driver was given a token issued elsewhere, which it cannot renew")
	}
	body, err := JSONBody(grant)
	if err != nil {
		return err
	}
	answer := &tokenResponse{}
	req := &Request{Method: http.MethodPost, Path: "/v1/auth/token", Body: body, Idempotent: true, Anonymous: true, Connecting: true}
	if _, err := c.doJSON(ctx, req, answer); err != nil {
		if refusal, ok := errors.AsType[*Problem](err); ok && refusal.Code == CodeInvalidCredentials {
			refusal.Detail += missingCredentials(grant)
		}
		return err
	}
	if answer.AccessToken == "" || !strings.EqualFold(answer.TokenType, "bearer") {
		return errors.New("the token endpoint did not return a bearer token")
	}
	c.token = answer.AccessToken
	c.tokenGen++
	c.renewAt = time.Time{}
	c.expiresAt = TokenExpiry(answer.AccessToken)
	if answer.ExpiresIn > 0 {
		lifetime := time.Duration(answer.ExpiresIn) * time.Second
		now := time.Now()
		c.renewAt = now.Add(lifetime - min(renewMargin, lifetime/4))
		c.expiresAt = now.Add(lifetime)
	}
	return nil
}

// missingCredentials says which part of a refused password grant was never
// given. Only the server can refuse it: one may accept an empty password.
func missingCredentials(grant map[string]string) string {
	if grant["grant_type"] != GrantPassword {
		return ""
	}
	switch user, password := grant["username"] != "", grant["password"] != ""; {
	case user && !password:
		return "; no password was given (option password)"
	case !user && password:
		return "; no user name was given (option username)"
	case !user:
		return "; no user name and no password were given (options username and password)"
	}
	return ""
}

// CurrentToken is the access token the client sends, renewed first when it
// is about to expire and the client can renew it, and when it expires (zero
// when unknown). It is a bearer secret.
func (c *Client) CurrentToken(ctx context.Context) (string, time.Time, error) {
	if _, err := c.accessToken(ctx); err != nil {
		return "", time.Time{}, err
	}
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	return c.token, c.expiresAt, nil
}

// TokenExpiry is the exp claim of a token that is a JWT, or zero. The token
// is not verified: the time only informs the caller (the server decides).
func TokenExpiry(token string) time.Time {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return time.Time{}
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return time.Time{}
	}
	var claims struct {
		Exp json.Number `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Exp == "" {
		return time.Time{}
	}
	seconds, err := claims.Exp.Float64()
	if err != nil || seconds <= 0 || seconds > 1<<40 {
		return time.Time{}
	}
	return time.Unix(int64(seconds), 0)
}
