// Licensed under the Apache License, Version 2.0.

package protocol

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
)

// UnansweredError is the failure of a request for work (Request.Work) that may
// have reached the server and got no answer, when nothing after that tells
// what became of it: the server can't be reached or doesn't take the request
// now, or it no longer has the session that knew its Idempotency-Key (§6.7).
// The work may have been done, so the driver must not do it again under
// another key.
type UnansweredError struct {
	Err error
}

func (e *UnansweredError) Error() string {
	return e.Err.Error() + "; no answer says what became of the request, so it may have run"
}

func (e *UnansweredError) Unwrap() error { return e.Err }

// mayHaveRun reports whether err leaves open that the request did its work.
func mayHaveRun(err error) bool {
	_, ok := errors.AsType[*UnansweredError](err)
	return ok
}

// MayHaveRun reports whether the request that failed with err may have done
// its work all the same, so that it must not be sent again as a new one.
func MayHaveRun(err error) bool {
	lost, ok := errors.AsType[*SessionLostError](err)
	return ok && lost.MayHaveRun || mayHaveRun(err)
}

// unansweredWork is problem, the answer to req, or an UnansweredError when it
// leaves the outcome of an earlier attempt open. An answer other than those below is the statement's own, which
// the server found by the Idempotency-Key.
func unansweredWork(req *Request, unanswered bool, problem *Problem) error {
	if problem.Status == http.StatusUnauthorized || problem.Status == http.StatusNotFound || retryableStatus(problem.Status) {
		return outcomeUnknown(req, unanswered, problem)
	}
	return problem
}

// outcomeUnknown is err, a failure that isn't the server's answer to req, or
// an UnansweredError when an attempt of req got no answer.
func outcomeUnknown(req *Request, unanswered bool, err error) error {
	if !req.Work || !unanswered {
		return err
	}
	return &UnansweredError{Err: err}
}

// lostBehindProxy reports an answer that a proxy gave for a server whose own
// it didn't get: the server may have done the work. A Chargewire server's own
// 503 (draining, resuming, busy) says that it did nothing with the request.
func lostBehindProxy(problem *Problem) bool {
	switch problem.Status {
	case http.StatusBadGateway, http.StatusGatewayTimeout:
		return true
	case http.StatusServiceUnavailable:
		return problem.Code == CodeClientHTTPError
	}
	return false
}

// sends counts how often one call of the HTTP client sent its request. That
// can be more than once: net/http sends a request with an Idempotency-Key
// again by itself when a connection it reused breaks, and says nothing of it.
type sends struct {
	started atomic.Int32
	failed  atomic.Int32
	// open: a send has started whose end was not reported yet. net/http waits
	// for a send to end before it sends again.
	open atomic.Bool
}

// watch counts the sends of a request made with the context it returns.
func (s *sends) watch(ctx context.Context) context.Context {
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		// Counted from the start of the request, not from its end: the answer
		// can be lost before the end is reported.
		WroteHeaders: func() {
			s.started.Add(1)
			s.open.Store(true)
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			// A send that failed before its headers were written never counted
			// as started, so it must not make up for one that did.
			if s.open.Swap(false) && info.Err != nil {
				s.failed.Add(1) // the server never had all of it
			}
		},
	})
}

// unanswered reports whether a send that may have reached the server whole got
// no answer. resp is the call's answer, nil when it failed; each redirect on
// the way to it answered one send too.
func (s *sends) unanswered(resp *http.Response) bool {
	whole := s.started.Load() - s.failed.Load()
	for resp != nil {
		whole--
		if resp.Request == nil {
			break
		}
		resp = resp.Request.Response
	}
	return whole > 0
}
