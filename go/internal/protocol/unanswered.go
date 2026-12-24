// Licensed under the Apache License, Version 2.0.

package protocol

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
)

// UnansweredError is the answer to a request for work (Request.Work) whose
// earlier attempt may have reached the server and got no answer, when this
// answer doesn't tell what became of that attempt: the server no longer has
// the session that knew its Idempotency-Key (§6.7), or doesn't take the
// request now. The work may have been done, so the driver must not do it
// again under another key.
type UnansweredError struct {
	Problem *Problem
}

func (e *UnansweredError) Error() string {
	return e.Problem.Error() + "; an earlier attempt of this request got no answer, so it may have run"
}

func (e *UnansweredError) Unwrap() error { return e.Problem }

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

// unansweredWork is problem, or an UnansweredError when it leaves the outcome
// of an earlier attempt open. Any other answer is the statement's own, which
// the server found by the Idempotency-Key.
func unansweredWork(req *Request, unanswered bool, problem *Problem) error {
	if !req.Work || !unanswered {
		return problem
	}
	if problem.Status == http.StatusUnauthorized || problem.Status == http.StatusNotFound || retryableStatus(problem.Status) {
		return &UnansweredError{Problem: problem}
	}
	return problem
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
}

// watch counts the sends of a request made with the context it returns.
func (s *sends) watch(ctx context.Context) context.Context {
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		// Counted from the start of the request, not from its end: the answer
		// can be lost before the end is reported.
		WroteHeaders: func() { s.started.Add(1) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err != nil {
				s.failed.Add(1) // the server never had all of it
			}
		},
	})
}

// unanswered reports whether a send that may have reached the server whole
// got no answer; answered says whether the last one did.
func (s *sends) unanswered(answered bool) bool {
	whole := s.started.Load() - s.failed.Load()
	if answered {
		whole--
	}
	return whole > 0
}
