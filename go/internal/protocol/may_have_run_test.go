// Licensed under the Apache License, Version 2.0.

package protocol

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// withLostAnswers makes the server do the work of the first request to each
// route in lose, and then lose its answer and every session, as a server does
// that restarts there: dropped closes the connection, and otherwise a proxy
// answers with that status. It returns how often the work was done.
func (f *fake) withLostAnswers(lose string, status int) *int {
	inner := f.server.Config.Handler
	done, lost := new(int), false
	f.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, lose) || r.Method != http.MethodPost {
			inner.ServeHTTP(w, r)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		f.mu.Lock()
		defer f.mu.Unlock()
		if _, ok := f.sessions[strings.Split(r.URL.Path, "/")[4]]; !ok {
			writeProblem(w, http.StatusNotFound, CodeSessionNotFound, "")
			return
		}
		*done++
		if !lost {
			lost = true
			f.sessions = map[string]map[string]any{}
			if status != 0 {
				http.Error(w, "<html>the proxy got no answer</html>", status)
				return
			}
			conn, _, _ := w.(http.Hijacker).Hijack()
			conn.Close()
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"statement_id": "q1", "state": "succeeded", "rows_ingested": 1,
			"result": map[string]any{"kind": "update", "rows_affected": 1}})
	})
	return done
}

// Work whose answer was lost is never done again in the session that replaces
// the one it ran in: nobody can tell whether it was done.
func TestWorkThatMayHaveRunIsNotRunAgain(t *testing.T) {
	ctx := context.Background()
	statement := func(session *Session) error {
		body, _ := SubmitDocument("INSERT INTO t VALUES (1)", nil)
		_, err := session.Submit(ctx, &Submission{Body: body, SQL: "INSERT INTO t VALUES (1)"})
		return err
	}
	ingest := func(session *Session) error {
		body, _ := JSONBody("rows")
		_, err := session.Ingest(ctx, IngestRequest{Table: "t", Mode: "append", Body: body})
		return err
	}
	for _, tc := range []struct {
		name, route string
		status      int
		// attempts is the driver's bound; with 1, only Go's own HTTP client
		// sends the request again, unseen, on a connection it reused.
		attempts int
		run      func(*Session) error
	}{
		{"statement, connection closed", "/statements", 0, 4, statement},
		{"statement, closed, sent again by net/http alone", "/statements", 0, 1, statement},
		{"statement, 502", "/statements", http.StatusBadGateway, 4, statement},
		{"statement, 503 from a proxy", "/statements", http.StatusServiceUnavailable, 4, statement},
		{"statement, 504", "/statements", http.StatusGatewayTimeout, 4, statement},
		{"ingest, connection closed", "/ingest", 0, 4, ingest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(t).withSessions()
			done := f.withLostAnswers(tc.route, tc.status)
			session, err := f.client(password, tc.attempts).OpenSession(ctx, nil, true)
			if err != nil {
				t.Fatal(err)
			}
			err = tc.run(session)
			if *done != 1 {
				t.Fatalf("the work was done %d times (error %v)", *done, err)
			}
			lost, ok := errors.AsType[*SessionLostError](err)
			if !ok || !lost.MayHaveRun || lost.NewID == "" || !HasCode(err, CodeSessionNotFound) {
				t.Fatalf("error %v, want one that says the work may have been done", err)
			}
			if !strings.Contains(err.Error(), "may have run") {
				t.Errorf("the error doesn't say so: %v", err)
			}
			if err := tc.run(session); err != nil || *done != 2 {
				t.Fatalf("the connection can't be used again: %v (%d)", err, *done)
			}
		})
	}
}

// Without a replacement session the error says it as well.
func TestWorkThatMayHaveRunWithoutReconnect(t *testing.T) {
	f := newFake(t).withSessions()
	done := f.withLostAnswers("/statements", 0)
	session, err := f.client(password, 4).OpenSession(context.Background(), nil, false)
	if err != nil {
		t.Fatal(err)
	}
	err = submitUpdate(t, session)
	if lost, ok := errors.AsType[*SessionLostError](err); !ok || !lost.MayHaveRun || lost.NewID != "" || *done != 1 {
		t.Fatalf("error %v after %d runs", err, *done)
	}
}

// An answer that says the server did nothing with the request leaves nothing
// in doubt: the statement runs in the replacement.
func TestRefusedWorkIsRunInTheReplacement(t *testing.T) {
	for _, code := range []string{CodeServerDraining, CodeServerResuming} {
		t.Run(code, func(t *testing.T) {
			f := newFake(t).withSessions()
			inner, refused := f.server.Config.Handler, false
			f.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/statements") && !refused {
					refused = true
					f.evict()
					w.Header().Set("Retry-After", "1")
					writeProblem(w, http.StatusServiceUnavailable, code, "")
					return
				}
				inner.ServeHTTP(w, r)
			})
			client := f.client(password, 4)
			client.resumeTimeout = time.Minute
			session, err := client.OpenSession(context.Background(), nil, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := submitUpdate(t, session); err != nil {
				t.Fatalf("a statement the server refused did not run in the replacement: %v", err)
			}
			if n := f.statementsRun(session.ID()); n != 1 {
				t.Fatalf("%d statements ran", n)
			}
		})
	}
}

// assertMayHaveRun checks an error for work that was done once, unanswered.
func assertMayHaveRun(t *testing.T, err error, done int) {
	t.Helper()
	if done != 1 {
		t.Errorf("the work was done %d times, want once", done)
	}
	if !MayHaveRun(err) || !strings.Contains(err.Error(), "may have run") {
		t.Errorf("the error doesn't say that the work may have been done: %v", err)
	}
}

// A lost answer stays lost whatever goes wrong next: the error says that the
// work may have been done when the server doesn't come back, when signing in
// again fails, and for a commit, which is never sent again.
func TestLostAnswerFollowedByAnotherFailure(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, route string
		// after answers every request once the work is done.
		after func(w http.ResponseWriter, r *http.Request)
		run   func(*Session) error
	}{
		{"the server stays down", "/statements", func(w http.ResponseWriter, _ *http.Request) {
			conn, _, _ := w.(http.Hijacker).Hijack()
			conn.Close()
		}, func(s *Session) error { return submitUpdate(t, s) }},
		{"signing in again fails", "/statements", func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/auth/token") {
				writeProblem(w, http.StatusForbidden, "sign_in_closed", "")
				return
			}
			writeProblem(w, http.StatusUnauthorized, CodeInvalidToken, "")
		}, func(s *Session) error { return submitUpdate(t, s) }},
		{"commit", "/commit", func(w http.ResponseWriter, _ *http.Request) {
			writeProblem(w, http.StatusNotFound, CodeSessionNotFound, "")
		}, func(s *Session) error { return s.Commit(ctx) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(t).withSessions()
			inner, done := f.server.Config.Handler, 0
			f.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				f.mu.Lock()
				over := done > 0
				f.mu.Unlock()
				switch {
				case over:
					tc.after(w, r)
				case strings.HasSuffix(r.URL.Path, tc.route):
					_, _ = io.Copy(io.Discard, r.Body)
					f.mu.Lock()
					done++
					f.mu.Unlock()
					conn, _, _ := w.(http.Hijacker).Hijack()
					conn.Close()
				default:
					inner.ServeHTTP(w, r)
				}
			})
			session, err := f.client(password, 4).OpenSession(ctx, nil, true)
			if err != nil {
				t.Fatal(err)
			}
			err = tc.run(session)
			f.mu.Lock()
			defer f.mu.Unlock()
			assertMayHaveRun(t, err, done)
		})
	}
}

// A statement the server had taken, lost with its session while the driver
// waits for its end, may have run.
func TestRunningStatementLostWithItsSession(t *testing.T) {
	f := newFake(t).withSessions()
	inner, done := f.server.Config.Handler, 0
	f.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/statements") && r.Method == http.MethodPost:
			f.mu.Lock()
			done++
			f.mu.Unlock()
			f.evict()
			writeJSON(w, http.StatusAccepted, map[string]any{"statement_id": "q1", "state": "running"})
		case strings.Contains(r.URL.Path, "/statements/q1"):
			writeProblem(w, http.StatusNotFound, CodeSessionNotFound, "")
		default:
			inner.ServeHTTP(w, r)
		}
	})
	session, err := f.client(password, 4).OpenSession(context.Background(), nil, true)
	if err != nil {
		t.Fatal(err)
	}
	ref := StatementRef{SessionID: session.ID(), StatementID: "q1"}
	if err := submitUpdate(t, session); err != nil {
		t.Fatal(err)
	}
	_, err = session.WaitDone(context.Background(), ref, &StatementDocument{StatementID: "q1", State: "running"}, 0)
	f.mu.Lock()
	defer f.mu.Unlock()
	assertMayHaveRun(t, err, done)
}

// A redirect is an answer: behind one, a session lost while idle is replaced
// and the statement runs there.
func TestRedirectIsNotALostAnswer(t *testing.T) {
	f := newFake(t).withSessions()
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, f.server.URL+r.URL.RequestURI(), http.StatusPermanentRedirect)
	}))
	defer front.Close()
	base, _ := url.Parse(front.URL + "/chargewire")
	session, err := NewClient(Config{BaseURL: base, Credentials: password, MaxAttempts: 4}).OpenSession(context.Background(), nil, true)
	if err != nil {
		t.Fatal(err)
	}
	f.evict()
	if err := submitUpdate(t, session); err != nil {
		t.Fatalf("the statement did not run in the replacement: %v", err)
	}
	if n := f.statementsRun(session.ID()); n != 1 {
		t.Fatalf("%d statements ran", n)
	}
}
