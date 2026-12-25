// Licensed under the Apache License, Version 2.0.

//go:build integration

// What the driver does when the network or the server lets it down: cut
// result streams, lost answers, sessions the server no longer has.

package chargewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/gizmodata/chargewire-adbc/go/v2/internal/protocol"
)

const bigQuery = "SELECT i, i * 2 AS j FROM range(1000000) t(i)"

// checkBig verifies the rows of bigQuery.
func checkBig(t *testing.T, table arrow.Table) {
	t.Helper()
	values := int64s(t, table, 0)
	if len(values) != 1_000_000 {
		t.Fatalf("got %d rows, want 1000000", len(values))
	}
	for i, v := range values {
		if v != int64(i) {
			t.Fatalf("row %d = %d: rows lost, repeated or reordered", i, v)
		}
	}
}

func viaProxy(t *testing.T, extra map[string]string) (*faultProxy, adbc.ConnectionWithContext) {
	t.Helper()
	nearLink(t)
	proxy := newFaultProxy(t, shared)
	options := map[string]string{adbc.OptionKeyURI: proxy.uri()}
	for key, value := range extra {
		options[key] = value
	}
	return proxy, connect(t, openDB(t, shared, options))
}

func fromBatchRequests(proxy *faultProxy) []*http.Request {
	return proxy.requests(func(r *http.Request) bool {
		return isResultFetch(r) && r.URL.Query().Get("from_batch") != ""
	})
}

// A retained result whose streamed download breaks off resumes from the next
// batch (§6.5), and nothing is lost or repeated.
func TestIntegrationResumeStreamedRetainedResult(t *testing.T) {
	proxy, cnxn := viaProxy(t, map[string]string{OptionRetainResult: "true", OptionResultPartitions: "1"})
	proxy.add(&faultRule{match: isPost("/statements"), cutAfter: 5_000_000, times: 1})
	checkBig(t, queryTable(t, cnxn, bigQuery))
	if len(fromBatchRequests(proxy)) == 0 {
		t.Fatal("the download was not resumed with from_batch")
	}
}

func TestIntegrationResumeAsyncResult(t *testing.T) {
	proxy, cnxn := viaProxy(t, map[string]string{OptionAsync: "true", OptionResultPartitions: "1"})
	proxy.add(&faultRule{match: isResultFetch, cutAfter: 5_000_000, times: 2})
	checkBig(t, queryTable(t, cnxn, bigQuery))
	if got := len(fromBatchRequests(proxy)); got != 2 {
		t.Fatalf("%d resumed downloads, want 2", got)
	}
}

// Split results (the default): a retained partition whose download breaks
// off resumes from its next batch, and the result comes back whole, in order.
func TestIntegrationResumeSplitResult(t *testing.T) {
	for name, options := range map[string]map[string]string{
		"streamed": {OptionRetainResult: "true", OptionResultPartitions: "4"},
		"async":    {OptionAsync: "true", OptionResultPartitions: "4"},
	} {
		t.Run(name, func(t *testing.T) {
			proxy, cnxn := viaProxy(t, options)
			// Several batches per partition, so a cut after the first is resumed
			// from a later one.
			proxy.add(&faultRule{match: isResultFetch, cutAfter: 6_000_000, times: 2})
			values := int64s(t, queryTable(t, cnxn, "SELECT i FROM range(20000000) t(i)"), 0)
			if len(values) != 20_000_000 {
				t.Fatalf("got %d rows", len(values))
			}
			for i, v := range values {
				if v != int64(i) {
					t.Fatalf("row %d = %d: rows lost, repeated or reordered", i, v)
				}
			}
			if got := len(fromBatchRequests(proxy)); got != 2 {
				t.Fatalf("%d resumed downloads, want 2", got)
			}
		})
	}
}

// An unretained result cannot be resumed; the error says what would help.
func TestIntegrationInterruptedUnretainedResultFails(t *testing.T) {
	proxy, cnxn := viaProxy(t, nil)
	proxy.add(&faultRule{match: isPost("/statements"), cutAfter: 300_000, times: 1})
	stmt := newStmt(t, cnxn)
	setQuery(t, stmt, bigQuery)
	reader, _, err := stmt.ExecuteQuery(context.Background())
	if err == nil {
		for reader.Next() {
		}
		err = reader.Err()
		reader.Release()
	}
	assertStatus(t, err, adbc.StatusIO, "")
	if !strings.Contains(err.Error(), "did not retain the result") || !strings.Contains(err.Error(), OptionRetainResult) {
		t.Errorf("the error does not explain the cause and the remedy: %v", err)
	}
}

// A submit whose answer is lost is sent again with the same Idempotency-Key,
// and the server does not run it twice (§6.7).
func TestIntegrationLostSubmitAnswerRunsOnce(t *testing.T) {
	proxy, cnxn := viaProxy(t, nil)
	execUpdate(t, cnxn, "CREATE OR REPLACE TABLE once (v INTEGER)")
	proxy.add(&faultRule{match: isPost("/statements"), times: 1})
	if n := execUpdate(t, cnxn, "INSERT INTO once VALUES (1)"); n != 1 {
		t.Fatalf("rows affected %d", n)
	}
	if got := scalarInt(t, cnxn, "SELECT count(*) FROM once"); got != 1 {
		t.Fatalf("the retried INSERT ran %d times", got)
	}
	submits := proxy.requests(isPost("/statements"))
	keys := map[string]int{}
	for _, r := range submits {
		keys[r.Header.Get("Idempotency-Key")]++
	}
	insertKey := submits[1].Header.Get("Idempotency-Key")
	if insertKey == "" || keys[insertKey] != 2 {
		t.Fatalf("the retry did not reuse the Idempotency-Key: %v", keys)
	}
}

// The same holds for a bulk upload kept in memory.
func TestIntegrationLostIngestAnswerRunsOnce(t *testing.T) {
	proxy, cnxn := viaProxy(t, nil)
	execUpdate(t, cnxn, "DROP TABLE IF EXISTS ing_retry")
	proxy.add(&faultRule{match: isPost("/ingest"), times: 1})
	rec := keyValueBatch([]int64{1, 2, 3}, []string{"a", "b", "c"})
	defer rec.Release()
	n, err := ingest(t, cnxn, "ing_retry", adbc.OptionValueIngestModeCreateAppend, rec, nil)
	if err != nil || n != 3 {
		t.Fatalf("ingest: %d rows, %v", n, err)
	}
	if got := scalarInt(t, cnxn, "SELECT count(*) FROM ing_retry"); got != 3 {
		t.Fatalf("the retried upload wrote %d rows, want 3", got)
	}
	if got := len(proxy.requests(isPost("/ingest"))); got != 2 {
		t.Fatalf("%d ingest requests, want 2", got)
	}
}

// A failure while the result streams is the statement's error (§6.6).
func TestIntegrationFailureMidStream(t *testing.T) {
	cnxn := openConn(t)
	stmt := newStmt(t, cnxn)
	setQuery(t, stmt, "SELECT CASE WHEN i < 300000 THEN i ELSE error('boom') END AS v FROM range(1000000) t(i)")
	reader, _, err := stmt.ExecuteQuery(context.Background())
	if err == nil {
		for reader.Next() {
		}
		err = reader.Err()
		reader.Release()
	}
	assertStatus(t, err, adbc.StatusInvalidArgument, "execution_error")
	if !strings.Contains(err.Error(), "boom") {
		t.Errorf("the error lost the server's message: %v", err)
	}
}

// killSession ends a connection's session behind the driver's back, as an
// idle eviction or a server restart would.
func killSession(t *testing.T, cnxn adbc.ConnectionWithContext) string {
	t.Helper()
	id, err := cnxn.(optionConn).GetOption(context.Background(), OptionSessionID)
	if err != nil {
		t.Fatal(err)
	}
	token := rawToken(t)
	req, _ := http.NewRequest(http.MethodDelete, "http://"+shared.host+"/chargewire/v1/sessions/"+id, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusNoContent {
		t.Fatalf("killing session %s: %v %v", id, resp, err)
	}
	resp.Body.Close()
	return id
}

func rawToken(t *testing.T) string {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"grant_type": "password", "username": testUsername, "password": shared.password})
	resp, err := http.Post("http://"+shared.host+"/chargewire/v1/auth/token", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var answer struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil || answer.AccessToken == "" {
		t.Fatalf("token: %v", err)
	}
	return answer.AccessToken
}

func replacements(t *testing.T, cnxn adbc.ConnectionWithContext) string {
	t.Helper()
	n, err := cnxn.(optionConn).GetOption(context.Background(), OptionSessionReplacements)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// A lost session is replaced, with the connection's options, and the
// statement runs in the replacement.
func TestIntegrationLostSessionIsReplaced(t *testing.T) {
	cnxn := openConn(t)
	execUpdate(t, cnxn, "ATTACH IF NOT EXISTS ':memory:' AS replay_cat")
	if err := cnxn.(optionConn).SetOption(context.Background(), adbc.OptionKeyCurrentCatalog, "replay_cat"); err != nil {
		t.Fatal(err)
	}
	old := killSession(t, cnxn)
	if got := scalarInt(t, cnxn, "SELECT 5"); got != 5 {
		t.Fatalf("got %d", got)
	}
	if got := replacements(t, cnxn); got != "1" {
		t.Fatalf("replacements = %s, want 1", got)
	}
	if id, _ := cnxn.(optionConn).GetOption(context.Background(), OptionSessionID); id == old {
		t.Fatal("the session id did not change")
	}
	if got, _ := cnxn.(optionConn).GetOption(context.Background(), adbc.OptionKeyCurrentCatalog); got != "replay_cat" {
		t.Fatalf("the replacement session's catalog is %q: options were not replayed", got)
	}
}

// The replacement opens where the lost session was. Setting the catalog moves
// to its default schema, so a schema set before the catalog is not replayed:
// it used to put the replacement in a schema of that name in the new catalog,
// or, when the new catalog has none, fail every request from then on. A
// refused catalog leaves the session, and what is replayed, where it was.
func TestIntegrationLostSessionIsReplacedWhereItWas(t *testing.T) {
	ctx := context.Background()
	setup := openConn(t)
	execUpdate(t, setup, "ATTACH IF NOT EXISTS ':memory:' AS replay_where; "+
		"CREATE SCHEMA IF NOT EXISTS replay_both; CREATE SCHEMA IF NOT EXISTS replay_where.replay_both; "+
		"CREATE SCHEMA IF NOT EXISTS replay_only_default")
	where := func(t *testing.T, cnxn adbc.ConnectionWithContext) string {
		t.Helper()
		catalog, err := cnxn.(optionConn).GetOption(ctx, adbc.OptionKeyCurrentCatalog)
		if err != nil {
			t.Fatal(err)
		}
		schema, err := cnxn.(optionConn).GetOption(ctx, adbc.OptionKeyCurrentDbSchema)
		if err != nil {
			t.Fatal(err)
		}
		return catalog + "." + schema
	}
	for _, tc := range []struct {
		name            string
		schema, catalog string
		refused         bool
		want            string
	}{
		{"a schema both catalogs have", "replay_both", "replay_where", false, "replay_where.main"},
		{"a schema only the catalog before has", "replay_only_default", "replay_where", false, "replay_where.main"},
		{"a catalog the server refuses", "replay_both", "replay_no_such_catalog", true, "memory.replay_both"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cnxn := openConn(t)
			options := cnxn.(optionConn)
			if err := options.SetOption(ctx, adbc.OptionKeyCurrentDbSchema, tc.schema); err != nil {
				t.Fatal(err)
			}
			err := options.SetOption(ctx, adbc.OptionKeyCurrentCatalog, tc.catalog)
			if tc.refused {
				assertStatus(t, err, adbc.StatusNotFound, "invalid_option_value")
			} else if err != nil {
				t.Fatal(err)
			}
			if got := where(t, cnxn); got != tc.want {
				t.Fatalf("before the loss the session is in %s, want %s", got, tc.want)
			}
			killSession(t, cnxn)
			if got := scalarInt(t, cnxn, "SELECT 5"); got != 5 {
				t.Fatalf("got %d", got)
			}
			if got := replacements(t, cnxn); got != "1" {
				t.Fatalf("replacements = %s, want 1", got)
			}
			if got := where(t, cnxn); got != tc.want {
				t.Fatalf("the replacement session is in %s, the lost one was in %s", got, tc.want)
			}
		})
	}
}

// What did not survive is said, not hidden: a temporary table is gone, and
// the error says the session was replaced.
func TestIntegrationLostSessionTemporaryStateIsReported(t *testing.T) {
	cnxn := openConn(t)
	execUpdate(t, cnxn, "CREATE TEMPORARY TABLE scratch AS SELECT 7 AS v")
	killSession(t, cnxn)
	stmt := newStmt(t, cnxn)
	setQuery(t, stmt, "SELECT v FROM scratch")
	_, _, err := stmt.ExecuteQuery(context.Background())
	assertStatus(t, err, adbc.StatusNotFound, "sql_error")
	if !strings.Contains(err.Error(), "replacement session") {
		t.Errorf("the error does not say the session was replaced: %v", err)
	}
}

// Inside a transaction, nothing runs on a replacement session: that would
// commit half a transaction. The connection is usable afterwards.
func TestIntegrationLostSessionInTransaction(t *testing.T) {
	cnxn := openConn(t)
	execUpdate(t, cnxn, "CREATE OR REPLACE TABLE lost_tx (v INTEGER)")
	if err := cnxn.(optionConn).SetOption(context.Background(), adbc.OptionKeyAutoCommit, adbc.OptionValueDisabled); err != nil {
		t.Fatal(err)
	}
	execUpdate(t, cnxn, "INSERT INTO lost_tx VALUES (1)")
	killSession(t, cnxn)
	stmt := newStmt(t, cnxn)
	setQuery(t, stmt, "INSERT INTO lost_tx VALUES (2)")
	_, err := stmt.ExecuteUpdate(context.Background())
	assertStatus(t, err, adbc.StatusIO, "session_not_found")
	if !strings.Contains(err.Error(), "open transaction") {
		t.Errorf("the error does not say the transaction was lost: %v", err)
	}
	// The replacement runs with autocommit off, like the old session.
	execUpdate(t, cnxn, "INSERT INTO lost_tx VALUES (3)")
	if err := cnxn.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := scalarInt(t, openConn(t), "SELECT sum(v)::BIGINT FROM lost_tx"); got != 3 {
		t.Fatalf("sum = %d, want 3 (only the row inserted after the loss)", got)
	}
}

// Commit of a lost transaction fails rather than pretending.
func TestIntegrationCommitAfterLostSession(t *testing.T) {
	cnxn := openConn(t)
	if err := cnxn.(optionConn).SetOption(context.Background(), adbc.OptionKeyAutoCommit, adbc.OptionValueDisabled); err != nil {
		t.Fatal(err)
	}
	killSession(t, cnxn)
	assertStatus(t, cnxn.Commit(context.Background()), adbc.StatusIO, "session_not_found")
}

func TestIntegrationLostSessionWithoutReconnect(t *testing.T) {
	cnxn := connect(t, openDB(t, shared, map[string]string{OptionSessionReconnect: "false"}))
	killSession(t, cnxn)
	for range 2 {
		stmt := newStmt(t, cnxn)
		setQuery(t, stmt, "SELECT 1")
		_, _, err := stmt.ExecuteQuery(context.Background())
		assertStatus(t, err, adbc.StatusIO, "session_not_found")
		if !strings.Contains(err.Error(), "must be reopened") {
			t.Errorf("error %v", err)
		}
	}
}

// A prepared statement lost with its session is prepared again.
func TestIntegrationPreparedStatementSurvivesLostSession(t *testing.T) {
	cnxn := openConn(t)
	stmt := newStmt(t, cnxn)
	setQuery(t, stmt, "SELECT ? + 1")
	for i := range 2 {
		bindInt32(t, stmt, 41)
		reader, _, err := stmt.ExecuteQuery(context.Background())
		if err != nil {
			t.Fatalf("execution %d: %v", i, err)
		}
		if got := int64s(t, readAll(t, reader), 0); got[0] != 42 {
			t.Fatalf("got %d", got[0])
		}
		if i == 0 {
			killSession(t, cnxn)
		}
	}
}

// Work whose answer was lost together with its session (the server
// restarts right after it) is not done again in the replacement session: the error says
// that it may have run, and the connection goes on.
func TestIntegrationLostAnswerAndSessionRunsOnce(t *testing.T) {
	nearLink(t)
	server := startServer(t, envOr("CHARGEWIRE_ADBC_TEST_SERVER_DATABASE_FLAG", "--database"), filepath.Join(t.TempDir(), "once.duckdb"))
	rec := keyValueBatch([]int64{1}, []string{"a"})
	defer rec.Release()
	for name, tc := range map[string]struct {
		route string
		write func(cnxn adbc.ConnectionWithContext, stmt *statementImpl) error
	}{
		"statement": {"/statements", func(_ adbc.ConnectionWithContext, stmt *statementImpl) error {
			setQuery(t, stmt, "INSERT INTO lost_both VALUES (1, 'a')")
			_, err := stmt.ExecuteUpdate(context.Background())
			return err
		}},
		"prepared statement": {"/execute", func(_ adbc.ConnectionWithContext, stmt *statementImpl) error {
			setQuery(t, stmt, "INSERT INTO lost_both VALUES (?, 'a')")
			bindInt32(t, stmt, 1)
			_, err := stmt.ExecuteUpdate(context.Background())
			return err
		}},
		"ingest": {"/ingest", func(cnxn adbc.ConnectionWithContext, _ *statementImpl) error {
			_, err := ingest(t, cnxn, "lost_both", adbc.OptionValueIngestModeAppend, rec, nil)
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			proxy := newFaultProxy(t, server)
			cnxn := connect(t, openDB(t, server, map[string]string{adbc.OptionKeyURI: proxy.uri()}))
			execUpdate(t, cnxn, "CREATE OR REPLACE TABLE lost_both (k BIGINT, v VARCHAR)")
			stmt := newStmt(t, cnxn)
			proxy.add(&faultRule{match: isPost(tc.route), times: 1, before: func() {
				if err := server.restart(); err != nil {
					t.Errorf("restarting the server: %v", err)
				}
			}})
			err := tc.write(cnxn, stmt)
			assertStatus(t, err, adbc.StatusIO, protocol.CodeSessionNotFound)
			if adbcErr, _ := errors.AsType[adbc.Error](err); string(adbcErr.SqlState[:]) != "08007" {
				t.Errorf("SQLSTATE %q", adbcErr.SqlState)
			}
			if !strings.Contains(err.Error(), "may have run") {
				t.Errorf("the error doesn't say that it may have run: %v", err)
			}
			if got := scalarInt(t, cnxn, "SELECT count(*) FROM lost_both"); got != 1 {
				t.Fatalf("the row is there %d times, want once", got)
			}
		})
	}
}

// A server that restarts while the connection is idle costs nothing: the next
// statement was never sent before, so it runs in the replacement session.
func TestIntegrationRestartWhileIdleIsInvisible(t *testing.T) {
	server := startServer(t, envOr("CHARGEWIRE_ADBC_TEST_SERVER_DATABASE_FLAG", "--database"), filepath.Join(t.TempDir(), "idle.duckdb"))
	cnxn := connect(t, openDB(t, server, nil))
	execUpdate(t, cnxn, "CREATE OR REPLACE TABLE idle_restart (k BIGINT)")
	for i := range 5 {
		if err := server.restart(); err != nil {
			t.Fatal(err)
		}
		execUpdate(t, cnxn, "INSERT INTO idle_restart VALUES (1)")
		if got := scalarInt(t, cnxn, "SELECT count(*) FROM idle_restart"); got != int64(i+1) {
			t.Fatalf("%d rows after restart %d", got, i+1)
		}
	}
}

// A retained result lost with its session cannot be read; the error says so.
func TestIntegrationResultLostWithSession(t *testing.T) {
	cnxn := openConn(t)
	stmt := newStmt(t, cnxn)
	_, partitions, _, err := executePartitions(t, stmt, "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	killSession(t, cnxn)
	_, err = cnxn.ReadPartition(context.Background(), partitions.PartitionIDs[0])
	assertStatus(t, err, adbc.StatusIO, "session_not_found")
}

func executePartitions(t *testing.T, stmt *statementImpl, sql string) (*arrow.Schema, adbc.Partitions, int64, error) {
	t.Helper()
	setQuery(t, stmt, sql)
	return stmt.ExecutePartitions(context.Background())
}

// Partitions can be read on another connection of the same principal, more
// than once while the result is retained.
func TestIntegrationPartitions(t *testing.T) {
	db := openDB(t, shared, map[string]string{OptionResultPartitions: "1"})
	first, second := connect(t, db), connect(t, db)
	schema, partitions, rows, err := executePartitions(t, newStmt(t, first), bigQuery)
	if err != nil {
		t.Fatal(err)
	}
	if partitions.NumPartitions != 1 || schema.NumFields() != 2 || rows != 1_000_000 {
		t.Fatalf("%d partitions, schema %s, %d rows", partitions.NumPartitions, schema, rows)
	}
	for range 2 {
		reader, err := second.ReadPartition(context.Background(), partitions.PartitionIDs[0])
		if err != nil {
			t.Fatal(err)
		}
		checkBig(t, readAll(t, reader))
	}
	// A statement without rows has no partitions, only a count.
	execUpdate(t, first, "CREATE OR REPLACE TABLE part_rows (v INTEGER)")
	_, partitions, rows, err = executePartitions(t, newStmt(t, first), "INSERT INTO part_rows VALUES (1), (2)")
	if err != nil || partitions.NumPartitions != 0 || rows != 2 {
		t.Fatalf("%d partitions, %d rows, %v", partitions.NumPartitions, rows, err)
	}
	_, err = second.ReadPartition(context.Background(), []byte("not a descriptor"))
	assertStatus(t, err, adbc.StatusInvalidArgument, "")
}

// Arrow buffer compression is asked for on every request that returns the
// result (the submit and each partition), used, and transparent (§8.2); auto
// picks lz4_frame on a near link (here: loopback).
func TestIntegrationCompressedResults(t *testing.T) {
	for _, tc := range []struct{ option, want string }{
		{"zstd", "zstd"}, {"lz4_frame", "lz4_frame"}, {"auto", "lz4_frame"}, {"none", ""},
	} {
		for _, async := range []string{"false", "true"} {
			t.Run(tc.option+"/async="+async, func(t *testing.T) {
				proxy, cnxn := viaProxy(t, map[string]string{OptionIPCCompression: tc.option, OptionAsync: async,
					OptionResultPartitions: "4"})
				checkBig(t, queryTable(t, cnxn, bigQuery+" ORDER BY i"))
				carriesResult := func(r *http.Request) bool {
					return isResultFetch(r) || (async == "false" && isPost("/statements")(r))
				}
				asked := proxy.requests(carriesResult)
				answered := proxy.responses(func(r *http.Request) bool { return carriesResult(r) })
				if len(asked) < 2 || len(answered) != len(asked) {
					t.Fatalf("%d result requests, %d answers: want a split result", len(asked), len(answered))
				}
				for _, r := range asked {
					if got := r.Header.Get("Chargewire-IPC-Compression"); got != tc.want {
						t.Errorf("%s %s asked for %q, want %q", r.Method, r.URL, got, tc.want)
					}
				}
				want := tc.want
				if want == "" {
					want = "none"
				}
				arrowAnswers := 0
				for _, resp := range answered {
					if resp.Header.Get("Content-Type") != protocol.MediaTypeArrowStream {
						continue // the async submit's document
					}
					arrowAnswers++
					if got := resp.Header.Get("Chargewire-IPC-Compression"); got != want {
						t.Errorf("%s answered with %q, want %q", resp.Request.URL, got, want)
					}
				}
				if arrowAnswers < 2 {
					t.Fatalf("%d Arrow answers, want every partition's", arrowAnswers)
				}
			})
		}
	}
}

func TestIntegrationQueryTag(t *testing.T) {
	proxy, cnxn := viaProxy(t, map[string]string{OptionQueryTag: `{"job":"nightly"}`})
	scalarInt(t, cnxn, "SELECT 1")
	submits := proxy.requests(isPost("/statements"))
	if len(submits) == 0 || submits[0].Header.Get("Chargewire-Query-Tag") != `{"job":"nightly"}` {
		t.Fatal("the query tag was not sent")
	}
	stmt := newStmt(t, cnxn)
	assertStatus(t, stmt.SetOption(context.Background(), OptionQueryTag, "not json"), adbc.StatusInvalidArgument, "")
}

// A dropped answer to a retryable read is retried: the driver survives a
// flaky network on status polls too.
func TestIntegrationRetriedStatusPoll(t *testing.T) {
	proxy, cnxn := viaProxy(t, map[string]string{OptionAsync: "true"})
	proxy.add(&faultRule{match: func(r *http.Request) bool {
		return r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/statements/") && !strings.HasSuffix(r.URL.Path, "/result")
	}, times: 1})
	if got := scalarInt(t, cnxn, "SELECT count(*) FROM range(300000000)"); got != 300000000 {
		t.Fatalf("got %d", got)
	}
}

// The same error type survives every layer: errors.As finds the server's
// problem document through the ADBC error.
func TestIntegrationErrorDetails(t *testing.T) {
	cnxn := openConn(t)
	stmt := newStmt(t, cnxn)
	setQuery(t, stmt, "SELEC 1")
	_, _, err := stmt.ExecuteQuery(context.Background())
	assertStatus(t, err, adbc.StatusInvalidArgument, "sql_error")
	adbcErr, _ := errors.AsType[adbc.Error](err)
	var code, requestID string
	for _, detail := range adbcErr.Details {
		value, _ := detail.Serialize()
		switch detail.Key() {
		case ErrorDetailCode:
			code = string(value)
		case ErrorDetailRequestID:
			requestID = string(value)
		}
	}
	if code != "sql_error" || !strings.HasPrefix(requestID, "r_") {
		t.Errorf("details: code %q, request id %q", code, requestID)
	}
	if p, ok := errors.AsType[*protocol.Problem](err); !ok || p.Status != http.StatusBadRequest {
		t.Errorf("problem document not reachable: %v", err)
	}
	if !strings.Contains(adbcErr.Msg, "Parser Error") {
		t.Errorf("the server's message was lost: %s", adbcErr.Msg)
	}
}
