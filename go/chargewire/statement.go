// Licensed under the Apache License, Version 2.0.

package chargewire

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/gizmodata/chargewire-adbc/go/v2/internal/protocol"
)

type statementImpl struct {
	driverbase.StatementImplBase

	cnxn  *connectionImpl
	alloc memory.Allocator
	opts  execOptions

	query      string
	prepared   *preparedStatement // created on the server only when needed
	params     *boundData
	ingest     ingestTarget
	bindByName bool

	mu     sync.Mutex
	active *execution // the running statement or open result, for Cancel
	lastID string
}

// preparedStatement is a server-side prepared statement (§7).
type preparedStatement struct {
	ref             protocol.PreparedRef
	sql             string
	parameterSchema *arrow.Schema
	resultKind      string        // protocol.ResultRows or ResultUpdate; "" when only running tells
	resultSchema    *arrow.Schema // nil when the server cannot describe the rows
}

// ingestTarget is where bulk ingest writes; table is empty unless the
// statement is in ingest mode.
type ingestTarget struct {
	table, catalog, schema string
	mode                   string
	temporary              bool
}

// boundData is what Bind or BindStream supplied: parameter rows for a query,
// or rows to ingest.
type boundData struct {
	record arrow.RecordBatch  // Bind: used by every execution
	stream array.RecordReader // BindStream: read by the next execution
}

func (b *boundData) release() {
	if b.record != nil {
		b.record.Release()
	}
	if b.stream != nil {
		b.stream.Release()
	}
}

// boundRows returns a reader over the bound data, which the caller releases.
// A bound record serves every execution; a bound stream is read once, so the
// statement is unbound after it.
func (st *statementImpl) boundRows() (array.RecordReader, error) {
	if st.params.record != nil {
		return array.NewRecordReader(st.params.record.Schema(), []arrow.RecordBatch{st.params.record})
	}
	stream := st.params.stream
	st.params = nil
	return stream, nil
}

// execution is one statement while it runs and while its result is open.
type execution struct {
	sub       *protocol.Submission
	cancel    context.CancelFunc
	cancelled atomic.Bool // the application cancelled it
	reading   atomic.Bool // its result is being read
	finished  sync.Once   // releases its place in the connection's running count

	mu    sync.Mutex
	ref   protocol.StatementRef
	known bool
}

func (e *execution) setRef(ref protocol.StatementRef) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ref, e.known = ref, ref.StatementID != ""
}

// finish takes the execution out of the connection's running count.
func (e *execution) finish(c *connectionImpl) {
	e.finished.Do(func() { c.running.Add(-1) })
}

func (e *execution) statementRef() (protocol.StatementRef, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ref, e.known
}

func newStatement(c *connectionImpl) *statementImpl {
	return &statementImpl{
		StatementImplBase: driverbase.NewStatementImplBase(&c.ConnectionImplBase, c.ErrorHelper),
		cnxn:              c,
		alloc:             c.Alloc,
		opts:              c.defaults,
		ingest:            ingestTarget{mode: "create"},
	}
}

func (st *statementImpl) session() *protocol.Session { return st.cnxn.session }

// remoteLocations reports whether the driver asks for partitions held by
// other servers (capability result_locations, §6.2).
func (st *statementImpl) remoteLocations() bool {
	return st.cnxn.discovery.Has(protocol.CapabilityResultLocations)
}

// codec is the Arrow buffer compression this statement uses (§8.2), or "".
func (st *statementImpl) codec() string {
	return ipcCodec(st.opts.compression, st.cnxn.discovery)
}

func (st *statementImpl) SetOption(ctx context.Context, key, value string) error {
	key = st.cnxn.db.host.CurrentOptionKey(key)
	if handled, err := st.opts.set(key, value); handled {
		return err
	}
	switch key {
	case adbc.OptionKeyIngestTargetTable:
		st.dropPrepared()
		st.query = ""
		st.ingest.table = value
	case adbc.OptionKeyIngestMode:
		switch value {
		case adbc.OptionValueIngestModeCreate:
			st.ingest.mode = "create"
		case adbc.OptionValueIngestModeAppend:
			st.ingest.mode = "append"
		case adbc.OptionValueIngestModeReplace:
			st.ingest.mode = "replace"
		case adbc.OptionValueIngestModeCreateAppend:
			st.ingest.mode = "create_append"
		default:
			return invalidOption(key, value, "an adbc.ingest.mode.* value")
		}
	case adbc.OptionValueIngestTargetCatalog:
		st.ingest.catalog = value
	case adbc.OptionValueIngestTargetDBSchema:
		st.ingest.schema = value
	case adbc.OptionValueIngestTemporary:
		b, err := parseBool(key, value)
		if err != nil {
			return err
		}
		st.ingest.temporary = b
	case optionBindByName:
		b, err := parseBool(key, value)
		if err != nil {
			return err
		}
		st.bindByName = b
	case OptionStatementID:
		return st.ErrorHelper.InvalidArgument("option %s is read-only", key)
	case adbc.OptionKeyIncremental:
		return st.ErrorHelper.NotImplemented("incremental execution is not supported")
	default:
		return st.StatementImplBase.SetOption(ctx, key, value)
	}
	return nil
}

func (st *statementImpl) GetOption(ctx context.Context, key string) (string, error) {
	key = st.cnxn.db.host.CurrentOptionKey(key)
	if value, ok := st.opts.get(key); ok {
		return value, nil
	}
	switch key {
	case OptionStatementID:
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.lastID, nil
	case adbc.OptionKeyIngestTargetTable:
		return st.ingest.table, nil
	case adbc.OptionValueIngestTargetCatalog:
		return st.ingest.catalog, nil
	case adbc.OptionValueIngestTargetDBSchema:
		return st.ingest.schema, nil
	case optionBindByName:
		return fmt.Sprint(st.bindByName), nil
	}
	return st.StatementImplBase.GetOption(ctx, key)
}

// SetSqlQuery sets the query. Parameters bound for an earlier query are
// dropped: they belong to it.
func (st *statementImpl) SetSqlQuery(ctx context.Context, query string) error {
	if st.prepared != nil && st.prepared.sql != query {
		st.dropPrepared()
	}
	st.unbind()
	st.query = query
	st.ingest.table = ""
	return nil
}

func (st *statementImpl) SetSubstraitPlan(ctx context.Context, plan []byte) error {
	return st.ErrorHelper.NotImplemented("Chargewire takes SQL, not Substrait plans")
}

func (st *statementImpl) Bind(ctx context.Context, values arrow.RecordBatch) error {
	st.unbind()
	if values != nil {
		values.Retain()
		st.params = &boundData{record: values}
	}
	return nil
}

func (st *statementImpl) BindStream(ctx context.Context, stream array.RecordReader) error {
	st.unbind()
	if stream != nil {
		stream.Retain()
		st.params = &boundData{stream: stream}
	}
	return nil
}

func (st *statementImpl) unbind() {
	if st.params != nil {
		st.params.release()
		st.params = nil
	}
}

// Prepare marks the query as prepared. The server-side prepared statement is
// created only when it is needed (to bind parameters, or to describe them),
// which spares a plain query run through a DB-API cursor, which prepares
// every query, two extra round trips.
func (st *statementImpl) Prepare(ctx context.Context) error {
	if st.query == "" {
		return st.ErrorHelper.InvalidState("Prepare needs a query (SetSqlQuery)")
	}
	return nil
}

func (st *statementImpl) GetParameterSchema(ctx context.Context) (*arrow.Schema, error) {
	prepared, err := st.ensurePrepared(ctx)
	if err != nil {
		return nil, err
	}
	return prepared.parameterSchema, nil
}

// ExecuteSchema returns the result schema without running the query, as the
// server reported it when preparing (§7.1): a statement without rows has the
// empty schema.
func (st *statementImpl) ExecuteSchema(ctx context.Context) (*arrow.Schema, error) {
	prepared, err := st.ensurePrepared(ctx)
	if err != nil {
		return nil, err
	}
	switch {
	case prepared.resultKind == protocol.ResultUpdate:
		return arrow.NewSchema(nil, nil), nil
	case prepared.resultSchema != nil:
		return prepared.resultSchema, nil
	}
	return nil, st.ErrorHelper.NotImplemented("the server can tell this statement's result only by running it")
}

// ensurePrepared creates the server-side prepared statement for the query.
func (st *statementImpl) ensurePrepared(ctx context.Context) (*preparedStatement, error) {
	if st.query == "" {
		return nil, st.ErrorHelper.InvalidState("no query set (SetSqlQuery)")
	}
	if st.prepared != nil && st.prepared.sql == st.query && st.prepared.ref.SessionID == st.session().ID() {
		return st.prepared, nil
	}
	st.dropPrepared()
	if err := st.cnxn.requireCapability(protocol.CapabilityPreparedStatements, "binding parameters"); err != nil {
		return nil, err
	}
	doc, ref, err := st.session().Prepare(ctx, st.query)
	if err != nil {
		return nil, wrapError(err, "Prepare")
	}
	prepared := &preparedStatement{ref: ref, sql: st.query}
	if doc.ResultKind != nil {
		prepared.resultKind = *doc.ResultKind
	}
	if prepared.parameterSchema, err = decodeSchema(doc.ParameterSchema, st.alloc); err != nil {
		return nil, wrapError(err, "Prepare")
	}
	if doc.ResultSchema != nil {
		if prepared.resultSchema, err = decodeSchema(*doc.ResultSchema, st.alloc); err != nil {
			return nil, wrapError(err, "Prepare")
		}
	}
	st.prepared = prepared
	return prepared, nil
}

// dropPrepared deletes the server-side prepared statement, off the caller's
// path.
func (st *statementImpl) dropPrepared() {
	if st.prepared == nil {
		return
	}
	ref, session := st.prepared.ref, st.session()
	st.prepared = nil
	st.cnxn.janitor.submit("close prepared statement", func(ctx context.Context) error {
		return session.ClosePrepared(ctx, ref)
	})
}

// newSubmission builds the request that runs the query: a submit, or, with
// bound parameters, an execute of the prepared statement whose Arrow body
// holds one parameter row per execution (§7.2).
func (st *statementImpl) newSubmission(ctx context.Context, arrowResult bool) (*protocol.Submission, *upload, error) {
	if st.ingest.table != "" {
		return nil, nil, st.ErrorHelper.InvalidState("the statement is set up for bulk ingest, which runs with ExecuteUpdate")
	}
	if st.query == "" {
		return nil, nil, st.ErrorHelper.InvalidState("no query set (SetSqlQuery)")
	}
	sub := &protocol.Submission{
		SQL: st.query, Arrow: arrowResult, Wait: longPoll, Retain: st.opts.retain, Timeout: st.opts.timeout,
		QueryTag: st.opts.queryTag, Compression: st.codec(), StateRestored: sessionStateRestored(ctx),
	}
	if st.opts.partitions > 1 && st.cnxn.discovery.Has(protocol.CapabilityResultPartitions) {
		sub.Partitions, sub.AnyOrder = st.opts.partitions, st.opts.anyOrder
	}
	// The driver reads partitions from other servers, so it says so where the
	// server can place them there (§6.2); elsewhere it must not.
	sub.RemoteLocations = st.remoteLocations()
	if st.params == nil {
		body, err := protocol.SubmitDocument(st.query, nil)
		if err != nil {
			return nil, nil, err
		}
		sub.Body = body
		return sub, nil, nil
	}
	prepared, err := st.ensurePrepared(ctx)
	if err != nil {
		return nil, nil, err
	}
	rows, err := st.boundRows()
	if err != nil {
		return nil, nil, err
	}
	up, err := encodeUpload(rows, st.alloc, st.codec())
	if err != nil {
		rows.Release()
		return nil, nil, wrapError(err, "encoding the parameters")
	}
	up.release = rows.Release
	sub.Prepared = &prepared.ref
	sub.Body = up.body
	return sub, up, nil
}

// begin registers a new execution so that Cancel can reach it.
func (st *statementImpl) begin(ctx context.Context, sub *protocol.Submission) (context.Context, *execution) {
	execCtx, cancel := context.WithCancel(ctx)
	exec := &execution{sub: sub, cancel: cancel}
	st.cnxn.running.Add(1)
	st.mu.Lock()
	st.active = exec
	st.mu.Unlock()
	return execCtx, exec
}

// end deregisters an execution.
func (st *statementImpl) end(exec *execution) {
	st.mu.Lock()
	if st.active == exec {
		st.active = nil
	}
	if ref, ok := exec.statementRef(); ok {
		st.lastID = ref.StatementID
	}
	st.mu.Unlock()
	exec.cancel()
	exec.finish(st.cnxn)
}

// submit sends a submission. A prepared statement lost with its session (or
// dropped by the server) is prepared again and the execution retried once,
// when that is safe: outside a transaction and with the body in memory.
func (st *statementImpl) submit(ctx context.Context, sub *protocol.Submission, up *upload) (*http.Response, error) {
	st.refreshTransaction(ctx, 1)
	resp, err := st.session().Submit(ctx, sub)
	if sub.Prepared != nil && sub.Body.Replayable() && !st.session().MayHaveTransaction() && preparedGone(err) {
		st.prepared = nil
		prepared, prepErr := st.ensurePrepared(ctx)
		if prepErr != nil {
			err = errors.Join(err, prepErr)
		} else {
			sub.Prepared = &prepared.ref
			resp, err = st.session().Submit(ctx, sub)
		}
	}
	if up != nil {
		err = up.finish(err)
	}
	return resp, err
}

// preparedGone reports an execute refused because its prepared statement no
// longer exists on the server, and running it again is safe: never after the
// session was lost with a transaction that was, or may have been, open (its
// work was rolled back; this execution would commit on its own), nor after SQL
// changed the lost session's state (USE, SET, ...), which the replacement
// doesn't have. Nor when an earlier attempt of the execution got no answer: it
// may have run.
func preparedGone(err error) bool {
	if protocol.MayHaveRun(err) {
		return false
	}
	if lost, ok := errors.AsType[*protocol.SessionLostError](err); ok {
		return lost.NewID != "" && !lost.Transaction && !lost.State
	}
	return protocol.HasCode(err, protocol.CodePreparedNotFound)
}

// refreshTransaction asks the server whether a transaction is open, when a
// statement that could have ended one ran since the driver last knew
// (protocol.Session.RefreshTransaction), so that a session lost later is
// replaced and the statement run again only when no transaction was open.
// It asks only when the connection runs no statement but own: the session
// document shows a statement's effect once that statement has ended (§5.2).
func (st *statementImpl) refreshTransaction(ctx context.Context, own int32) {
	session := st.session()
	if session.TransactionUnconfirmed() && st.cnxn.running.Load() <= own {
		session.RefreshTransaction(ctx)
	}
}

// fail ends an execution that went wrong and returns its error. When the
// caller's context ended, the statement it was waiting for is stopped on the
// server too.
func (st *statementImpl) fail(exec *execution, err error, op string) error {
	if p, ok := errors.AsType[*protocol.Problem](err); ok && p.StatementID != "" && exec.sub != nil {
		// The error response names the statement it ended (§6.1): it exists
		// on the server and is freed like any other.
		if _, known := exec.statementRef(); !known {
			exec.setRef(protocol.StatementRef{SessionID: exec.sub.SessionID(), StatementID: p.StatementID})
		}
	}
	if !exec.cancelled.Load() && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		_ = st.stopOnServer(ctx, exec)
		cancel()
	}
	st.end(exec)
	st.free(exec)
	if exec.cancelled.Load() {
		return adbc.Error{Code: adbc.StatusCancelled, Msg: fmt.Sprintf("[%s] %s: the statement was cancelled", driverName, op)}
	}
	return wrapError(err, op)
}

// free tells the server the driver is done with the statement (§6.8), off the
// caller's path: its result is freed, a query still running is cancelled, and
// a write still running finishes with its rows discarded.
func (st *statementImpl) free(exec *execution) {
	ref, known := exec.statementRef()
	if !known {
		return
	}
	session := st.session()
	st.cnxn.janitor.submit("free statement", func(ctx context.Context) error {
		return session.DeleteStatement(ctx, ref)
	})
}

// stopOnServer cancels the statement on the server (§6.8). Without its id
// (its answer has not arrived) it cancels the session's work when this is the
// connection's only statement running; otherwise, or when the server has no
// session cancel, it learns the id by sending the same request again with its
// Idempotency-Key, which does not run it twice (§6.7). A request that never
// reached the server in full needs nothing.
func (st *statementImpl) stopOnServer(ctx context.Context, exec *execution) error {
	ref, known := exec.statementRef()
	if !known {
		if exec.sub == nil || !exec.sub.Sent() {
			return nil
		}
		if st.cnxn.running.Load() == 1 {
			_, err := st.session().CancelAll(ctx)
			if !unsupported(err) {
				return wrapError(err, "Cancel")
			}
		}
		var err error
		if ref, err = st.session().Recall(ctx, exec.sub); err != nil {
			if errors.Is(err, protocol.ErrNotReplayable) {
				return nil
			}
			return wrapError(err, "Cancel")
		}
		exec.setRef(ref)
	}
	err := st.session().Cancel(ctx, ref)
	if protocol.HasCode(err, protocol.CodeStatementNotFound) {
		return nil // already ended and freed: nothing left to stop
	}
	return wrapError(err, "Cancel")
}

// unsupported reports a server without the endpoint that was called: its
// codes for that, or the statuses with no problem document (a proxy's answer).
func unsupported(err error) bool {
	return protocol.HasCode(err, protocol.CodeNotFound) || protocol.HasCode(err, protocol.CodeMethodNotAllowed) ||
		protocol.HasCode(err, protocol.CodeNotImplemented) ||
		(protocol.HasCode(err, protocol.CodeClientHTTPError) &&
			protocol.HasStatus(err, http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented))
}

// abandonActive ends what a new execution or Close invalidates: a statement
// still running is stopped on the server; an open result is freed, as when
// it is released unread.
func (st *statementImpl) abandonActive() {
	st.mu.Lock()
	exec := st.active
	st.active = nil
	st.mu.Unlock()
	if exec == nil {
		return
	}
	exec.cancelled.Store(true)
	if !exec.reading.Load() {
		ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		_ = st.stopOnServer(ctx, exec)
		cancel()
	}
	exec.cancel()
	st.free(exec)
	exec.finish(st.cnxn)
}

// Cancel stops the running statement on the server and stops waiting for it.
func (st *statementImpl) Cancel(ctx context.Context) error {
	st.mu.Lock()
	exec := st.active
	st.mu.Unlock()
	if exec == nil {
		return st.ErrorHelper.InvalidState("no statement is running")
	}
	exec.cancelled.Store(true)
	defer exec.cancel()
	return st.stopOnServer(ctx, exec)
}

func (st *statementImpl) Close(ctx context.Context) error {
	st.abandonActive()
	st.dropPrepared()
	st.unbind()
	return nil
}

func isArrow(resp *http.Response) bool {
	return strings.HasPrefix(resp.Header.Get("Content-Type"), protocol.MediaTypeArrowStream)
}

// ExecuteQuery runs the query and returns its rows. By default the rows
// stream in the response to the submit (one round trip); with the async
// option the statement is submitted, awaited, and its retained result read.
func (st *statementImpl) ExecuteQuery(ctx context.Context) (rdr array.RecordReader, affected int64, err error) {
	ctx, span := st.StartSpan(ctx, "Statement.ExecuteQuery")
	defer driverbase.EndSpanWithError(span, &err)
	st.abandonActive()

	if st.opts.async {
		retain := true
		if st.opts.retain != nil {
			retain = *st.opts.retain
		}
		execCtx, exec, doc, err := st.runToCompletion(ctx, &retain, "ExecuteQuery")
		if err != nil {
			return nil, -1, err
		}
		return st.queryResult(execCtx, exec, doc)
	}

	sub, up, err := st.newSubmission(ctx, true)
	if err != nil {
		return nil, -1, err
	}
	execCtx, exec := st.begin(ctx, sub)
	resp, err := st.submit(execCtx, sub, up)
	if err != nil {
		return nil, -1, st.fail(exec, err, "ExecuteQuery")
	}
	if !isArrow(resp) {
		// A statement without rows answers with its document (§6.1).
		doc, err := st.awaitDocument(execCtx, exec, sub, resp)
		if err != nil {
			return nil, -1, st.fail(exec, err, "ExecuteQuery")
		}
		return st.queryResult(execCtx, exec, doc)
	}
	exec.setRef(protocol.StatementRef{SessionID: sub.SessionID(), StatementID: resp.Header.Get("Chargewire-Statement-Id")})
	k, order, err := splitHeaders(resp)
	if err != nil {
		resp.Body.Close()
		return nil, -1, st.fail(exec, err, "ExecuteQuery")
	}
	if k > 1 {
		// A split result (§6.10): this body is partition 0; the others are read
		// at once, each over its own connection.
		parts := make([]resultPart, k)
		for i := range parts {
			parts[i] = resultPart{index: i}
		}
		if sub.RemoteLocations {
			// Partitions 1 to k-1 may be on other servers: their locations
			// are in the statement document (§6.2).
			ref, _ := exec.statementRef()
			if parts, err = st.streamedPartLocations(execCtx, ref, k); err != nil {
				resp.Body.Close()
				return nil, -1, st.fail(exec, err, "ExecuteQuery")
			}
		}
		reader, err := newPartitionedReader(st.readerConfig(execCtx, exec, parts), order, resp.Body)
		if err != nil {
			return nil, -1, err
		}
		return reader, -1, nil
	}
	reader, err := newResultReader(st.readerConfig(execCtx, exec, []resultPart{{index: 0}}), resp.Body)
	if err != nil {
		return nil, -1, err
	}
	return reader, -1, nil
}

// maxLocationPolls bounds the status reads that wait for a streamed split
// result's document to list its partitions.
const maxLocationPolls = 20

// streamedPartLocations reads where the k partitions of a streamed split
// result are, from the statement document (§6.2). The server has split the
// result by the time it answers with the split headers, so the document lists
// all k partitions, possibly after a short wait.
func (st *statementImpl) streamedPartLocations(ctx context.Context, ref protocol.StatementRef, k int) ([]resultPart, error) {
	var wait time.Duration
	for range maxLocationPolls {
		doc, err := st.session().Status(ctx, ref, wait)
		if err != nil {
			return nil, err
		}
		if doc.Failed() {
			return nil, statementError(doc)
		}
		if doc.Result != nil && len(doc.Result.Partitions) >= k {
			if len(doc.Result.Partitions) != k {
				return nil, protocol.ProtocolError("the result's Chargewire-Result-Partitions is %d, but its document lists %d partitions",
					k, len(doc.Result.Partitions))
			}
			parts, err := resultParts(doc.Result, true, st.cnxn.client.BaseURL())
			if err != nil {
				return nil, err
			}
			for i, part := range parts {
				if part.index != i {
					return nil, protocol.ProtocolError("the result's partitions are not numbered 0 to %d", k-1)
				}
			}
			parts[0].location = nil // partition 0 is the streamed answer itself
			return parts, nil
		}
		if doc.State.Terminal() {
			break
		}
		wait = time.Second
	}
	return nil, protocol.ProtocolError("statement %s's result is split into %d partitions, but its document does not list them", ref.StatementID, k)
}

// awaitDocument reads a statement document from resp and waits for the
// statement to finish.
func (st *statementImpl) awaitDocument(ctx context.Context, exec *execution, sub *protocol.Submission, resp *http.Response) (*protocol.StatementDocument, error) {
	doc, err := protocol.DecodeStatementDocument(resp)
	if err != nil {
		return nil, err
	}
	ref := protocol.StatementRef{SessionID: sub.SessionID(), StatementID: doc.StatementID}
	exec.setRef(ref)
	return st.session().WaitDone(ctx, ref, doc, longPoll)
}

// runToCompletion submits the query asynchronously and waits until it ends
// (§6.1, §6.3).
func (st *statementImpl) runToCompletion(ctx context.Context, retain *bool, op string) (context.Context, *execution, *protocol.StatementDocument, error) {
	sub, up, err := st.newSubmission(ctx, false)
	if err != nil {
		return nil, nil, nil, err
	}
	sub.RespondAsync = true
	sub.Retain = retain
	execCtx, exec := st.begin(ctx, sub)
	resp, err := st.submit(execCtx, sub, up)
	if err != nil {
		return nil, nil, nil, st.fail(exec, err, op)
	}
	doc, err := st.awaitDocument(execCtx, exec, sub, resp)
	if err != nil {
		return nil, nil, nil, st.fail(exec, err, op)
	}
	return execCtx, exec, doc, nil
}

// queryResult turns a finished statement into ExecuteQuery's answer.
func (st *statementImpl) queryResult(ctx context.Context, exec *execution, doc *protocol.StatementDocument) (array.RecordReader, int64, error) {
	if err := st.checkSucceeded(exec, doc, "ExecuteQuery"); err != nil {
		return nil, -1, err
	}
	if doc.Result.Kind != protocol.ResultRows {
		st.end(exec)
		st.free(exec)
		// ctx is the execution's, which ending it cancelled.
		refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
		st.refreshTransaction(refreshCtx, 0)
		cancel()
		reader, err := array.NewRecordReader(arrow.NewSchema(nil, nil), nil)
		return reader, rowsAffected(doc.Result), err
	}
	parts, err := resultParts(doc.Result, st.remoteLocations(), st.cnxn.client.BaseURL())
	if err != nil {
		return nil, -1, st.fail(exec, err, "ExecuteQuery")
	}
	if len(parts) > 1 {
		// A split result is read all at once, every partition over its own
		// connection, on this server or another (§6.10, §6.2). Its order
		// must be stated, never guessed.
		order := doc.Result.PartitionOrder
		if !knownPartitionOrder(order) {
			return nil, -1, st.fail(exec, protocol.ProtocolError("statement %s's result has %d partitions, but its "+
				"partition_order is %q, not %q or %q", doc.StatementID, len(parts), order,
				protocol.PartitionOrderInterleaved, protocol.PartitionOrderAny), "ExecuteQuery")
		}
		reader, err := newPartitionedReader(st.readerConfig(ctx, exec, parts), order, nil)
		if err != nil {
			return nil, -1, err
		}
		return reader, partitionRows(doc.Result), nil
	}
	reader, err := newResultReader(st.readerConfig(ctx, exec, parts), nil)
	if err != nil {
		return nil, -1, err
	}
	return reader, partitionRows(doc.Result), nil
}

// checkSucceeded turns a failed or cancelled statement into its error.
func (st *statementImpl) checkSucceeded(exec *execution, doc *protocol.StatementDocument, op string) error {
	switch {
	case doc.State == protocol.StateSucceeded && doc.Result != nil:
		return nil
	case doc.State == protocol.StateSucceeded:
		return st.fail(exec, fmt.Errorf("statement %s succeeded without a result", doc.StatementID), op)
	}
	return st.fail(exec, statementError(doc), op)
}

// readerConfig sets up a result reader for an execution: when the result
// ends, the execution ends and the statement is freed on the server. Freeing
// an abandoned result cancels a query and lets a write finish (§6.8).
func (st *statementImpl) readerConfig(ctx context.Context, exec *execution, parts []resultPart) resultReaderConfig {
	exec.reading.Store(true)
	ref, _ := exec.statementRef()
	return resultReaderConfig{
		ctx: ctx, alloc: st.alloc, session: st.session(), ref: ref, parts: parts, codec: st.codec(),
		cancelled: exec.cancelled.Load,
		onEnd: func(bool) {
			st.end(exec)
			st.free(exec)
		},
	}
}

func rowsAffected(result *protocol.Result) int64 {
	if result.RowsAffected == nil {
		return -1
	}
	return *result.RowsAffected
}

// partitionRows is the row count of a result whose partitions all know
// theirs, else -1.
func partitionRows(result *protocol.Result) int64 {
	total := int64(0)
	for _, partition := range result.Partitions {
		if partition.Rows == nil {
			return -1
		}
		total += *partition.Rows
	}
	return total
}

// ExecuteUpdate runs a statement without reading rows and returns the rows it
// affected, or bulk-ingests the bound data.
func (st *statementImpl) ExecuteUpdate(ctx context.Context) (affected int64, err error) {
	ctx, span := st.StartSpan(ctx, "Statement.ExecuteUpdate")
	defer driverbase.EndSpanWithError(span, &err)
	st.abandonActive()
	if st.ingest.table != "" {
		return st.executeIngest(ctx)
	}

	sub, up, err := st.newSubmission(ctx, false)
	if err != nil {
		return -1, err
	}
	execCtx, exec := st.begin(ctx, sub)
	resp, err := st.submit(execCtx, sub, up)
	if err != nil {
		return -1, st.fail(exec, err, "ExecuteUpdate")
	}
	doc, err := st.awaitDocument(execCtx, exec, sub, resp)
	if err != nil {
		return -1, st.fail(exec, err, "ExecuteUpdate")
	}
	if err := st.checkSucceeded(exec, doc, "ExecuteUpdate"); err != nil {
		return -1, err
	}
	st.end(exec)
	st.free(exec)
	st.refreshTransaction(ctx, 0)
	if doc.Result.Kind != protocol.ResultUpdate {
		return -1, nil
	}
	return rowsAffected(doc.Result), nil
}

// executeIngest uploads the bound rows into the target table (§8).
func (st *statementImpl) executeIngest(ctx context.Context) (n int64, err error) {
	if err := st.cnxn.requireCapability(protocol.CapabilityIngest, "bulk ingest"); err != nil {
		return -1, err
	}
	if st.params == nil {
		return -1, st.ErrorHelper.InvalidState("bulk ingest needs data: Bind or BindStream the rows")
	}
	rows, err := st.boundRows()
	if err != nil {
		return -1, err
	}
	defer rows.Release()
	data := rows.Schema()
	defer func() {
		if err != nil {
			err = st.ingestError(ctx, err, data)
		}
	}()
	ir := protocol.IngestRequest{
		Table: st.ingest.table, Catalog: st.ingest.catalog, Schema: st.ingest.schema,
		Mode: st.ingest.mode, Temporary: st.ingest.temporary, QueryTag: st.opts.queryTag,
	}
	// An upload of more than one slice goes in parts on a server that takes
	// them (§8.3), about one part per two slices up to the most parts allowed;
	// otherwise, or with ingest parts = 1, as one stream (§8.1).
	ahead := &lookahead{source: rows}
	parts := 1
	if most := ingestParts(st.opts.ingestParts, st.cnxn.discovery); most > 1 &&
		st.cnxn.discovery.Has(protocol.CapabilityPartitionedIngest) {
		// Enough rows to give every part two slices, or the whole upload.
		if ahead, err = readAheadRows(rows, int64(2*most*uploadSliceRows)); err != nil {
			for _, batch := range ahead.ahead {
				batch.Release()
			}
			return -1, wrapError(err, "reading the rows to ingest")
		}
		parts = most
		if ahead.done {
			slices := int((ahead.rows() + uploadSliceRows - 1) / uploadSliceRows)
			parts = min(most, (slices+1)/2)
		}
	}
	shared := &sharedBatches{schema: rows.Schema(), l: ahead}
	defer shared.release()
	if parts > 1 {
		return st.ingestInParts(ctx, ir, shared, parts)
	}
	single := newPartReader(shared)
	defer single.Release()
	up, err := encodeUpload(single, st.alloc, st.codec())
	if err != nil {
		return -1, wrapError(err, "encoding the rows to ingest")
	}
	ir.Body = up.body
	n, err = st.session().Ingest(ctx, ir)
	if err := up.finish(err); err != nil {
		return -1, wrapError(err, "bulk ingest into "+st.ingest.table)
	}
	return n, nil
}

// ingestError gives err, a failed append (or create_append), the status
// ALREADY_EXISTS when the data has a column the existing table doesn't: ADBC's
// status for a table that exists with another schema. The server refuses such
// an append as a SQL error (INVALID_ARGUMENT), as it does a value that doesn't
// convert, which stays the data's error. Whether a column is missing is asked
// (the table's schema), never read from the server's message, and only after
// a failure. DuckDB binds the data's columns to the table's by name, case
// insensitively; a table may have columns the data doesn't (they take their
// defaults).
func (st *statementImpl) ingestError(ctx context.Context, err error, data *arrow.Schema) error {
	if errorStatus(err) != adbc.StatusInvalidArgument || data == nil ||
		(st.ingest.mode != "append" && st.ingest.mode != "create_append") {
		return err
	}
	var catalog, schema *string
	if st.ingest.catalog != "" {
		catalog = &st.ingest.catalog
	}
	if st.ingest.schema != "" {
		schema = &st.ingest.schema
	}
	if st.ingest.temporary {
		// DuckDB keeps temporary tables in the temp catalog's main schema.
		catalog, schema = new("temp"), new("main")
	}
	table, terr := st.cnxn.GetTableSchema(ctx, catalog, schema, st.ingest.table)
	if terr != nil {
		return err
	}
	for _, field := range data.Fields() {
		if !slices.ContainsFunc(table.Fields(), func(column arrow.Field) bool {
			return strings.EqualFold(column.Name, field.Name)
		}) {
			return withStatus(err, adbc.StatusAlreadyExists)
		}
	}
	return err
}

// ExecutePartitions runs the query and returns its partitions without reading
// them; ReadPartition reads one, on any connection of the same principal,
// while the result is retained.
func (st *statementImpl) ExecutePartitions(ctx context.Context) (schema *arrow.Schema, partitions adbc.Partitions, affected int64, err error) {
	ctx, span := st.StartSpan(ctx, "Statement.ExecutePartitions")
	defer driverbase.EndSpanWithError(span, &err)
	st.abandonActive()
	retain := true
	_, exec, doc, err := st.runToCompletion(ctx, &retain, "ExecutePartitions")
	if err != nil {
		return nil, adbc.Partitions{}, -1, err
	}
	if err := st.checkSucceeded(exec, doc, "ExecutePartitions"); err != nil {
		return nil, adbc.Partitions{}, -1, err
	}
	// The result must outlive the statement: partitions are read later.
	st.end(exec)
	if doc.Result.Kind != protocol.ResultRows {
		st.free(exec)
		return arrow.NewSchema(nil, nil), adbc.Partitions{}, rowsAffected(doc.Result), nil
	}
	schemaBytes, err := doc.Result.SchemaBytes()
	if err != nil {
		return nil, adbc.Partitions{}, -1, wrapError(err, "ExecutePartitions")
	}
	if schema, err = readSchema(schemaBytes, st.alloc); err != nil {
		return nil, adbc.Partitions{}, -1, wrapError(err, "ExecutePartitions")
	}
	if _, err := resultParts(doc.Result, st.remoteLocations(), st.cnxn.client.BaseURL()); err != nil {
		st.free(exec)
		return nil, adbc.Partitions{}, -1, wrapError(err, "ExecutePartitions")
	}
	ref, _ := exec.statementRef()
	for _, partition := range doc.Result.Partitions {
		descriptor, err := encodePartition(ref, partition)
		if err != nil {
			return nil, adbc.Partitions{}, -1, wrapError(err, "ExecutePartitions")
		}
		partitions.PartitionIDs = append(partitions.PartitionIDs, descriptor)
	}
	partitions.NumPartitions = uint64(len(partitions.PartitionIDs))
	return schema, partitions, partitionRows(doc.Result), nil
}
