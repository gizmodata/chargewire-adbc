<p align="center">
  <a href="https://github.com/gizmodata/chargewire">
    <img src="docs/assets/chargewire-adbc-banner.svg" alt="Chargewire ADBC: one native driver for every ADBC language. By GizmoData." width="100%">
  </a>
</p>

<p align="center">
  <a href="https://arrow.apache.org/adbc/"><img src="https://img.shields.io/badge/ADBC-1.12-f15a24.svg" alt="ADBC 1.12"></a>
  <a href="https://github.com/gizmodata/chargewire-adbc/blob/main/validation/README.md"><img src="https://img.shields.io/badge/ADBC-conformance%20suite%20passing-2ea44f.svg" alt="ADBC conformance suite passing"></a>
  <a href="https://adbc-drivers.org/building-drivers/style-guide.html"><img src="https://img.shields.io/badge/ADBC%20style%20guide-conforms-2ea44f.svg" alt="Follows the ADBC driver style guide"></a>
  <a href="https://github.com/gizmodata/chargewire"><img src="https://img.shields.io/badge/protocol-Chargewire-31a8db.svg" alt="Chargewire protocol"></a>
  <img src="https://img.shields.io/badge/core-Go-00ADD8.svg?logo=go&logoColor=white" alt="Go core">
  <img src="https://img.shields.io/badge/bindings-Python-3776AB.svg?logo=python&logoColor=white" alt="Python bindings">
  <img src="https://img.shields.io/badge/gRPC-not%20needed-lightgrey.svg" alt="No gRPC">
  <a href="https://github.com/gizmodata/hardcharger"><img src="https://img.shields.io/badge/tested%20with-Hardcharger-f15a24.svg" alt="Tested with Hardcharger"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-brightgreen.svg" alt="Apache 2.0 license"></a>
  <a href="https://gizmodata.com"><img src="https://img.shields.io/badge/by-GizmoData-f15a24.svg" alt="GizmoData"></a>
</p>

<h3 align="center">Query any Chargewire server from Python, Go, R, C/C++, C#, Rust or JavaScript.</h3>

---

## 🔌 What is it?

A native [ADBC](https://arrow.apache.org/adbc/) driver for the
[Chargewire protocol](https://github.com/gizmodata/chargewire), written in Go, with Python
bindings.

It is a **generic** driver: it talks to any server that implements the Chargewire protocol,
version 1 (spec 1.0.0), not one particular database. Compiled to a C shared library, one
implementation serves every ADBC language: Python, Go, R, C/C++, C#, Rust and JavaScript.

- ⚡ **Arrow end to end:** results stream from the server as Arrow IPC straight into
  your `pyarrow.Table`, Go `RecordReader` or any ADBC consumer, with no row conversion.
- 🌐 **Built for real networks:** resumable downloads, safe retries with idempotency keys,
  async submit/poll/fetch for long queries behind proxies, and token renewal.
- 🛑 **Cancel that really cancels:** Ctrl+C or a Go context stops the statement on the server.
- 🔐 **TLS by default**, mutual TLS and token exchange for SSO.

> **Status: stable**, for Chargewire protocol 1.0, on [PyPI](https://pypi.org/project/adbc-driver-chargewire/)
> and the Go module proxy. The [latest release](https://github.com/gizmodata/chargewire-adbc/releases/latest)
> and [CHANGELOG.md](CHANGELOG.md) say what each version brings. It works with servers on either side of the
> protocol's rename, and is tested against `chargewire-duckdb`, the reference server, and
> [Hardcharger](https://github.com/gizmodata/hardcharger).

## 📥 Install

```bash
pip install adbc-driver-chargewire
```

The Python package needs Python 3.10 or newer, with pyarrow 16.0.0+ and adbc-driver-manager
1.8.0+ (pip installs both; connection profiles need adbc-driver-manager 1.11.0+). CI runs its
suite on Python 3.10 with exactly those versions and on Python 3.15 with the latest.
The wheel carries the driver's shared library for Linux (amd64, arm64; glibc 2.17 or newer),
macOS 13 or newer (arm64, amd64) and Windows (amd64). Go applications `go get
github.com/gizmodata/chargewire-adbc/go/v2` (the module is versioned by `go/vX.Y.Z` tags, one per
release, on the release's commit).

Every other ADBC language (C/C++, R, Rust, Go through the driver manager) loads the driver by
name, `driver = "chargewire"`, once the library and its driver manifest are installed. One line
does both, for the latest release:

```bash
# Linux, macOS
curl https://install.adbc.gizmodata.com/chargewire | sh
```

```powershell
# Windows (PowerShell 5.1 or 7)
irm https://install.adbc.gizmodata.com/chargewire.ps1 | iex
```

It checks the library against the release's `SHA256SUMS` before installing it, into the per-user
directory the driver managers search. A version, the system-wide directory, uninstalling and the
other options: [gizmodata/adbc-install](https://github.com/gizmodata/adbc-install).

## 📂 Layout

```
go/chargewire/       the ADBC driver (driverbase-go), package chargewire
go/internal/protocol the Chargewire wire client over net/http (no ADBC)
go/pkg/chargewire/   cgo exports for the C shared library (generated)
python/              adbc-driver-chargewire: ships the library in its wheel, adds dbapi.connect()
packaging/           ADBC driver manifest template
docs/                design notes and the test inventory
```

## 🚀 Connecting

| URI | Meaning |
|---|---|
| `chargewire://host:port` | HTTPS, base path `/chargewire` (the default) |
| `chargewire://host:port/custom/prefix` | HTTPS, the server mounts the protocol under `/custom/prefix` |
| `chargewire://host:port?tls=false` | Plain HTTP (development; loopback) |
| `https://host:port[/prefix]` | Same as `chargewire://` |
| `http://host:port[/prefix]` | Plain HTTP |

TLS is verified unless `chargewire.tls.skip_verify` is set explicitly. Credentials never go
in the URI; a URI with user info is refused. A TLS URI pointed at a plain-HTTP server fails
at once, before anything but the TLS hello is sent, with `The server at HOST:PORT speaks plain
HTTP, not TLS. Add ?tls=false to the URI to connect without encryption …` (for an `https://`
URI: use `http://`); the driver never falls back to plaintext by itself.

Connecting gives up when the server doesn't answer for 30 seconds
(`chargewire.connect.timeout_seconds`; see "Connecting" under How it behaves), and an error says
what is wrong (a host name that doesn't exist, nothing listening, TLS on one side only, a
certificate that is untrusted, expired or for another name, another web server on the port), names
the server, and names the option that fixes it.

Closing a connection ends its server session as a courtesy: when the server has stopped or
doesn't answer, `Close` still succeeds (within 5 seconds) and releases everything the driver
holds, and the session ends on the server when it idles out.

### Go

```go
drv := chargewire.NewDriver(memory.DefaultAllocator)
db, err := drv.NewDatabaseWithContext(ctx, map[string]string{
	"uri":      "chargewire://db.example.com:31337",
	"username": "joe",
	"password": "…",
})
cnxn, err := db.Open(ctx)
stmt, err := cnxn.NewStatement(ctx)
err = stmt.SetSqlQuery(ctx, "SELECT 42 AS answer")
reader, _, err := stmt.ExecuteQuery(ctx)
```

`chargewire.ErrorCode(err)` returns the server's error code (`sql_error`,
`session_not_found`, …) behind any error the driver returns, or a `client_` code for a
failure the driver found in the server's answer (`client_protocol_error`, and
`client_http_error` for an error status without a problem document, such as a proxy's).
The error details also carry `chargewire.request_id`, and `chargewire.reason` / `chargewire.cancel_reason`
when the server gave one (`token_revoked`, `killed`, …).

Each code has the ADBC status that says what to do about it (`go/chargewire/errors.go`): SQL
that fails, before it runs (`sql_error`) or while it runs (`execution_error`: a division by
zero, a conversion), is `StatusInvalidArgument`, as in the DuckDB and PostgreSQL ADBC
drivers, so Python raises `ProgrammingError`; SQLSTATE `42P01` is `StatusNotFound`, `42P07`
`StatusAlreadyExists` and class `23` (a constraint) `StatusIntegrity` (`IntegrityError`).
Cancels and timeouts are `StatusCancelled` and `StatusTimeout` (`OperationalError`), sign-in
failures `StatusUnauthenticated`, missing privileges `StatusUnauthorized`, limits and a
draining or resuming server `StatusIO`. Only a server or driver fault (`internal_error`, an answer that
breaks the protocol) is `StatusInternal` (`InternalError`). A code the driver doesn't know
falls back to its HTTP status. The SQLSTATE, when the server sent one, is in the error's
`SqlState` (Python: `error.sqlstate`).

#### Setting up every session: the new-session hook

The driver replays the session options (catalog, schema, autocommit) on a session that replaces
a lost one, but not what SQL set in the old session. For a Go program, or a driver built on this
one, that needs SQL-level state in every session (settings, tags, a search path),
`chargewire.WithNewSessionHook` gives `Open` a hook that runs on every session the driver creates
for that connection: the first, inside `Open`, and each replacement, before any request of the
application runs on it, including one that is then refused because a transaction was lost:

```go
cnxn, err := db.Open(chargewire.WithNewSessionHook(ctx, func(ctx context.Context, s chargewire.NewSession) error {
	return s.Exec(ctx, "SET search_path = 'analytics'")
}))
```

`NewSession.Exec` runs one statement in that session only (`ID()`; `Replaces()` is the lost
session's id, or "" for the first). When the hook fails, the driver ends the new session rather
than use it without the setup: on the first session `Open` fails with the hook's error; on a
replacement the request that found the session lost fails (`StatusIO`, the error saying why),
and the connection's next request opens another session and runs the hook again. A session the
driver attached to (`chargewire.session.id`) is not set up.

A database that signs in through the browser (`auth.type` `oauth_browser`) does that by itself:
a connection opened while the server was stopped whose first request finds the browser sign-in's
token revoked signs in through the browser again, once (with single sign-on, usually without
asking), and the request runs with the new token; a second refusal is the error, and connections
opened before the stop never do it. A database that signs in with a token issued elsewhere
(`chargewire.auth.access_token`, a wrapping driver's browser sign-in) can't get a new token
itself. When a connection opened while
the server was stopped finds that token revoked at its first request (`invalid_token`, reason
`token_revoked`: a person stopped the server, which ended the tokens issued until then),
`chargewire.WithReauthenticate` lets the caller give the database a new token, once, and the
request is sent again; a second refusal is the error:

```go
cnxn, err := db.Open(chargewire.WithReauthenticate(ctx, func(ctx context.Context, refused string) error {
	token, err := newToken(ctx) // however your program gets a token: a sign-in, a token service
	if err != nil {
		return err
	}
	return db.(adbc.GetSetOptionsWithContext).SetOption(ctx, chargewire.OptionAccessToken, token)
}))
```

Without it, that refusal says the token was likely issued before the server was stopped and to
supply a new one. Connections opened before the stop never call it.

### Python

```python
from adbc_driver_chargewire import dbapi

with dbapi.connect(uri="chargewire://db.example.com:31337", username="joe", password="…") as conn:
    with conn.cursor() as cur:
        cur.execute(operation="SELECT * FROM sales WHERE year = ?", parameters=[2026])
        print(cur.fetch_arrow_table())
```

With mutual TLS the certificate can be the credential itself (the server maps it to a
user, on a server that turned certificate sign-in on; Hardcharger's `mtls_certificate_sign_in`
with `mtls_admin_identities` or its access-control users):

```python
dbapi.connect(uri="chargewire://db.example.com:31337", auth_type="client_certificate",
              tls_client_cert="client.pem", tls_client_key="client-key.pem")
```

On a server with browser sign-in (capability `oauth_browser`, spec §4.3), sign in as
yourself with the server's identity provider; the driver opens your browser and waits:

```python
dbapi.connect(uri="chargewire://db.example.com:31337", auth_type="oauth_browser")
```

See [python/README.md](python/README.md) for `connect()`'s arguments.

### Any language, through a driver manifest

Install it with the one-line installer ([Install](#-install)); then every driver manager loads
it as `driver = "chargewire"`. A library you built (`make -C go lib`) is installed by hand: fill in
[packaging/chargewire.toml.in](packaging/chargewire.toml.in) with the library's absolute path and
save it as `chargewire.toml` in an ADBC driver search path. Its entry point is
`AdbcDriverChargewireInit`.

## ⚙️ Options

Option names follow the [ADBC driver style guide](https://adbc-drivers.org/building-drivers/style-guide.html):
the driver's own options are `chargewire.*`, with statement behaviour under `chargewire.query.*`.
The names from before 2.5.0 still work: `adbc.chargewire.*` (and `adbc.warp.*`, from before the
protocol's rename) set and read the same options, and the first time a process uses each, the
driver prints which name to use instead to stderr, e.g.
`[chargewire] option "adbc.chargewire.statement.timeout_seconds" is deprecated; use "chargewire.query.timeout_seconds"`
(the warning names keys only, never values). Besides the prefix, these names changed:

| Before 2.5.0 | Now |
|---|---|
| `adbc.chargewire.statement.{async, retain_result, timeout_seconds, result_partitions, result_order, id}` | `chargewire.query.*` (same) |
| `adbc.chargewire.statement.query_tag` | `chargewire.query.tag` |
| `adbc.chargewire.resume_timeout` | `chargewire.retry.resume_timeout_seconds` |
| `adbc.chargewire.ipc_compression` | `chargewire.ipc.compression` |

Database options (with the standard `uri`, `username`, `password` and `adbc.telemetry.*`):

| Option | Default | Meaning |
|---|---|---|
| `chargewire.tls.skip_verify` | `false` | Do not verify the server's certificate |
| `chargewire.tls.root_certs` | system | PEM CA certificates to trust instead of the system's |
| `chargewire.tls.client_cert`, `chargewire.tls.client_key` | | PEM client certificate and key (mutual TLS) |
| `chargewire.tls.server_name` | URI host | Host name the certificate is checked against |
| `chargewire.auth.type` | `password` | `oauth_browser`: browser sign-in (below). `client_certificate` (or `mtls`): sign in with the TLS client certificate alone, no password (spec §4.4; servers with capability `mtls_identity`). Needs the client certificate and key; refuses a username, password or token beside it. The token is bound to the certificate and renewed like a password sign-in's |
| `chargewire.oauth.browser` | system browser | With `auth.type` `oauth_browser` (spec §4.3: sign in through a browser with the server's identity provider, when the first connection opens; servers with capability `oauth_browser`): the command that opens the sign-in page (its URL appended), or `none` to print the URL to stderr. The token it yields can't be renewed: once it expires, open a new database |
| `chargewire.oauth.timeout_seconds` | `300` | How long the person has to complete a browser sign-in |
| `chargewire.auth.access_token` | | An access token issued elsewhere (used as is, never renewed by the driver; may be set again on an open database that signs in with a token or through the browser). Readable on the database and its connections: the token in use (below) |
| `chargewire.auth.access_token_expires_at` | | Read-only: when that token expires, RFC 3339 UTC (`2026-10-20T15:14:13Z`), from the token response's `expires_in` or the token's own `exp`; `""` when unknown |
| `chargewire.auth.subject_token` | | An identity provider's token for the `token_exchange` grant |
| `chargewire.retry.max_attempts` | `4` | Sends of a request that is safe to repeat, first included |
| `chargewire.connect.timeout_seconds` | `30` | Seconds (fractions allowed) that connecting waits for the server to answer (see "Connecting" under How it behaves); `0`: no limit |
| `chargewire.retry.resume_timeout_seconds` | `600` | Seconds (fractions allowed) to keep sending a request again while the server answers `server_resuming`, a stopped server starting again (see "A resuming server" under How it behaves); `0`: return the error at once |
| `chargewire.session.reconnect` | `true` | Replace a session the server lost (see below) |
| `chargewire.session.id` | | Attach every connection to this existing session instead of creating one ([below](#attaching-to-an-existing-session)) |
| `chargewire.session.close_on_release` | `true` for a created session, `false` for an attached one | Whether closing a connection ends its session on the server; also a connection option, settable any time |

Statement options; set on the database or connection they are defaults for its statements:

| Option | Default | Meaning |
|---|---|---|
| `chargewire.query.async` | `false` | Submit, poll, then read a retained, resumable result |
| `chargewire.query.retain_result` | server | Ask the server to keep results for re-reading and resuming |
| `chargewire.query.timeout_seconds` | none | The server cancels the statement after this long |
| `chargewire.query.tag` | | JSON object recorded with every statement and ingest; sent compact, in ASCII (other characters as `\u` escapes), at most 4,096 bytes so |
| `chargewire.ipc.compression` | `auto` | Arrow buffer compression for results and uploads: `lz4_frame`, `zstd`, `none`, or `auto`: `lz4_frame` on a link with a round trip under 10 ms, `zstd` on a slower one (measured when connecting) |
| `chargewire.query.result_partitions` | `32` | Let the server split a large result into up to this many partitions, read at once over separate connections (`1`: one stream) |
| `chargewire.query.result_order` | `preserve` | `any`: a split result's batches come in whatever order they arrive |
| `chargewire.ingest.parts` | `auto` | Send a bulk ingest over up to this many connections at once, committed as one (`1`: one ordered stream); `auto`: 16 on a near link, 32 on a far one |

Read-only on a connection: `chargewire.session.id`, `chargewire.session.replacements` and
`chargewire.session.transaction` (connection; the server's view, which sees SQL `BEGIN` too:
`none`, `open`, `aborted`, or `unknown`),
`chargewire.query.id` (the statement's last execution). Bulk ingest uses the standard
`adbc.ingest.*` options; the transaction options are the standard ones.

The current catalog and schema are the standard `adbc.connection.catalog` and
`adbc.connection.db_schema` options (Python: `catalog=` and `db_schema=` in `connect()`, and
`conn.adbc_current_catalog` / `conn.adbc_current_db_schema`). The schema is one schema name,
looked up in the current catalog. It is never split at a dot, because a dot can be part of a
schema's name (`CREATE SCHEMA "sales.emea"`): `lake.reports` names a schema called `lake.reports`,
and the schema `reports` of the catalog `lake` is the catalog `lake` plus the schema `reports`.
Given together before the connection opens (in `connect()`, or with `AdbcConnectionSetOption`
before `AdbcConnectionInit`), the catalog is applied first, whatever order they were given in. On
an open connection each takes effect when it is set, and setting the catalog moves to that
catalog's default schema, as SQL `USE` does: set the catalog, then the schema.

### Read-only sessions

Request server-enforced read-only mode when opening the connection:

```python
from adbc_driver_chargewire import dbapi

with dbapi.connect(
    uri=uri,
    username=username,
    password=password,
    read_only=True,
) as conn:
    with conn.cursor() as cur:
        cur.execute(operation="SELECT 42 AS answer")
        print(cur.fetchone())  # (42,)
```

`read_only=True` sets the ADBC specification's standard option `adbc.connection.readonly`
(standard options keep the `adbc.` prefix; this driver's own are `chargewire.*`), which is how
other languages ask for it and what `conn_kwargs` can still carry.

Here `uri`, `username`, and `password` are your server connection details. The option
is sent in the session-creation request, before session setup. The driver requires
`options.read_only: true` in the server's response. An older server that rejects or
ignores the option causes an error; the driver never falls back to writable mode.
Connections that omit the option continue to work with older servers.

A lazy connection to a stopped server confirms the mode at its first operation;
reading the option also opens and confirms it. Read-only is one-way, even before a
lazy session opens, and is requested and confirmed again on replacement sessions.
Open a separate connection to write. Setting the option to `"true"` on an existing
connection requests the same restriction; the server may refuse until you end an
active transaction. Attaching with the option restricts that shared session too.

Read-only limits SQL writes as defined by the server's Chargewire implementation.
It does not grant additional read permissions or sandbox installed extension code.

For Go, open with `db.Open(chargewire.WithReadOnly(ctx))`. Through the C API, set
`adbc.connection.readonly` before `AdbcConnectionInit`. On an open connection,
use the standard ADBC `GetOption` and `SetOption` methods.

### Reading the access token

`GetOption("chargewire.auth.access_token")`, on the database or a connection, returns the
token the driver sends: the one a password sign-in, token exchange or browser sign-in got
(renewed first when it is about to expire, so a token read after a renewal is the new one), or
the caller's own `chargewire.auth.access_token` as given; `""` before a password database's
first connection. `chargewire.auth.access_token_expires_at` says until when it works. Use it to
hand a signed-in identity to another process, for instance with a session to attach to
(below), or to call the server's HTTP API directly (`Authorization: Bearer <token>`).

**It is a bearer secret:** whoever holds it acts as the user until it expires. Keep it in
memory or store it encrypted, pass it only over TLS, and never log it or put it in a URL.

### Attaching to an existing session

A session (its open transaction, temporary tables and settings) can outlive the connection
that created it and be picked up by another process: a job runner that begins a transaction
in one step and commits it in the next, or a client that reconnects after a restart. The
first connection sets `chargewire.session.close_on_release=false`, so closing it leaves the
session on the server, and passes on `chargewire.session.id` (read it from the connection).
The second sets that id on its database, with credentials for the same user (the session
belongs to the user who created it, spec §9.2), typically the first one's access token,
read from its connection:

```go
// Process 1: begin, then hand the session on.
_ = cnxn.(adbc.GetSetOptionsWithContext).SetOption(ctx, chargewire.OptionSessionCloseOnRelease, "false")
// ... BEGIN TRANSACTION; INSERT ... (not committed)
id, _ := cnxn.(adbc.GetSetOptionsWithContext).GetOption(ctx, chargewire.OptionSessionID)
token, _ := cnxn.(adbc.GetSetOptionsWithContext).GetOption(ctx, chargewire.OptionAccessToken) // a secret
_ = cnxn.Close(ctx) // the session and its transaction stay on the server

// Process 2: attach and finish.
db, _ := chargewire.NewDriver(memory.DefaultAllocator).NewDatabaseWithContext(ctx, map[string]string{
	adbc.OptionKeyURI:            "chargewire://db.example.com",
	chargewire.OptionAccessToken: token,
	chargewire.OptionSessionID:    id,
})
cnxn, err := db.Open(ctx) // GET /chargewire/v1/sessions/{id}: no new session is created
// ... sees the uncommitted rows; COMMIT
```

Opening checks the session with `GET /chargewire/v1/sessions/{id}`. An id the server doesn't have
fails with `session_not_found` (status `NotFound`), and so does another user's session: the
server answers the two the same way, so ids can't be probed. An attached session is never
replaced when the server loses it later. Closing an attached connection leaves the session
alive (`close_on_release` defaults to `false` for it) until a connection that set
`close_on_release=true` closes it or it idles out (the server's idle timeout).

**Several server instances:** a session lives in the memory of the one instance that created
it. Behind a load balancer, attaching works only if the second client's requests reach that
instance. Affinity by client IP address won't route them there when the second client's
address differs from the first's (another host, another NAT, a CI runner), and the server
answers `session_not_found` (or `session_elsewhere`, from a server that knows where it is).
Route by something both clients send, or connect both to the instance's own address.

## 🧠 How it behaves

- **Queries** stream on the one-round-trip path by default. Statements without rows (DDL,
  DML) answer with their document, so `ExecuteQuery` returns an empty schema and the rows
  affected. With `async`, the driver submits, long-polls the status, and reads the result
  with `from_batch` resumption: use it for long queries behind proxies with idle timeouts.
- **Split results** (by default; `result_partitions` above 1, on a server with the
  `result_partitions` capability, spec §6.10): the server may split a large result into
  partitions, and the driver downloads every partition at once, each over its own
  connection, into one RecordBatchReader. One TCP connection carries what one network flow
  allows, and decoding then spreads over several cores. With `result_order=preserve` the
  batches come back in the server's order (round robin over the partitions), so `ORDER BY`
  holds; with `any`, as they arrive. Every partition must end with its end-of-stream
  marker: if one fails or is cut off (and can't be resumed), the whole result fails with
  the statement's error. A split result that doesn't say its order (`Chargewire-Result-Order`, or
  `partition_order`) is refused as a protocol error, never guessed. On a server with the
  `result_locations` capability the driver also reads partitions held by other servers
  (it sends `Chargewire-Result-Locations: remote` only there, and never sends the access token to
  a location that would drop TLS). `ExecutePartitions` returns the server's partitions. The server
  decides how many by the result's size (Hardcharger: one per two batches for a small
  result, all of them for a large one), and a server without the capability is never
  asked, so small queries cost nothing extra.
- **Compressed results** (`ipc_compression`, spec §8.2): the driver asks for the codec
  on every request that returns Arrow, each partition's included, and decompresses
  record batches itself: every buffer of a batch at once, straight into one new body,
  while the connection keeps reading the next messages. Buffers the server sent as they
  are (length -1) are copied, not decompressed. Message bodies come from a recycler
  over the C library's allocator, so large results don't fault in fresh pages for every
  batch.
- **Partitioned ingest** (by default; `chargewire.ingest.parts` above 1, on a server with
  the `partitioned_ingest` capability, spec §8.3): batches over 16,384 rows are sent as
  zero-copy slices of that size (the server's insert threads then share the work
  evenly), and an upload of more than one slice is opened once, sent in parts at once,
  about one per two slices up to `ingest.parts`, each over its own connection and taking
  the next slice from the bound stream, then committed as one. It is all or nothing: if a
  part fails (the bound reader breaks, the server refuses a batch, a connection drops), the
  driver aborts the ingest and nothing is written. The rows land in no defined order; set
  `chargewire.ingest.parts=1` to keep the upload's order. A one-slice upload, or a server
  without the capability, gets one stream (§8.1). Each part keeps up to 4 MiB in memory so a
  part whose answer was lost can be sent again with its `Idempotency-Key`.
- **Broken downloads** of a retained result resume from the next batch (up to five times).
  An unretained result cannot be resumed; the error says so and names the options that
  make it resumable. A stream that ends without its end-of-stream marker is never taken
  for a complete result.
- **Retries.** Every submit, prepared execute and ingest carries an `Idempotency-Key`, so
  a request whose answer was lost is sent again without running twice. Reads, deletes and
  idempotent writes are retried after transport errors and 421/429/502/503/504 (honouring
  `Retry-After`), up to `retry.max_attempts` sends. Commit and rollback are never retried.
  Uploads up to 16 MiB are kept in memory so they can be retried; larger ones stream
  (chunked) and are sent once.
- **Connecting** waits up to `chargewire.connect.timeout_seconds` (30) for the TCP connection, TLS
  and the first request (discovery) together, tries included. Then each attempt to sign in or open the
  session has a limit of its own: the option's, or 120 seconds when that is longer, because the server
  may be slow, or hold the answer while it resumes. Pauses between attempts (`Retry-After`) don't count. A
  session whose opening was given up on is closed if its id still comes within that
  limit again, and before the database is closed. A server that accepted
  the connection and didn't answer in time is `StatusTimeout`; one that couldn't be reached is
  `StatusIO`. The option never cuts short a statement, the wait for a resuming server, or a
  person at the browser sign-in page. A Go context's deadline applies as well, whichever ends first.
- **A resuming server.** A stopped server that is starting again because a client connected
  (or something standing in for it while it starts) answers `server_resuming` (503) to any
  request but discovery and health, and may hold a request, the sign-in above all, for up to
  25 s before it answers; no time limit of the driver's is short enough to cut a held
  request off. On `server_resuming` the driver waits the answer's `Retry-After` (3 s when
  it has none, at least 1 s and at most 60 s) and sends the same request again, every request, the sign-in
  included, and not counted against `retry.max_attempts`, until `resume_timeout` (default
  600 s, counted from the request's first send) would pass before the next send. Then the
  error is returned: `server_resuming`, `StatusIO`, with the server's message and how long the
  driver waited. A request whose body was streamed (an upload over 16 MiB) can't be sent
  again and fails at once, as do closes and cancels (ending a session when a connection
  closes, freeing a statement, cancelling one). A Go context that ends during a wait ends the request with the
  context's error.
- **A stopped server: connecting lazily.** When the discovery document says
  `"state": "stopped"` (a stand-in answering for a stopped server that starts it when someone
  signs in, such as a GizmoData Cloud cluster with auto-resume), opening a connection
  (`AdbcConnectionInit`, Python's `connect()`) sends nothing more: no sign-in, no session. The
  connection signs in and opens its session at its first request that does work: a statement
  (executing or preparing), metadata, an ingest, a commit or rollback, or reading the session
  (its id, its transaction, the current catalog or schema). That sign-in starts the server, and
  the wait above follows. Until then, reading the connection's own options and the driver's
  info, closing the connection and cancelling send nothing, so a pool that opens and closes idle
  connections on a timer doesn't start the server. Session options set before that (the
  current catalog or schema, `catalog=`/`db_schema=` in Python's `connect()`, autocommit) are
  sent with the request that opens the session, so an unknown catalog fails that first request.
  That first request signs in afresh with the database's credentials even when the database
  already holds a token: a person who stopped the server ended the tokens issued before, and a
  connection opened after the stop is a new one, so it starts the server like any other
  (connections opened before the stop still don't sign in again on their own, see Tokens). A
  token issued elsewhere can't be renewed that way: see `WithReauthenticate` under Go.
  A wrong password, too, fails the first request that does work, with the error a connect would
  have given (`StatusUnauthenticated`), not the connect. Each connection decides when it opens:
  after a database's first connection, every Open reads discovery again (one small GET, which
  never wakes a server), so a pool that keeps one database opens lazily once the server has
  stopped, and at once again when it serves. Without `state` (a server that is serving),
  connecting signs in and opens the session as before. Browser sign-in (`oauth_browser`) and attaching to
  a session still happen when the connection opens.
- **Tokens** are renewed before they expire and, once, when the server refuses one
  (`invalid_token` without a reason, with `token_expired`, or with a reason the driver
  doesn't know). After `token_revoked`, `credentials_changed` or `principal_dropped` the
  driver does not sign in again on its own: the error carries the reason. Closes and cancels
  never sign in, so closing a connection doesn't wake a stopped server that resumes on
  sign-in: they carry the token the driver has, and a close refused for its token is done (the
  session is gone or idles out).
- **Lost sessions** (`session_not_found`; `session_ended` because a token expired, after
  getting a new token; or `session_ended` with `idle_in_transaction`, the server having rolled
  back a transaction left idle past its `idle_in_transaction_timeout_s`) are replaced by a new
  session with the options the driver set (and set up by the connection's new-session hook, if
  it has one, before anything else runs there), and the loss is reported, not hidden: a warning is
  logged, `chargewire.session.replacements` counts it, and errors from work in the
  replacement say it ran there. When a transaction was, or may have been, open in the lost
  session, nothing runs on the replacement (in autocommit it would commit on its own what was
  meant as part of a transaction whose earlier work was rolled back): the operation fails with
  the transaction named as lost, metadata and option calls too, and the next one runs in the
  replacement. That holds for a transaction begun with SQL `BEGIN` as well as with autocommit
  off: the driver knows no transaction is open only when the server last said so
  (`transaction` in the session document) after a statement that could end one, and no statement
  that could begin one has run since. After a statement with a word that can begin a transaction
  (`BEGIN`, `START`, `TRANSACTION`, `AUTOCOMMIT`, `EXECUTE`) it assumes one is open, whatever the
  session document says: a Chargewire server up to 2.2.0 can answer such a statement before its
  session document shows the transaction. After one with a word that can end it (`COMMIT`,
  `ROLLBACK`, `END`, `ABORT`) and none that can begin one, it reads the document, so a transaction
  committed in SQL doesn't keep later statements from running again. Nor does anything run again
  after SQL changed the lost session's state: a statement starting with `USE`, `SET`, `RESET`,
  `PRAGMA` or `EXECUTE` (by its first word; `UPDATE … SET` doesn't count). The replacement
  session doesn't have that state, so an `INSERT INTO t` would land in another schema's table,
  or a statement run with other settings, without an error; the request fails with an error
  saying that the session's settings and `USE` are gone, and the next one runs in the
  replacement. Set the current catalog and schema through the connection
  (`adbc.connection.catalog`, `adbc.connection.db_schema`), which the driver replays, or, from Go,
  restore SQL state in a new-session hook and execute the statements that set it with
  `chargewire.WithSessionStateRestored(ctx)`. A prepared
  statement is prepared again (outside a transaction); a retained result is gone. Nor is a
  statement or upload run again when an earlier attempt of it got no answer (the connection broke,
  or a proxy answered 502, 503 or 504 in the server's place): the session that knew its
  `Idempotency-Key` is gone, so nobody can tell whether it ran. It fails with SQLSTATE `08007` and
  says that it may have run: check what is stored before repeating it. So does a statement, ingest or
  commit whose answer was lost when the server can't be reached afterwards. With
  `chargewire.session.reconnect=false` the connection stays broken. A session ended for
  any other reason (`killed` by an administrator, credentials changed, …) is an error with the
  reason, and is not replaced.
- **Cancel** (`AdbcStatementCancel`, Python's `adbc_cancel()` and Ctrl+C, closing the
  statement while it runs, or a Go context ending) stops the statement on the server with
  `POST …/cancel`. When its answer has not arrived yet, the driver cancels the session's
  work (`POST /sessions/{id}/cancel`) if it is the connection's only statement running;
  beside other statements, or on a server without the session cancel, it learns the id by
  sending the same request again with its `Idempotency-Key`, which does not run it twice.
- **Done with a result.** Releasing a result, read or not, deletes the statement on the
  server (§6.8): a query still running is cancelled, a write (`INSERT … RETURNING`) runs to
  the end with its rows discarded.
- **Prepared statements** are created on the server only when needed (to bind parameters or
  describe them), which spares a DB-API cursor, which prepares every query, two round
  trips per query. Bound parameters travel as Arrow, one row per execution.
  `ExecuteSchema` returns the schema the server reports when preparing (`result_kind`,
  `result_schema`), without running the statement.
- **Cleanup.** Finished statements are deleted on the server in the background, off the
  caller's path.
- **GetObjects** takes one request per level (catalogs, schemas, tables with their
  schemas) and, at column depth, one each for primary and foreign keys. Errors whose
  SQLSTATE is `42P01`/`42P07` (no such table / it exists) are ADBC NotFound/AlreadyExists.

## 🛠️ Building and testing

Go 1.27, a C toolchain for cgo, and Python 3.10+ for the bindings.

```bash
make -C go lib                      # go/build/libadbc_driver_chargewire.{so,dylib,dll}
make -C go test                     # Go unit tests (no server)

python3 -m venv .venv && . .venv/bin/activate
pip install -e "python[test,dev]"
pytest -m "not integration" python/tests   # Python unit tests (no server)
```

The live-server suites start the server binary named by `CHARGEWIRE_ADBC_TEST_SERVER_BINARY`
(a `chargewire-duckdb` build from [chargewire](https://github.com/gizmodata/chargewire), or any
server with its command line) on free ports, plain and with TLS:

```bash
export CHARGEWIRE_ADBC_TEST_SERVER_BINARY=/path/to/chargewire-duckdb
make -C go integration-test         # Go, with the race detector
pytest python/tests                 # everything, Python
```

Without the variable they fail; they never skip, and a run in which no integration test
ran fails too. The ADBC validation (conformance) suite runs from `validation/` against a server
of its own; [validation/README.md](validation/README.md) says how. The shared library exports only
the ADBC entrypoints (`Adbc*`); `make -C go lib` checks that with `go/internal/checkexports`. See [docs/testing.md](docs/testing.md) for what is tested and what was not
ported from gizmosql-adbc.

## 🚢 Releasing

Pushing a `vX.Y.Z` tag runs [release.yml](.github/workflows/release.yml): every suite on the
tagged commit (ci.yml, plus the Go and Python live suites against `hardcharger-server` from
its container image), then the library for six platforms and a wheel for five (Linux amd64/arm64, macOS
arm64/amd64, Windows amd64; Windows arm64 gets the library only, since pyarrow and
adbc-driver-manager publish no wheels for it). The Linux
wheels are `manylinux` (glibc 2.17 or older) (the library is built with `zig cc` against glibc 2.17, checked
with `scripts/check_glibc.sh`, and installed and loaded on Oracle Linux 8). Then a GitHub
Release with the tag's CHANGELOG section, and PyPI from the `pypi` environment (trusted
publishing, after an approval). Before tagging: set the version in `python/pyproject.toml`
and `python/src/adbc_driver_chargewire/_version.py`, move `[Unreleased]` into a dated section,
regenerate `THIRD_PARTY_NOTICES` if a Go dependency moved (`scripts/third_party_notices.sh`;
CI checks it), and make sure the workflow's `HARDCHARGER_IMAGE` is a build whose server splits
results. The live suites pull `hardcharger-server` from `ghcr.io/gizmodata/hardcharger` with the
workflow's `GITHUB_TOKEN`; while that image is private, the package must grant this repository
read access.

## 📦 Dependencies

- [`apache/arrow-adbc/go/adbc`](https://github.com/apache/arrow-adbc) 1.12 and
  [`apache/arrow-go`](https://github.com/apache/arrow-go) 18.8
- [`adbc-drivers/driverbase-go`](https://github.com/adbc-drivers/driverbase-go) (the
  framework upstream's drivers are built on; it publishes no tagged releases, so it is
  pinned at a commit), which also provides OpenTelemetry tracing and the cgo export template
- Go's `net/http` and `crypto/tls`. The protocol is plain HTTP; gRPC is linked only by
  OpenTelemetry's OTLP trace exporter.

## 📄 License

[Apache License 2.0](LICENSE). The shared library links the Go runtime and the Go modules
listed, with their licenses, in
[THIRD_PARTY_NOTICES](python/src/adbc_driver_chargewire/THIRD_PARTY_NOTICES), which ships in
every wheel and library tarball.

---

<p align="center">
  <a href="https://gizmodata.com"><img src="docs/assets/gizmodata-logo.png" alt="GizmoData" width="56"></a><br>
  <sub>Built by <a href="https://gizmodata.com">GizmoData</a></sub>
</p>

---

<p align="center"><sub>Hardcharger™ and GizmoData™ are trademarks of GizmoData LLC.</sub></p>
