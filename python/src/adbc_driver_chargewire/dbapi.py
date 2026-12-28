"""DB-API 2.0 interface for Chargewire servers, backed by the native Go driver.

Example::

    from adbc_driver_chargewire import dbapi

    with dbapi.connect(
        uri="chargewire://db.example.com:31337", username="joe", password="..."
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT region, sum(amount) FROM sales WHERE year = ? GROUP BY 1",
                        parameters=[2026])
            print(cur.fetch_arrow_table())

``chargewire://host:port`` is HTTPS (TLS on); add ``?tls=false`` for plain HTTP to a
development server. ``https://`` and ``http://`` URLs work too.

With mutual TLS, the client certificate can be the credential itself::

    dbapi.connect(uri="chargewire://db.example.com:31337", auth_type="client_certificate",
                  tls_client_cert="client.pem", tls_client_key="client-key.pem")
"""

from __future__ import annotations

import os
import re
import warnings
import weakref
from typing import Any, Optional, Union

import adbc_driver_manager
from adbc_driver_manager.dbapi import Connection as _BaseConnection
from adbc_driver_manager.dbapi import Cursor as _BaseCursor

# Re-export the DB-API 2.0 module globals, type constructors and exceptions (PEP 249: a
# driver's module exposes Error, Warning and the rest). They are the driver manager's own
# classes, so `except dbapi.ProgrammingError` and `except adbc_driver_manager.ProgrammingError`
# catch the same errors.
from adbc_driver_manager.dbapi import (  # noqa: F401
    DatabaseError,
    DataError,
    Date,
    DateFromTicks,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Time,
    TimeFromTicks,
    Timestamp,
    TimestampFromTicks,
    Warning,
    apilevel,
    paramstyle,
    threadsafety,
)

from ._driver import _driver_path
from ._options import DatabaseOptions, _set_default

PemSource = Union[str, bytes, "os.PathLike[str]"]

# (major, minor) of the installed adbc-driver-manager. 1.8.0, this package's floor, differs from
# later ones in two ways that matter here: its Cursor has no ``dbapi_backend`` argument (1.9.0
# added it; before, a cursor reads the backend from its connection), and its Connection doesn't
# keep its cursors and close them in close() (1.10.0 does; before, closing a connection with an
# open cursor raised).
_DRIVER_MANAGER = tuple(int(part) for part in adbc_driver_manager.__version__.split(".")[:2])


class Cursor(_BaseCursor):
    """Chargewire cursor.

    Two DB-API niceties on top of the driver manager's cursor: after a
    statement without a result set (DDL, DML) ``description`` is ``None``
    (the driver reports an empty schema, which this collapses), and fetching
    returns an empty result (``None``/``[]``) instead of raising, as
    ``sqlite3`` and ``duckdb`` do; generic DB-API consumers fetch
    unconditionally after ``execute()``. Fetching before any ``execute()``
    still raises. ``execute_update()`` returns the rows affected directly.
    """

    # True after an execute that produced no result set.
    _executed_without_result_set = False

    def execute(self, operation, parameters=None):
        """Execute a statement. Returns this cursor."""
        self._executed_without_result_set = False
        super().execute(operation=operation, parameters=parameters)
        if self._results is not None and len(self._results.description) == 0:
            self._results.close()
            self._results = None
            self._executed_without_result_set = True
        return self

    def execute_update(self, query: str) -> int:
        """Execute a statement without a result set; return the rows affected
        (-1 when the server does not report a count, e.g. for DDL)."""
        self.adbc_statement.set_sql_query(query)
        rowcount = self.adbc_statement.execute_update()
        self._rowcount = rowcount
        self._results = None
        self._last_query = query
        self._executed_without_result_set = True
        return rowcount

    def fetchone(self):
        """Fetch one row, or ``None`` after a statement without a result set."""
        if self._results is None and self._executed_without_result_set:
            return None
        return super().fetchone()

    def fetchmany(self, size=None):
        """Fetch rows, or ``[]`` after a statement without a result set."""
        if self._results is None and self._executed_without_result_set:
            return []
        if size is None:
            return super().fetchmany()
        return super().fetchmany(size=size)

    def fetchall(self):
        """Fetch all rows, or ``[]`` after a statement without a result set."""
        if self._results is None and self._executed_without_result_set:
            return []
        return super().fetchall()


class Connection(_BaseConnection):
    """Chargewire connection that returns :class:`Cursor` instances."""

    def cursor(self, *, adbc_stmt_kwargs: Optional[dict[str, Any]] = None) -> Cursor:
        """Create a new :class:`Cursor`."""
        backend = {"dbapi_backend": self._backend} if _DRIVER_MANAGER >= (1, 9) else {}
        cursor = Cursor(conn=self, adbc_stmt_kwargs=adbc_stmt_kwargs, **backend)
        if _DRIVER_MANAGER < (1, 10) and not hasattr(self, "_cursors"):
            self._cursors = weakref.WeakSet()
        self._cursors.add(cursor)
        return cursor

    def close(self) -> None:
        """Close the connection, after the cursors it still has open."""
        if _DRIVER_MANAGER < (1, 10) and not self._closed:
            # What adbc-driver-manager does itself from 1.10.0, the same way: a cursor that
            # fails to close is a warning, and the connection still closes.
            for cursor in list(getattr(self, "_cursors", ())):
                try:
                    cursor.close()
                except Exception as error:  # noqa: BLE001
                    warnings.warn(
                        message=f"Failed to close cursor: {error}",
                        category=ResourceWarning,
                        stacklevel=2,
                    )
        super().close()


# The ADBC specification's standard connection option for server-enforced read-only (the
# driver manager has no named constant for it). Standard options keep the ``adbc.`` prefix;
# the ADBC driver style guide reserves it for them.
_READ_ONLY = "adbc.connection.readonly"


# The connect() argument for each option the driver's connection errors name.
_ARGUMENTS = {
    "connect_timeout": DatabaseOptions.CONNECT_TIMEOUT,
    "tls_root_certs": DatabaseOptions.TLS_ROOT_CERTS,
    "tls_client_cert": DatabaseOptions.TLS_CLIENT_CERT,
    "tls_client_key": DatabaseOptions.TLS_CLIENT_KEY,
}


# How the names of PEM and key files end: text that ends so is a path, and safe to repeat.
_PEM_FILE = re.compile(pattern=r"[^\n\r]*\.(cer|cert|crt|der|key|p8|pem|txt)", flags=re.IGNORECASE)


class _NotAscii(UnicodeDecodeError):
    """A UnicodeDecodeError without the bytes, which may be a private key's."""

    def __init__(self, message: str) -> None:
        super().__init__("ascii", b"", 0, 0, message)

    def __str__(self) -> str:
        return self.reason


def _pem(value: PemSource, name: str) -> str:
    """PEM text given directly, or read from a file path; ``name`` is the connect() argument.

    An existing file is read whatever its name. Text that is neither PEM nor clearly a path is
    not repeated in the error: it may be a private key. Empty means not given.
    """
    # Raised at the end, outside the except blocks, so no traceback shows the text or bytes.
    problem: Exception
    if isinstance(value, bytes):
        text, source = value.decode(encoding="ascii", errors="replace"), name
        ascii_only = text.isascii()
    else:
        path = os.fspath(value)
        if "-----BEGIN" in path:
            return path
        shown = os.path.exists(path) or _PEM_FILE.fullmatch(path)
        source = f"the {name} file {path!r}" if shown else f"the {name} file"
        text, ascii_only = "", True
        failed: Optional[Exception] = None
        try:
            with open(file=path, encoding="ascii") as f:
                text = f.read()
        except UnicodeDecodeError:
            ascii_only = False
        except OSError as error:
            reason = f"can't read the {name} file: {error.strerror}"
            if shown:
                failed = OSError(error.errno, reason, path)  # FileNotFoundError, ...
            else:
                reason += (
                    " (neither the path of a file nor PEM text, which has its -----BEGIN ... "
                    "and -----END ... lines)"
                )
                failed = OSError(error.errno, reason)
        except ValueError:  # a NUL in it, or a character no path can have
            failed = ValueError(f"{name} is neither PEM text (-----BEGIN ...) nor a file's path")
        if failed is not None:
            raise failed
    if not ascii_only:
        problem = _NotAscii(message=f"{source} is not PEM text (-----BEGIN ...)")
    elif text and "-----BEGIN" not in text:
        problem = ProgrammingError(
            f"{source} holds no PEM text (-----BEGIN ...)",
            status_code=adbc_driver_manager.AdbcStatusCode.INVALID_ARGUMENT,
        )
    else:
        return text
    raise problem


def _name_arguments(error: adbc_driver_manager.Error) -> None:
    """Add to ``error`` the connect() arguments for the options its message names."""
    message = str(error)
    named = [
        f"{argument}= for {option.value}"
        for argument, option in _ARGUMENTS.items()
        if option.value in message
    ]
    if named:
        error.args = (f"{message} (connect(): {', '.join(named)})", *error.args[1:])


def connect(
    uri: Optional[str] = None,
    *,
    profile: Optional[str] = None,
    username: Optional[str] = None,
    password: Optional[str] = None,
    access_token: Optional[str] = None,
    auth_type: Optional[str] = None,
    open_browser: Union[bool, str] = True,
    oauth_timeout_seconds: Optional[float] = None,
    resume_timeout: Optional[float] = None,
    connect_timeout: Optional[float] = None,
    tls_skip_verify: bool = False,
    tls_root_certs: Optional[PemSource] = None,
    tls_client_cert: Optional[PemSource] = None,
    tls_client_key: Optional[PemSource] = None,
    catalog: Optional[str] = None,
    db_schema: Optional[str] = None,
    read_only: bool = False,
    db_kwargs: Optional[dict[str, str]] = None,
    conn_kwargs: Optional[dict[str, str]] = None,
    autocommit: bool = True,
) -> Connection:
    """Connect to a Chargewire server (DB-API 2.0).

    Args:
        uri: Server URI: ``chargewire://host:port`` (HTTPS; ``?tls=false`` for plain
            HTTP), ``https://…`` or ``http://…``, optionally with a base path
            (default ``/chargewire``). A ``profile://<name>`` URI names a connection
            profile. Optional if ``profile`` supplies it.
        profile: Name (or absolute path) of an ADBC connection profile.
        username: User name for password sign-in.
        password: Password for password sign-in.
        access_token: A Chargewire access token obtained elsewhere, instead of a
            username and password.
        auth_type: ``"password"`` (the default) or ``"client_certificate"``
            (``"mtls"``): sign in with the TLS client certificate
            (``tls_client_cert`` and ``tls_client_key``) and no password. The
            server binds the token to the certificate. ``"oauth_browser"``:
            sign in through a browser with the server's identity provider
            (Chargewire spec §4.3), when the connection opens; the server must
            list the ``oauth_browser`` capability.
        open_browser: Browser sign-in: True (the default) opens the system's
            browser, False prints the sign-in URL to stderr instead, and a
            string is the command that opens it (the URL is appended).
        oauth_timeout_seconds: Browser sign-in: how long the person has to
            sign in (default 300).
        resume_timeout: How long, in seconds, the driver keeps sending a request
            again while the server answers that it is resuming (a stopped server
            starting again because this client connected); default 600, 0 returns
            the error at once.
        connect_timeout: How long, in seconds, connecting waits for the server to answer
            (default 30, 0: no limit): the TCP connection, TLS and the first request.
            Then each attempt to sign in or open the session gets this long or 120 seconds,
            whichever is longer.
            It doesn't limit statements, the wait for a server that is resuming
            (``resume_timeout``), or a person's browser sign-in (``oauth_timeout_seconds``).
        tls_skip_verify: Do not verify the server's certificate (development
            only).
        tls_root_certs: CA certificates to trust, as PEM text or a file path.
        tls_client_cert: Client certificate chain for mutual TLS (PEM text or
            path).
        tls_client_key: The client certificate's private key (PEM text or
            path).
        catalog: Catalog to make current for the session.
        db_schema: Schema to make current for the session: one schema name in
            ``catalog`` (in the server's default catalog without it), never a
            ``catalog.schema`` path (a dot can be part of a schema's name).
        read_only: Ask the server to enforce read-only on this connection before anything
            runs on it (the server must confirm ``options.read_only`` when the session opens); the
            ADBC specification's standard option
            ``adbc.connection.readonly``. A server that refuses or ignores it is an error,
            with no writable fallback, and it is one-way: open another connection to write.
        db_kwargs: Extra ADBC database options (``chargewire.*``, telemetry).
        conn_kwargs: Extra ADBC connection options.
        autocommit: Enable autocommit (default True).

    Returns:
        A DB-API 2.0 :class:`Connection`.
    """
    if uri is None and profile is None:
        raise ValueError("Must provide at least one of 'uri' or 'profile'.")

    db_kwargs = dict(db_kwargs or {})
    conn_kwargs = dict(conn_kwargs or {})

    if uri is not None and uri.startswith("profile://"):
        db_kwargs.setdefault("profile", uri[len("profile://") :])
    elif uri is not None:
        db_kwargs.setdefault("uri", uri)
    if profile is not None:
        db_kwargs.setdefault("profile", profile)

    credentials = {
        "username": username,
        "password": password,
        DatabaseOptions.ACCESS_TOKEN.value: access_token,
        DatabaseOptions.AUTH_TYPE.value: auth_type,
    }
    for key, value in credentials.items():
        if value is not None:
            _set_default(options=db_kwargs, key=key, value=value)
    if open_browser is False:
        _set_default(options=db_kwargs, key=DatabaseOptions.OAUTH_BROWSER.value, value="none")
    elif isinstance(open_browser, str):
        _set_default(options=db_kwargs, key=DatabaseOptions.OAUTH_BROWSER.value, value=open_browser)
    if oauth_timeout_seconds is not None:
        _set_default(
            options=db_kwargs,
            key=DatabaseOptions.OAUTH_TIMEOUT_SECONDS.value,
            value=str(oauth_timeout_seconds),
        )
    if resume_timeout is not None:
        _set_default(
            options=db_kwargs, key=DatabaseOptions.RESUME_TIMEOUT.value, value=str(resume_timeout)
        )
    if connect_timeout is not None:
        _set_default(
            options=db_kwargs, key=DatabaseOptions.CONNECT_TIMEOUT.value, value=str(connect_timeout)
        )
    if tls_skip_verify:
        _set_default(options=db_kwargs, key=DatabaseOptions.TLS_SKIP_VERIFY.value, value="true")
    pem_options = {
        "tls_root_certs": (DatabaseOptions.TLS_ROOT_CERTS.value, tls_root_certs),
        "tls_client_cert": (DatabaseOptions.TLS_CLIENT_CERT.value, tls_client_cert),
        "tls_client_key": (DatabaseOptions.TLS_CLIENT_KEY.value, tls_client_key),
    }
    for name, (key, value) in pem_options.items():
        if value is not None:
            _set_default(options=db_kwargs, key=key, value=_pem(value=value, name=name))

    conn_options = adbc_driver_manager.ConnectionOptions
    if catalog is not None:
        conn_kwargs.setdefault(conn_options.CURRENT_CATALOG.value, catalog)
    if db_schema is not None:
        conn_kwargs.setdefault(conn_options.CURRENT_DB_SCHEMA.value, db_schema)
    if not isinstance(read_only, bool):
        raise TypeError(f"read_only must be a bool, not {type(read_only).__name__}")
    if read_only:
        if conn_kwargs.get(_READ_ONLY, "true").lower() != "true":
            raise ValueError(
                f"read_only=True and conn_kwargs[{_READ_ONLY!r}] disagree: give one of them"
            )
        conn_kwargs[_READ_ONLY] = "true"

    db = None
    conn = None
    try:
        db = adbc_driver_manager.AdbcDatabase(driver=_driver_path(), **db_kwargs)
        conn = adbc_driver_manager.AdbcConnection(database=db, **conn_kwargs)
        return Connection(db=db, conn=conn, autocommit=autocommit)
    except Exception as error:
        if isinstance(error, adbc_driver_manager.Error):
            _name_arguments(error=error)
        if conn:
            conn.close()
        if db:
            db.close()
        raise
