"""Connection failures through the built shared library (``make -C go lib``): what connect()
raises says what is wrong and which argument fixes it, and it never waits forever. Every kind of
failure is tested in Go; these tests cover the way through the driver manager, and what the
package adds: its argument names, and the PEM arguments."""

from __future__ import annotations

import base64
import datetime
import errno
import ipaddress
import pathlib
import socket
import ssl
import threading
from collections.abc import Callable, Iterator

import adbc_driver_manager
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519
from cryptography.x509.oid import NameOID

from adbc_driver_chargewire import DatabaseOptions, dbapi

PASSWORD = "s3cret-never-shown"
HTML = (
    b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 13\r\n"
    b"Connection: close\r\n\r\n<html></html>"
)

Listen = Callable[[Callable[[socket.socket], None]], int]


@pytest.fixture
def listen() -> Iterator[Listen]:
    """Serve each connection to a free port with a function; returns the port."""
    listeners = []

    def start(handle: Callable[[socket.socket], None]) -> int:
        listener = socket.create_server(address=("127.0.0.1", 0))
        listeners.append(listener)

        def serve(connection: socket.socket) -> None:
            try:
                handle(connection)
            except OSError:
                pass
            finally:
                connection.close()

        def accept() -> None:
            while True:
                try:
                    connection, _ = listener.accept()
                except OSError:
                    return
                threading.Thread(target=serve, args=(connection,), daemon=True).start()

        threading.Thread(target=accept, daemon=True).start()
        return listener.getsockname()[1]

    yield start
    for listener in listeners:
        listener.close()


def silent(connection: socket.socket) -> None:
    while connection.recv(65536):
        pass


def web_page(connection: socket.socket) -> None:
    connection.recv(65536)
    connection.sendall(HTML)


def refusal(port: int, query: str = "?tls=false", **arguments) -> adbc_driver_manager.Error:
    with pytest.raises(expected_exception=adbc_driver_manager.Error) as raised:
        dbapi.connect(
            uri=f"chargewire://127.0.0.1:{port}{query}",
            username="u",
            password=PASSWORD,
            **arguments,
        )
    message = str(raised.value)
    assert PASSWORD not in message
    assert "None" not in message
    assert message.isprintable()
    return raised.value


@pytest.fixture(scope="module")
def certificate(tmp_path_factory) -> tuple[pathlib.Path, pathlib.Path]:
    """A self-signed certificate for 127.0.0.1, and its key."""
    key = ec.generate_private_key(curve=ec.SECP256R1())
    name = x509.Name(attributes=[x509.NameAttribute(oid=NameOID.COMMON_NAME, value="test")])
    now = datetime.datetime.now(tz=datetime.timezone.utc)
    signed = (
        x509.CertificateBuilder()
        .subject_name(name=name)
        .issuer_name(name=name)
        .public_key(key=key.public_key())
        .serial_number(number=x509.random_serial_number())
        .not_valid_before(time=now - datetime.timedelta(hours=1))
        .not_valid_after(time=now + datetime.timedelta(hours=1))
        .add_extension(
            extval=x509.SubjectAlternativeName(
                general_names=[x509.IPAddress(value=ipaddress.ip_address("127.0.0.1"))]
            ),
            critical=False,
        )
        .sign(private_key=key, algorithm=hashes.SHA256())
    )
    folder = tmp_path_factory.mktemp(basename="certificate")
    paths = folder / "cert.pem", folder / "key.pem"
    paths[0].write_bytes(signed.public_bytes(encoding=serialization.Encoding.PEM))
    paths[1].write_bytes(
        key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    return paths


def test_connect_timeout_ends_the_wait_for_a_silent_server(listen):
    port = listen(silent)
    error = refusal(port=port, connect_timeout=0.5)
    assert error.status_code == adbc_driver_manager.AdbcStatusCode.TIMEOUT
    assert f"Timed out connecting to http://127.0.0.1:{port}: the server did not answer an" in str(
        error
    )
    assert "If it uses TLS, remove ?tls=false from the URI" in str(error)
    assert "(connect(): connect_timeout= for chargewire.connect.timeout_seconds)" in str(error)

    error = refusal(port=port, query="", db_kwargs={"chargewire.connect.timeout_seconds": "0.5"})
    assert f"Timed out connecting to https://127.0.0.1:{port}: it accepted the" in str(error)


def test_connect_timeout_is_checked():
    assert DatabaseOptions.CONNECT_TIMEOUT.value == "chargewire.connect.timeout_seconds"
    error = refusal(port=1, connect_timeout=-1)
    assert error.status_code == adbc_driver_manager.AdbcStatusCode.INVALID_ARGUMENT
    assert "chargewire.connect.timeout_seconds" in str(error)


def closed_port() -> int:
    with socket.create_server(address=("127.0.0.1", 0)) as listener:
        return listener.getsockname()[1]


def test_nothing_listens():
    port = closed_port()
    error = refusal(port=port)
    assert error.status_code == adbc_driver_manager.AdbcStatusCode.IO
    assert f"Cannot connect to http://127.0.0.1:{port}: nothing accepted the" in str(error)


def test_encryption_that_does_not_match(listen):
    port = listen(web_page)
    assert "speaks plain HTTP, not TLS. Add ?tls=false" in str(refusal(port=port, query=""))
    port = listen(lambda connection: connection.recv(65536))
    assert "If it uses TLS, remove ?tls=false from the URI" in str(refusal(port=port))


def test_another_web_server(listen):
    assert "answered, but not as a Chargewire server does" in str(refusal(port=listen(web_page)))


def test_untrusted_certificate_names_the_argument(listen, certificate):
    context = ssl.SSLContext(protocol=ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certfile=certificate[0], keyfile=certificate[1])

    def tls(connection: socket.socket) -> None:
        with context.wrap_socket(sock=connection, server_side=True) as secure:
            web_page(connection=secure)

    port = listen(tls)
    message = str(refusal(port=port, query=""))
    assert "the server's certificate is not trusted" in message
    assert "(connect(): tls_root_certs= for chargewire.tls.root_certs)" in message
    # The twin: the argument it names is the fix; the server is then only not Chargewire.
    message = str(refusal(port=port, query="", tls_root_certs=certificate[0]))
    assert "answered, but not as a Chargewire server does" in message


@pytest.mark.parametrize(
    argnames="argument", argvalues=["tls_root_certs", "tls_client_cert", "tls_client_key"]
)
def test_pem_file_that_does_not_exist(argument, tmp_path):
    path = tmp_path / "missing.pem"
    with pytest.raises(expected_exception=FileNotFoundError, match=argument) as raised:
        dbapi.connect(uri="chargewire://127.0.0.1", **{argument: path})
    assert raised.value.errno == errno.ENOENT
    assert raised.value.filename == str(path)


def test_pem_file_that_holds_none(tmp_path):
    path = tmp_path / "notes.txt"
    path.write_text(data="not a certificate")
    with pytest.raises(expected_exception=dbapi.ProgrammingError, match="tls_root_certs") as raised:
        dbapi.connect(uri="chargewire://127.0.0.1", tls_root_certs=path)
    assert raised.value.status_code == adbc_driver_manager.AdbcStatusCode.INVALID_ARGUMENT
    assert repr(str(path)) in str(raised.value)
    assert "not a certificate" not in str(raised.value)


def test_key_text_is_not_repeated(certificate):
    """A key pasted without its BEGIN line, however mangled, still fails as a file that
    doesn't exist, without the text. The Ed25519 key is one short line."""
    pem = ed25519.Ed25519PrivateKey.generate().private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    for lines in (certificate[1].read_text().splitlines()[1:-1], pem.decode().splitlines()[1:-1]):
        body = "".join(lines)
        for text in (
            body,
            "\n".join(lines),
            "\r\n".join(lines),
            " ".join(lines),
            "\\n".join(lines),
            body + " ",
            " " + body + "\n",
            body.translate(str.maketrans("+/", "-_")).rstrip("="),
            base64.b64decode(s=body).hex(),
        ):
            with pytest.raises(expected_exception=OSError, match="tls_client_key") as raised:
                dbapi.connect(uri="chargewire://127.0.0.1", tls_client_key=text)
            assert text.strip()[10:30] not in f"{raised.value} {raised.value!r}"
            assert raised.value.filename is None
            assert raised.value.__context__ is None  # a traceback would show it


def test_bytes_and_files_that_hold_no_pem(tmp_path):
    """The exceptions are those of earlier releases, without the bytes."""
    file = tmp_path / "key.der"
    file.write_bytes(b"\xff\xfesecret")
    for value in (b"\xff\xfesecret", file):
        with pytest.raises(expected_exception=UnicodeDecodeError, match="tls_client_key") as raised:
            dbapi.connect(uri="chargewire://127.0.0.1", tls_client_key=value)
        assert "secret" not in f"{raised.value} {raised.value!r}"
        assert raised.value.__context__ is None
    with pytest.raises(expected_exception=dbapi.ProgrammingError, match="tls_client_key") as raised:
        dbapi.connect(uri="chargewire://127.0.0.1", tls_client_key=b"secret")
    assert raised.value.status_code == adbc_driver_manager.AdbcStatusCode.INVALID_ARGUMENT
    assert "secret" not in str(raised.value)


def test_an_existing_file_is_read_whatever_its_name(certificate, tmp_path, monkeypatch):
    monkeypatch.chdir(path=tmp_path)
    folder = pathlib.Path("a" * 60) / ("b" * 60)  # a relative path that could be Base64
    folder.mkdir(parents=True)
    path = folder / "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEH"
    path.write_bytes(certificate[0].read_bytes())
    message = str(refusal(port=closed_port(), query="", tls_root_certs=path.as_posix()))
    assert "nothing accepted the connection" in message


def test_empty_pem_means_not_given(tmp_path):
    empty = tmp_path / "empty"
    empty.write_bytes(b"")
    for value in (b"", empty):
        error = refusal(port=closed_port(), query="", tls_client_cert=value, tls_client_key=value)
        assert "nothing accepted the connection" in str(error)


def test_uri_is_not_repeated():
    for query, says in {
        "?tsl=hunter2": "the only one it can have is tls",
        "?hunter2=x": "the only one it can have is tls",
        "?password=hunter2": "unknown parameter(s) password: credentials do not belong in the uri",
        "?tls=hunter2": "its tls parameter must be true or false",
    }.items():
        message = str(refusal(port=1, query=query))
        assert says in message
        assert "hunter2" not in message


def test_pem_option_that_holds_a_path():
    error = refusal(port=1, query="", db_kwargs={"chargewire.tls.root_certs": "/etc/ca.pem"})
    assert error.status_code == adbc_driver_manager.AdbcStatusCode.INVALID_ARGUMENT
    assert "chargewire.tls.root_certs holds no PEM certificate" in str(error)
