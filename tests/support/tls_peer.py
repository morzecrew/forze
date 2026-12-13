"""In-process TLS peers for transport tests: a per-session PKI and a recording server.

The PKI carries Authority and Subject Key Identifiers, which Python 3.13 and later's strict
default verification requires of a test CA. The server runs in a thread on 127.0.0.1 so a
synchronous client (urllib, under ``PyJWKClient``) and an async one can both reach it. It counts
TCP accepts and records every application byte it receives, so a negative peer can assert that
nothing, a canary credential included, reached it.
"""

from __future__ import annotations

import socket
import ssl
import threading
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address
from pathlib import Path
from typing import Any, Literal

import attrs
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

# ----------------------- #

PeerMode = Literal["good", "wrong_hostname", "untrusted", "tls12", "plaintext"]


@attrs.define(frozen=True, kw_only=True)
class Pki:
    """File paths of a generated PKI."""

    ca_file: str
    """The trusted CA, the one a test hands its client."""

    good: tuple[str, str]
    """Certificate and key for ``localhost`` and ``127.0.0.1``, signed by the trusted CA."""

    wrong_hostname: tuple[str, str]
    """Certificate and key for another name, signed by the trusted CA."""

    untrusted: tuple[str, str]
    """Certificate and key for ``localhost``, signed by a CA nobody trusts."""


def _key() -> ec.EllipticCurvePrivateKey:
    return ec.generate_private_key(ec.SECP256R1())


def _ca(common_name: str) -> tuple[x509.Certificate, ec.EllipticCurvePrivateKey]:
    key = _key()
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .sign(key, hashes.SHA256())
    )

    return cert, key


def _leaf(
    ca: x509.Certificate, ca_key: ec.EllipticCurvePrivateKey, names: list[str]
) -> tuple[x509.Certificate, ec.EllipticCurvePrivateKey]:
    key = _key()
    now = datetime.now(UTC)
    alt: list[x509.GeneralName] = []

    for name in names:
        try:
            alt.append(x509.IPAddress(ip_address(name)))

        except ValueError:
            alt.append(x509.DNSName(name))

    cert = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, names[0])]))
        .issuer_name(ca.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName(alt), critical=False)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.SERVER_AUTH]), critical=False
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )

    return cert, key


def _write(directory: Path, stem: str, cert: x509.Certificate, key: ec.EllipticCurvePrivateKey) -> tuple[str, str]:
    cert_path = directory / f"{stem}.crt"
    key_path = directory / f"{stem}.key"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    key_path.chmod(0o600)

    return str(cert_path), str(key_path)


def wait_for_probes(evidence: Any, timeout: float = 10) -> None:
    """Block until *evidence* has no key-exchange probe in flight, or fail after *timeout*."""

    idle = threading.Event()
    evidence.when_idle(idle.set)

    assert idle.wait(timeout), "a probe outlived its bound"


def make_pki(directory: Path) -> Pki:
    """Generate a trusted CA, an untrusted one, and three server certificates in *directory*."""

    ca, ca_key = _ca("forze-test-ca")
    other, other_key = _ca("forze-untrusted-ca")
    ca_file = directory / "ca.crt"
    ca_file.write_bytes(ca.public_bytes(serialization.Encoding.PEM))

    return Pki(
        ca_file=str(ca_file),
        good=_write(directory, "good", *_leaf(ca, ca_key, ["localhost", "127.0.0.1"])),
        wrong_hostname=_write(directory, "wrong", *_leaf(ca, ca_key, ["elsewhere.test"])),
        untrusted=_write(directory, "untrusted", *_leaf(other, other_key, ["localhost", "127.0.0.1"])),
    )


# ....................... #


@attrs.define(kw_only=True, eq=False)
class TlsPeer:
    """A recording HTTP/1.1 peer on 127.0.0.1, in a thread, answering every request with *body*.

    Use as a context manager. :attr:`accepts` counts TCP connections, handshakes included;
    :attr:`received` holds every application byte read after a handshake.
    """

    mode: PeerMode
    pki: Pki
    body: bytes = b"{}"
    raw: bool = False
    """Record the first bytes a client sends and close, for a protocol other than HTTP (AMQP,
    Kafka, RESP), whose client would otherwise wait for a greeting the peer never sends."""
    groups: str | None = None
    """The key-exchange groups the peer accepts, as ``set_groups`` takes them (Python 3.15);
    ``None`` keeps OpenSSL's default list."""
    upgrade: bool = False
    """Answer ``101 UPGRADED`` and keep reading, as a container daemon answers ``/attach``.
    What follows lands in :attr:`upgraded` only once a TLS ``close_notify`` ends it; a bare
    TCP close raises instead."""

    upgraded: bytes | None = attrs.field(default=None, init=False)
    """What an upgraded client sent after the upgrade, set when its ``close_notify`` arrived."""
    handled: threading.Event = attrs.field(factory=threading.Event, init=False)
    """Set when a connection's handler is done, so a test can read what it recorded."""

    negotiated: list[str] = attrs.field(factory=list, init=False)
    """The group each completed handshake negotiated, where the runtime can read it."""

    accepts: int = attrs.field(default=0, init=False)
    received: bytearray = attrs.field(factory=bytearray, init=False)
    port: int = attrs.field(default=0, init=False)

    _listener: socket.socket | None = attrs.field(default=None, init=False)
    _thread: threading.Thread | None = attrs.field(default=None, init=False)
    _context: ssl.SSLContext | None = attrs.field(default=None, init=False)

    @property
    def url(self) -> str:
        scheme = "http" if self.mode == "plaintext" else "https"

        return f"{scheme}://localhost:{self.port}"

    def _server_context(self) -> ssl.SSLContext | None:
        if self.mode == "plaintext":
            return None

        cert, key = {
            "good": self.pki.good,
            "tls12": self.pki.good,
            "wrong_hostname": self.pki.wrong_hostname,
            "untrusted": self.pki.untrusted,
        }[self.mode]
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)

        if self.mode == "tls12":
            context.maximum_version = ssl.TLSVersion.TLSv1_2

        if self.groups is not None:
            context.set_groups(self.groups)  # type: ignore[attr-defined, unused-ignore]

        return context

    def __enter__(self) -> TlsPeer:
        self._context = self._server_context()
        listener = socket.create_server(("127.0.0.1", 0))
        listener.settimeout(0.2)
        self.port = listener.getsockname()[1]
        self._listener = listener
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

        return self

    def __exit__(self, *exc_info: object) -> None:
        listener, self._listener = self._listener, None

        if listener is not None:
            listener.close()

        if self._thread is not None:
            self._thread.join(timeout=5)

    def _serve(self) -> None:
        while self._listener is not None:
            try:
                conn, _ = self._listener.accept()

            except (TimeoutError, OSError):
                continue

            self.accepts += 1
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn: socket.socket) -> None:
        conn.settimeout(5)

        try:
            stream: socket.socket = conn

            if self._context is not None:
                stream = self._context.wrap_socket(
                    conn, server_side=True, suppress_ragged_eofs=not self.upgrade
                )
                group = getattr(stream, "group", None)

                if callable(group) and (name := group()):
                    self.negotiated.append(name)

            if self.raw:
                self.received.extend(stream.recv(65536))
                return

            data = b""

            while b"\r\n\r\n" not in data:
                chunk = stream.recv(65536)

                if not chunk:
                    return

                data += chunk

            # Read the body too: closing with unread bytes resets the connection, and a client
            # can then lose the response.
            head, _, body = data.partition(b"\r\n\r\n")
            length = next(
                (
                    int(line.split(b":", 1)[1])
                    for line in head.split(b"\r\n")
                    if line.lower().startswith(b"content-length:")
                ),
                0,
            )

            while len(body) < length:
                chunk = stream.recv(65536)

                if not chunk:
                    break

                body += chunk
                data += chunk

            self.received.extend(data)

            if self.upgrade:
                stream.sendall(
                    b"HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n"
                )
                after = bytearray()

                while chunk := stream.recv(65536):
                    after += chunk

                self.upgraded = bytes(after)
                return

            response = (
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                b"Content-Length: " + str(len(self.body)).encode() + b"\r\n"
                b"Connection: close\r\n\r\n" + self.body
            )
            stream.sendall(response)

        except (ssl.SSLError, OSError):
            return

        finally:
            conn.close()
            self.handled.set()
