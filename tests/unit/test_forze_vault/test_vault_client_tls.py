"""The Vault client against in-process Vault stubs, over TLS and plain HTTP."""

import datetime
import ipaddress
import ssl
import threading
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import attrs
import pytest

pytest.importorskip("hvac")

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from forze.base.exceptions import CoreException, ExceptionKind
from forze_vault.kernel.client import VaultClient, VaultConfig

# ----------------------- #

TOKEN = "s.stub-token"
LOOKUP = "/v1/auth/token/lookup-self"


@attrs.define
class Stub:
    url: str
    hits: list[tuple[str, str | None]]
    """Each request's path and ``X-Vault-Token``."""


@attrs.define
class Pki:
    ca: Path
    """The CA certificate, which is also the server's."""

    chain: Path
    """The server certificate and its private key."""


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    """A throwaway self-signed CA for ``127.0.0.1`` and ``localhost``."""

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "vault-stub")])
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.IPAddress(ipaddress.ip_address("127.0.0.1")), x509.DNSName("localhost")]
            ),
            critical=False,
        )
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    tmp = tmp_path_factory.mktemp("vault-tls")
    ca = tmp / "ca.pem"
    ca.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    chain = tmp / "server.pem"
    chain.write_bytes(
        ca.read_bytes()
        + key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )

    return Pki(ca=ca, chain=chain)


@pytest.fixture
def serve(pki: Pki) -> Iterator[Callable[..., Stub]]:
    """Start a Vault stub that answers a token lookup, or redirects each request to
    ``redirect_to`` with a 307."""

    servers: list[ThreadingHTTPServer] = []

    def start(*, tls: bool, redirect_to: str | None = None) -> Stub:
        hits: list[tuple[str, str | None]] = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                hits.append((self.path, self.headers.get("X-Vault-Token")))

                if redirect_to is not None:
                    self.send_response(307)
                    self.send_header("Location", redirect_to + self.path)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return

                body = b'{"data": {"id": "stub"}}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args: Any) -> None:
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)

        if tls:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(pki.chain)
            server.socket = context.wrap_socket(server.socket, server_side=True)

        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
        scheme = "https" if tls else "http"

        return Stub(url=f"{scheme}://127.0.0.1:{server.server_address[1]}", hits=hits)

    yield start

    for server in servers:
        server.shutdown()
        server.server_close()


async def connect(url: str, *, verify: bool | str) -> None:
    client = VaultClient(
        config=VaultConfig(url=url, token=TOKEN, verify=verify, retry_total=0),
    )
    await client.initialize()
    await client.close()


# ....................... #


class TestVerify:
    async def test_a_ca_path_verifies_against_that_ca(
        self, serve: Callable[..., Stub], pki: Pki
    ) -> None:
        vault = serve(tls=True)

        await connect(vault.url, verify=str(pki.ca))

        assert vault.hits == [(LOOKUP, TOKEN)]

    @pytest.mark.filterwarnings("ignore::urllib3.exceptions.InsecureRequestWarning")
    async def test_false_skips_verification(self, serve: Callable[..., Stub]) -> None:
        vault = serve(tls=True)

        await connect(vault.url, verify=False)

        assert vault.hits == [(LOOKUP, TOKEN)]


# ....................... #


class TestRedirects:
    async def test_a_redirect_from_https_to_http_is_refused(
        self, serve: Callable[..., Stub], pki: Pki
    ) -> None:
        plain = serve(tls=False)
        vault = serve(tls=True, redirect_to=plain.url)

        with pytest.raises(CoreException, match="not following it") as caught:
            await connect(vault.url, verify=str(pki.ca))

        assert caught.value.kind is ExceptionKind.INFRASTRUCTURE
        assert vault.hits == [(LOOKUP, TOKEN)]
        assert plain.hits == []

    async def test_a_redirect_to_another_https_host_carries_the_token(
        self, serve: Callable[..., Stub], pki: Pki
    ) -> None:
        """An HA standby redirects to its active node."""

        active = serve(tls=True)
        standby = serve(tls=True, redirect_to=active.url.replace("127.0.0.1", "localhost"))

        await connect(standby.url, verify=str(pki.ca))

        assert active.hits == [(LOOKUP, TOKEN)]

    @pytest.mark.parametrize("host", ["127.0.0.1", "localhost"])
    async def test_a_redirect_from_http_to_another_loopback_address_carries_the_token(
        self, serve: Callable[..., Stub], host: str
    ) -> None:
        target = serve(tls=False)
        vault = serve(tls=False, redirect_to=target.url.replace("127.0.0.1", host))

        await connect(vault.url, verify=True)

        assert target.hits == [(LOOKUP, TOKEN)]

    async def test_a_redirect_from_http_to_http_off_this_host_is_refused(
        self, serve: Callable[..., Stub]
    ) -> None:
        vault = serve(tls=False, redirect_to="http://vault-active.invalid:8200")

        with pytest.raises(CoreException, match="off this host") as caught:
            await connect(vault.url, verify=True)

        assert caught.value.kind is ExceptionKind.INFRASTRUCTURE
        assert vault.hits == [(LOOKUP, TOKEN)]
