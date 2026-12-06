"""The AWS clients' HTTP session against in-process TLS peers.

S3, SQS, KMS (AWS) and SageMaker each carry a copy of the session, so every check runs
against all four. Each peer is real: a CA and leaf certificates built with
``cryptography``, an aiohttp server speaking TLS, and a CONNECT proxy reached in plaintext
or over TLS.
"""

import asyncio
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from aiobotocore.config import AioConfig
from aiobotocore.httpsession import AIOHTTPSession
from aiohttp import connector as aiohttp_connector
from aiohttp import web
from botocore.awsrequest import AWSRequest
from botocore.exceptions import HTTPClientError, InvalidProxiesConfigError, SSLError
from botocore.utils import get_environ_proxies
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from pydantic import SecretStr

from forze.base.exceptions import CoreException, ExceptionKind
from forze_inference.sagemaker.kernel import http_session as sagemaker_http_session
from forze_inference.sagemaker.kernel.client import SageMakerRuntimeClient
from forze_kms.aws.kernel.client import AwsKmsClient, AwsKmsConfig
from forze_kms.aws.kernel.client import http_session as kms_http_session
from forze_s3.kernel.client import S3Client, S3Config
from forze_s3.kernel.client import http_session as s3_http_session
from forze_sqs.kernel.client import SQSClient, SQSConfig
from forze_sqs.kernel.client import http_session as sqs_http_session

# ----------------------- #

_MODULES = [s3_http_session, sqs_http_session, kms_http_session, sagemaker_http_session]
_IDS = ["s3", "sqs", "kms", "sagemaker"]

_PROXY_ENV = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY")


@pytest.fixture(params=_MODULES, ids=_IDS)
def module(request: pytest.FixtureRequest) -> ModuleType:
    return request.param


@pytest.fixture(autouse=True)
def no_proxy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in _PROXY_ENV:
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)


# ....................... #


class _Issued:
    def __init__(self, cert: Path, key: Path) -> None:
        self.cert = str(cert)
        self.key = str(key)

    def one_pem(self, path: Path) -> str:
        """Write the certificate and its key into one PEM file at *path*."""

        path.write_bytes(Path(self.cert).read_bytes() + Path(self.key).read_bytes())

        return str(path)


class _Ca:
    """A CA that issues leaf certificates into *root*; :attr:`file` is its PEM bundle."""

    def __init__(self, root: Path, name: str) -> None:
        self._root = root
        self._key = ec.generate_private_key(ec.SECP256R1())
        self._name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
        cert = (
            self._builder(self._name, self._key.public_key())
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .sign(self._key, hashes.SHA256())
        )
        path = root / f"{name}.pem"
        path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
        self.file = str(path)

    def _builder(self, subject: x509.Name, public_key: Any) -> x509.CertificateBuilder:
        now = datetime.now(UTC)

        return (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(self._name)
            .public_key(public_key)
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=1))
            .not_valid_after(now + timedelta(hours=1))
        )

    def issue(self, name: str) -> _Issued:
        key = ec.generate_private_key(ec.SECP256R1())
        subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
        cert = (
            self._builder(subject, key.public_key())
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(name)]), critical=False)
            .sign(self._key, hashes.SHA256())
        )
        cert_path = self._root / f"{name}-{cert.serial_number}.pem"
        key_path = self._root / f"{name}-{cert.serial_number}.key"
        cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
        key_path.write_bytes(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )

        return _Issued(cert_path, key_path)


@pytest.fixture
def ca(tmp_path: Path) -> _Ca:
    return _Ca(tmp_path, "endpoint-ca")


@pytest.fixture
def other_ca(tmp_path: Path) -> _Ca:
    return _Ca(tmp_path, "other-ca")


# ....................... #


def _server_context(issued: _Issued, *, client_ca: _Ca | None = None) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(issued.cert, issued.key)

    if client_ca is not None:
        context.verify_mode = ssl.CERT_OPTIONAL
        context.load_verify_locations(client_ca.file)

    return context


@asynccontextmanager
async def _endpoint(
    issued: _Issued, *, client_ca: _Ca | None = None, client_certs: list[Any] | None = None
) -> AsyncIterator[str]:
    """Serve ``200 ok`` over TLS with *issued*, at a ``localhost`` URL.

    With *client_ca*, the server asks for a client certificate and appends each one it is
    shown (``None`` for none) to *client_certs*.
    """

    async def ok(request: web.Request) -> web.Response:
        if client_certs is not None:
            client_certs.append(request.transport.get_extra_info("peercert"))  # type: ignore[union-attr]

        return web.Response(text="ok")

    app = web.Application()
    app.router.add_get("/", ok)
    runner = web.AppRunner(app)
    await runner.setup()
    context = _server_context(issued, client_ca=client_ca)
    site = web.TCPSite(runner, "127.0.0.1", 0, ssl_context=context)
    await site.start()
    port = runner.addresses[0][1]

    try:
        yield f"https://localhost:{port}/"

    finally:
        await runner.cleanup()


class _ConnectProxy:
    """A CONNECT proxy, over TLS when given a context; counts tunnels and records client certs."""

    def __init__(self, context: ssl.SSLContext | None = None) -> None:
        self._context = context
        self.tunnels = 0
        self.client_certs: list[Any] = []

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with suppress(ConnectionError, ssl.SSLError):
            while chunk := await reader.read(65536):
                writer.write(chunk)
                await writer.drain()

        writer.close()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.client_certs.append(writer.get_extra_info("peercert"))
        head = await reader.readuntil(b"\r\n\r\n")
        host, port = head.split(b" ")[1].decode().rsplit(":", 1)
        upstream_reader, upstream_writer = await asyncio.open_connection(host, int(port))
        writer.write(b"HTTP/1.1 200 Connection established\r\n\r\n")
        await writer.drain()
        self.tunnels += 1
        await asyncio.gather(
            self._pipe(reader, upstream_writer), self._pipe(upstream_reader, writer)
        )

    @asynccontextmanager
    async def serving(self) -> AsyncIterator[str]:
        server = await asyncio.start_server(self._handle, "127.0.0.1", 0, ssl=self._context)
        port = server.sockets[0].getsockname()[1]
        scheme = "https" if self._context is not None else "http"

        try:
            yield f"{scheme}://localhost:{port}"

        finally:
            server.close()
            server.close_clients()
            await server.wait_closed()


async def _get(
    session_cls: type[AIOHTTPSession],
    url: str,
    *,
    verify: bool | str,
    client_cert: tuple[str, str] | None = None,
    proxies_config: dict[str, Any] | None = None,
) -> int:
    """Send ``GET url``, taking the proxy from the environment as an AWS client does."""

    session = session_cls(
        verify=verify,  # type: ignore[arg-type]
        proxies=get_environ_proxies(url),
        client_cert=client_cert,
        proxies_config=proxies_config,
    )

    async with session:
        response = await session.send(AWSRequest(method="GET", url=url).prepare())  # type: ignore[arg-type]

    return int(response.status_code)


# ....................... #
# Real clients, built by forze and aiobotocore end to end

_Opened = tuple[Any, Callable[[], Awaitable[Any]]]
_Opener = Callable[[str, str | None], AbstractAsyncContextManager[_Opened]]


@asynccontextmanager
async def _s3_client(endpoint: str, region: str | None) -> AsyncIterator[_Opened]:
    client = S3Client()
    await client.initialize(endpoint, "AK", "SK", config=S3Config(region_name=region))

    try:
        async with client.client() as raw:
            yield raw, raw.list_buckets

    finally:
        await client.close()


@asynccontextmanager
async def _sqs_client(endpoint: str, region: str | None) -> AsyncIterator[_Opened]:
    client = SQSClient()
    await client.initialize(endpoint, "AK", "SK", region_name=region)

    try:
        async with client.client() as raw:
            yield raw, raw.list_queues

    finally:
        await client.close()


@asynccontextmanager
async def _kms_client(endpoint: str, region: str | None) -> AsyncIterator[_Opened]:
    client = AwsKmsClient()
    await client.initialize(
        endpoint=endpoint, region_name=region, access_key_id="AK", secret_access_key="SK"
    )

    try:
        async with client.client() as raw:
            yield raw, raw.list_keys

    finally:
        await client.close()


@asynccontextmanager
async def _sagemaker_client(endpoint: str, region: str | None) -> AsyncIterator[_Opened]:
    client = SageMakerRuntimeClient()
    await client.initialize(
        region_name=region,
        endpoint_url=endpoint,
        access_key_id="AK",
        secret_access_key=SecretStr("SK"),
    )
    raw = client._require_client()

    try:
        yield raw, lambda: raw.invoke_endpoint(EndpointName="model", Body=b"{}")

    finally:
        await client.close()


_CLIENTS: list[tuple[_Opener, ModuleType]] = [
    (_s3_client, s3_http_session),
    (_sqs_client, sqs_http_session),
    (_kms_client, kms_http_session),
    (_sagemaker_client, sagemaker_http_session),
]


@pytest.fixture
def aws_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name in (
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_PROFILE",
        "AWS_CA_BUNDLE",
        "AWS_USE_FIPS_ENDPOINT",
        "REQUESTS_CA_BUNDLE",
    ):
        monkeypatch.delenv(name, raising=False)

    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "aws-config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "aws-credentials"))


_UNSET: Any = object()


def _record_session_options(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make ``AioConfig`` record the session options it is given, as ``aiobotocore`` 3.9+ does."""

    original = AioConfig.__init__

    def recording_init(
        self: AioConfig,
        connector_args: Any = _UNSET,
        http_session_cls: Any = _UNSET,
        **options: Any,
    ) -> None:
        given = {
            name: value
            for name, value in (
                ("connector_args", connector_args),
                ("http_session_cls", http_session_cls),
            )
            if value is not _UNSET
        }
        original(self, **given, **options)
        self._user_provided_options.update(given)  # type: ignore[attr-defined]

    monkeypatch.setattr(AioConfig, "__init__", recording_init)


@pytest.fixture(params=["unrecorded", "recorded"])
def session_options(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Run once as ``aiobotocore`` 2.x keeps the session options, once as 3.9+ records them."""

    if request.param == "recorded":
        _record_session_options(monkeypatch)


# ----------------------- #


async def test_refuses_a_certificate_for_another_name(module: ModuleType, ca: _Ca) -> None:
    async with _endpoint(ca.issue("other.example")) as url:
        with pytest.raises(SSLError):
            await _get(module.VerifyingAIOHTTPSession, url, verify=ca.file)


async def test_trusts_the_ca_bundle_verify_names(
    module: ModuleType, ca: _Ca, other_ca: _Ca
) -> None:
    async with _endpoint(ca.issue("localhost")) as url:
        assert await _get(module.VerifyingAIOHTTPSession, url, verify=ca.file) == 200

        with pytest.raises(SSLError):
            await _get(module.VerifyingAIOHTTPSession, url, verify=other_ca.file)


async def test_verify_false_connects_unchecked(module: ModuleType, other_ca: _Ca) -> None:
    async with _endpoint(other_ca.issue("other.example")) as url:
        assert await _get(module.VerifyingAIOHTTPSession, url, verify=False) == 200


@pytest.mark.parametrize("name", ["localhost", "other.example"], ids=["untrusted", "misnamed"])
async def test_through_a_proxy_refuses_a_certificate_verify_does_not_vouch_for(
    module: ModuleType,
    ca: _Ca,
    other_ca: _Ca,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
) -> None:
    issuer = other_ca if name == "localhost" else ca
    proxy = _ConnectProxy()

    async with _endpoint(issuer.issue(name)) as url, proxy.serving() as proxy_url:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url)

        with pytest.raises(SSLError):
            await _get(module.VerifyingAIOHTTPSession, url, verify=ca.file)

    assert proxy.tunnels == 1


async def test_through_a_proxy_connects_to_a_trusted_endpoint(
    module: ModuleType, ca: _Ca, monkeypatch: pytest.MonkeyPatch
) -> None:
    proxy = _ConnectProxy()

    async with _endpoint(ca.issue("localhost")) as url, proxy.serving() as proxy_url:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url)

        assert await _get(module.VerifyingAIOHTTPSession, url, verify=ca.file) == 200

    assert proxy.tunnels == 1


async def test_an_https_proxy_must_chain_to_its_proxy_ca_bundle(
    module: ModuleType, ca: _Ca, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proxy_ca = _Ca(tmp_path, "proxy-ca")
    proxy = _ConnectProxy(_server_context(proxy_ca.issue("localhost")))

    async with _endpoint(ca.issue("localhost")) as url, proxy.serving() as proxy_url:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url)

        with pytest.raises(SSLError):
            await _get(module.VerifyingAIOHTTPSession, url, verify=ca.file)

        status = await _get(
            module.VerifyingAIOHTTPSession,
            url,
            verify=ca.file,
            proxies_config={"proxy_ca_bundle": proxy_ca.file},
        )

    assert status == 200
    assert proxy.tunnels == 1


async def test_proxy_ca_bundle_does_not_vouch_for_the_endpoint(
    module: ModuleType, ca: _Ca, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proxy_ca = _Ca(tmp_path, "proxy-ca")
    proxy = _ConnectProxy(_server_context(proxy_ca.issue("localhost")))

    async with _endpoint(proxy_ca.issue("localhost")) as url, proxy.serving() as proxy_url:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url)

        with pytest.raises(SSLError):
            await _get(
                module.VerifyingAIOHTTPSession,
                url,
                verify=ca.file,
                proxies_config={"proxy_ca_bundle": proxy_ca.file},
            )

    assert proxy.tunnels == 1


async def test_an_https_proxy_is_shown_proxy_client_cert_not_client_cert(
    module: ModuleType, ca: _Ca, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proxy_ca = _Ca(tmp_path, "proxy-ca")
    client_ca = _Ca(tmp_path, "client-ca")
    endpoint_client = client_ca.issue("endpoint-client")
    proxy_client = client_ca.issue("proxy-client")
    proxy = _ConnectProxy(_server_context(proxy_ca.issue("localhost"), client_ca=client_ca))
    endpoint_seen: list[Any] = []
    endpoint = _endpoint(ca.issue("localhost"), client_ca=client_ca, client_certs=endpoint_seen)

    async with endpoint as url, proxy.serving() as proxy_url:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url)

        status = await _get(
            module.VerifyingAIOHTTPSession,
            url,
            verify=ca.file,
            client_cert=(endpoint_client.cert, endpoint_client.key),
            proxies_config={
                "proxy_ca_bundle": proxy_ca.file,
                "proxy_client_cert": (proxy_client.cert, proxy_client.key),
            },
        )

    assert status == 200
    [presented] = proxy.client_certs
    assert presented["subject"] == ((("commonName", "proxy-client"),),)
    [endpoint_presented] = endpoint_seen
    assert endpoint_presented["subject"] == ((("commonName", "endpoint-client"),),)


async def test_an_https_proxy_takes_proxy_client_cert_as_one_pem_file(
    module: ModuleType, ca: _Ca, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proxy_ca = _Ca(tmp_path, "proxy-ca")
    client_ca = _Ca(tmp_path, "client-ca")
    proxy_client = client_ca.issue("proxy-client")
    pem = proxy_client.one_pem(tmp_path / "proxy-client.pem")
    proxy = _ConnectProxy(_server_context(proxy_ca.issue("localhost"), client_ca=client_ca))

    async with _endpoint(ca.issue("localhost")) as url, proxy.serving() as proxy_url:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url)

        status = await _get(
            module.VerifyingAIOHTTPSession,
            url,
            verify=ca.file,
            proxies_config={"proxy_ca_bundle": proxy_ca.file, "proxy_client_cert": pem},
        )

    assert status == 200
    [presented] = proxy.client_certs
    assert presented["subject"] == ((("commonName", "proxy-client"),),)


async def test_an_unreadable_proxy_ca_bundle_is_a_proxy_config_error(
    module: ModuleType, ca: _Ca, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proxy = _ConnectProxy()

    async with _endpoint(ca.issue("localhost")) as url, proxy.serving() as proxy_url:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url)

        with pytest.raises(HTTPClientError) as caught:
            await _get(
                module.VerifyingAIOHTTPSession,
                url,
                verify=ca.file,
                proxies_config={"proxy_ca_bundle": str(tmp_path / "missing.pem")},
            )

    assert isinstance(caught.value.kwargs["error"], InvalidProxiesConfigError)
    assert proxy.tunnels == 0


@pytest.mark.parametrize("through_proxy", [False, True], ids=["direct", "proxy"])
async def test_the_endpoint_is_shown_client_cert(
    module: ModuleType,
    ca: _Ca,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    through_proxy: bool,
) -> None:
    client_ca = _Ca(tmp_path, "client-ca")
    endpoint_client = client_ca.issue("endpoint-client")
    proxy = _ConnectProxy()
    seen: list[Any] = []
    endpoint = _endpoint(ca.issue("localhost"), client_ca=client_ca, client_certs=seen)

    async with endpoint as url, proxy.serving() as proxy_url:
        if through_proxy:
            monkeypatch.setenv("HTTPS_PROXY", proxy_url)

        status = await _get(
            module.VerifyingAIOHTTPSession,
            url,
            verify=ca.file,
            client_cert=(endpoint_client.cert, endpoint_client.key),
        )

    assert status == 200
    assert proxy.tunnels == (1 if through_proxy else 0)
    [presented] = seen
    assert presented["subject"] == ((("commonName", "endpoint-client"),),)


def test_the_session_refuses_an_aiohttp_without_its_proxy_hook(
    module: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delattr(
        aiohttp_connector.BaseConnector, "_update_proxy_auth_header_and_build_proxy_req"
    )

    with pytest.raises(CoreException) as caught:
        module.VerifyingAIOHTTPSession(verify=True)

    assert caught.value.kind is ExceptionKind.CONFIGURATION
    assert "aiohttp 3.13.3" in caught.value.summary


@pytest.mark.parametrize(
    ("version", "verifying"),
    [("2.25.1", True), ("3.7.0", True), ("3.9.0", False), ("3.10.0", False)],
)
def test_the_stock_session_takes_over_from_aiobotocore_3_9(
    module: ModuleType, monkeypatch: pytest.MonkeyPatch, version: str, verifying: bool
) -> None:
    monkeypatch.setattr(module.aiobotocore, "__version__", version)

    expected = module.VerifyingAIOHTTPSession if verifying else AIOHTTPSession
    assert module.http_session_cls() is expected


@pytest.mark.parametrize("version", ["3.8.0", "3.8.2"])
def test_aiobotocore_3_8_is_refused(
    module: ModuleType, monkeypatch: pytest.MonkeyPatch, version: str
) -> None:
    monkeypatch.setattr(module.aiobotocore, "__version__", version)

    with pytest.raises(CoreException) as caught:
        module.http_session_cls()

    assert caught.value.kind is ExceptionKind.CONFIGURATION
    assert "aiobotocore 3.8" in caught.value.summary


@pytest.mark.parametrize(
    ("config", "session_module"),
    [
        (S3Config(), s3_http_session),
        (SQSConfig(), sqs_http_session),
        (AwsKmsConfig(), kms_http_session),
    ],
    ids=["s3", "sqs", "kms"],
)
def test_client_configs_connect_through_the_verifying_session(
    config: S3Config | SQSConfig | AwsKmsConfig, session_module: ModuleType
) -> None:
    session_cls = config.to_aio_config().http_session_cls  # type: ignore[attr-defined]

    assert session_cls is session_module.VerifyingAIOHTTPSession


@pytest.mark.usefixtures("aws_env", "session_options")
@pytest.mark.parametrize(("open_client", "session_module"), _CLIENTS, ids=_IDS)
@pytest.mark.parametrize(
    "region",
    ["us-east-1", "us-east-1-fips", "fips-us-east-1", "env:us-east-1-fips"],
)
async def test_a_real_client_connects_through_the_verifying_session(
    monkeypatch: pytest.MonkeyPatch,
    open_client: _Opener,
    session_module: ModuleType,
    region: str,
) -> None:
    configured: str | None = region

    if region.startswith("env:"):
        monkeypatch.setenv("AWS_DEFAULT_REGION", region.removeprefix("env:"))
        configured = None

    async with open_client("https://localhost:1", configured) as (raw, _call):
        assert type(raw._endpoint.http_session) is session_module.VerifyingAIOHTTPSession


@pytest.mark.usefixtures("aws_env", "session_options")
@pytest.mark.parametrize(("open_client", "session_module"), _CLIENTS, ids=_IDS)
async def test_a_real_client_in_a_fips_region_refuses_a_misnamed_certificate(
    monkeypatch: pytest.MonkeyPatch, ca: _Ca, open_client: _Opener, session_module: ModuleType
) -> None:
    monkeypatch.setenv("AWS_CA_BUNDLE", ca.file)

    async with (
        _endpoint(ca.issue("other.example")) as url,
        open_client(url, "us-east-1-fips") as (_raw, call),
    ):
        with pytest.raises(SSLError):
            await call()


@pytest.mark.usefixtures("session_options")
def test_a_merge_keeps_the_pinned_session_options(module: ModuleType) -> None:
    pinned = module.PinnedSessionAioConfig(
        http_session_cls=module.VerifyingAIOHTTPSession,
        connector_args={"keepalive_timeout": 3},
        read_timeout=5,
    )
    other = AioConfig(
        connector_args={"keepalive_timeout": 9},
        http_session_cls=AIOHTTPSession,
        connect_timeout=7,
    )

    merged = pinned.merge(other)

    assert type(merged) is module.PinnedSessionAioConfig
    assert merged.http_session_cls is module.VerifyingAIOHTTPSession
    assert merged.connector_args == {"keepalive_timeout": 3}
    assert (merged.read_timeout, merged.connect_timeout) == (5, 7)


def test_every_package_carries_the_same_session_module() -> None:
    sources = {Path(str(m.__file__)).read_text() for m in _MODULES}

    assert len(sources) == 1
