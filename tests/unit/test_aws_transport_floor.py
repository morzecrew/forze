"""aiobotocore legs for S3, SQS and SageMaker: the facts read without I/O, and where they are
admitted.

S3 and SQS each carry a copy of the endpoint reader, so the leg table runs against both.
"""

from __future__ import annotations

from types import ModuleType
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiobotocore.config import AioConfig
from aiobotocore.httpsession import AIOHTTPSession
from pydantic import SecretStr

from forze.application.contracts.transport import (
    CHAIN_OFF,
    FLOOR_BELOW,
    HOSTNAME_OFF,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_inference.sagemaker.execution.lifecycle import sagemaker_inference_lifecycle_step
from forze_inference.sagemaker.kernel import RoutedSageMakerRuntimeClient, SageMakerRuntimeClient
from forze_inference.sagemaker.kernel import client as sagemaker_client_module
from forze_inference.sagemaker.kernel import transport as sagemaker_transport
from forze_s3.execution.lifecycle import s3_lifecycle_step
from forze_s3.kernel import transport as s3_transport
from forze_s3.kernel.client import RoutedS3Client, S3Client, S3Config
from forze_s3.kernel.client import client as s3_client_module
from forze_sqs.execution.lifecycle import sqs_lifecycle_step
from forze_sqs.kernel import transport as sqs_transport
from forze_sqs.kernel.client import RoutedSQSClient, SQSClient, SQSConfig
from forze_sqs.kernel.client import client as sqs_client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_ENV = (
    "AWS_CA_BUNDLE",
    "AWS_MAX_ATTEMPTS",
    "REQUESTS_CA_BUNDLE",
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT_URL_SAGEMAKER_RUNTIME",
    "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    for name in _ENV:
        monkeypatch.delenv(name, raising=False)

    # No shared config file but the one a test writes.
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "aws-config"))


@pytest.fixture(params=[s3_transport, sqs_transport], ids=["s3", "sqs"])
def reader(request: pytest.FixtureRequest) -> ModuleType:
    return request.param


def _facts(derived: Any) -> tuple[Any, ...]:
    return (
        derived.host,
        derived.port,
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.verifies_hostname,
        derived.min_tls,
        derived.proxied,
        derived.policy_context,
        derived.accepts_context,
    )


class TestTheEndpointReaders:
    @pytest.mark.parametrize(
        ("endpoint", "facts", "rules"),
        [
            (
                "https://s3.eu-west-1.amazonaws.com",
                (
                    "s3.eu-west-1.amazonaws.com",
                    443,
                    "tcp",
                    True,
                    True,
                    True,
                    TlsFloor.TLS1_2,
                    False,
                    False,
                    False,
                ),
                (),
            ),
            (
                "http://store.example:9000",
                ("store.example", 9000, "tcp", False, None, None, None, False, False, False),
                (PLAINTEXT,),
            ),
            (
                "http://localhost:4566",
                ("localhost", 4566, "loopback", False, None, None, None, False, False, False),
                (),
            ),
            ("", (None, None, "tcp", None, None, None, None, False, False, False), (UNDETERMINED,)),
        ],
    )
    def test_facts_and_findings(
        self, reader: ModuleType, endpoint: str, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        derived = reader.leg(endpoint, target="t")

        assert _facts(derived) == facts
        assert TransportGuard().findings(derived) == rules

    def test_no_policy_context_reaches_aiobotocore(self, reader: ModuleType) -> None:
        derived = reader.leg("https://store.example", target="t")

        assert TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3)).findings(
            derived
        ) == (FLOOR_BELOW,)

    @pytest.mark.parametrize("variable", ["AWS_CA_BUNDLE", "REQUESTS_CA_BUNDLE"])
    def test_an_empty_ca_bundle_turns_verification_off(
        self, reader: ModuleType, variable: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(variable, "")
        derived = reader.leg("https://store.example", target="t")

        assert TransportGuard().findings(derived) == (CHAIN_OFF, HOSTNAME_OFF)

    def test_a_ca_bundle_keeps_verification_on(
        self, reader: ModuleType, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("AWS_CA_BUNDLE", "/etc/ca.pem")

        assert reader.leg("https://store.example", target="t").verifies_chain is True

    def test_a_config_file_that_cannot_be_read_leaves_verification_undetermined(
        self, reader: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Any
    ) -> None:
        broken = tmp_path / "broken"
        broken.write_text("[default\nca_bundle = x\n")
        monkeypatch.setenv("AWS_CONFIG_FILE", str(broken))

        assert TransportGuard().findings(reader.leg("https://store.example", target="t")) == (
            UNDETERMINED,
        )

    def test_a_proxy_the_config_names_carries_the_leg(self, reader: ModuleType) -> None:
        derived = reader.leg(
            "https://store.example", target="t", proxies={"https": "http://proxy:3128"}
        )

        assert derived.proxied
        assert derived.channel == "tcp"
        assert not reader.leg(
            "https://store.example", target="t", proxies={"http": "http://p:3128"}
        ).proxied

    def test_else_the_environment_s_proxy_carries_it(
        self, reader: ModuleType, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("HTTPS_PROXY", "http://proxy:3128")

        assert reader.leg("https://store.example", target="t").proxied
        assert not reader.leg("https://store.example", target="t", proxies={}).proxied


    def test_an_endpoint_that_does_not_parse_is_undetermined(self, reader: ModuleType) -> None:
        derived = reader.leg("https://[broken", target="t")

        assert (derived.host, derived.port) == (None, None)
        assert TransportGuard().findings(derived) == (UNDETERMINED,)

class TestSageMaker:
    def test_the_regional_endpoint_is_verified_https(self) -> None:
        derived = sagemaker_transport.leg(None, "eu-west-1", target="t")

        assert derived.host == "runtime.sagemaker.eu-west-1.amazonaws.com"
        assert derived.port == 443
        assert TransportGuard().findings(derived) == ()

    @pytest.mark.parametrize("aws_region", [None, "eu-west-1"], ids=["alone", "beside-aws-region"])
    def test_a_client_given_no_region_takes_the_profile_s(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Any, aws_region: str | None
    ) -> None:
        # botocore reads AWS_DEFAULT_REGION, else the active profile's region, and not AWS_REGION.
        (tmp_path / "aws-config").write_text("[default]\nregion = eu-central-1\n")

        if aws_region is not None:
            monkeypatch.setenv("AWS_REGION", aws_region)

        derived = sagemaker_transport.leg(None, None, target="t")

        assert derived.host == "runtime.sagemaker.eu-central-1.amazonaws.com"

    def test_the_configured_endpoint_comes_before_the_regional_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("AWS_ENDPOINT_URL_SAGEMAKER_RUNTIME", "http://sm.example:8080")
        derived = sagemaker_transport.leg(None, "eu-west-1", target="t")

        assert (derived.host, derived.port) == ("sm.example", 8080)
        assert TransportGuard().findings(derived) == (PLAINTEXT,)

    def test_ignoring_configured_endpoints_keeps_the_regional_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("AWS_ENDPOINT_URL_SAGEMAKER_RUNTIME", "http://sm.example:8080")
        monkeypatch.setenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true")

        derived = sagemaker_transport.leg(None, "eu-west-1", target="t")

        assert derived.host == "runtime.sagemaker.eu-west-1.amazonaws.com"

    @pytest.mark.parametrize(
        ("ambient", "flag", "host"),
        [
            ("true", False, "sm.example"),
            ("false", True, "runtime.sagemaker.eu-west-1.amazonaws.com"),
        ],
        ids=["config-reads-it", "config-ignores-it"],
    )
    def test_the_client_config_s_ignore_flag_comes_before_the_ambient_one(
        self, monkeypatch: pytest.MonkeyPatch, ambient: str, flag: bool, host: str
    ) -> None:
        # botocore reads the client config's flag first and the environment only where it is unset.
        monkeypatch.setenv("AWS_ENDPOINT_URL_SAGEMAKER_RUNTIME", "http://sm.example:8080")
        monkeypatch.setenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", ambient)
        config = AioConfig(ignore_configured_endpoint_urls=flag)

        derived = sagemaker_transport.leg(None, "eu-west-1", target="t", config=config)

        assert derived.host == host

    def test_an_endpoint_that_does_not_parse_is_undetermined(self) -> None:
        derived = sagemaker_transport.leg("https://[broken", "eu-west-1", target="t")

        assert (derived.host, derived.port) == (None, None)
        assert TransportGuard().findings(derived) == (UNDETERMINED,)

    def test_a_config_file_that_cannot_be_read_leaves_the_leg_undetermined(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Any
    ) -> None:
        broken = tmp_path / "broken"
        broken.write_text("[default\nca_bundle = x\n")
        monkeypatch.setenv("AWS_CONFIG_FILE", str(broken))

        configured = sagemaker_transport.leg(None, "eu-west-1", target="t")
        passed = sagemaker_transport.leg("https://sm.example", "eu-west-1", target="t")

        assert TransportGuard().findings(configured) == (UNDETERMINED,)
        assert TransportGuard().findings(passed) == (UNDETERMINED,)

    def test_a_session_class_of_the_caller_s_own_leaves_verification_undetermined(self) -> None:
        class _Own(AIOHTTPSession): ...

        derived = sagemaker_transport.leg(
            None, "eu-west-1", target="t", config=AioConfig(http_session_cls=_Own)
        )

        assert TransportGuard().findings(derived) == (UNDETERMINED,)
        stock = sagemaker_transport.leg(None, "eu-west-1", target="t", config=AioConfig())
        assert TransportGuard().findings(stock) == ()

    def test_a_proxy_the_config_names_carries_the_leg(self) -> None:
        config = AioConfig(proxies={"https": "http://proxy:3128"})

        assert sagemaker_transport.leg(None, "eu-west-1", target="t", config=config).proxied


class TestWhereItIsAdmitted:
    @pytest.mark.parametrize(
        ("build", "module", "target"),
        [
            (
                lambda: S3Client().initialize("http://store.example", transport_guard=_ENFORCING),
                s3_client_module,
                "forze_s3:S3Client",
            ),
            (
                lambda: SQSClient().initialize("http://queue.example", transport_guard=_ENFORCING),
                sqs_client_module,
                "forze_sqs:SQSClient",
            ),
            (
                lambda: SageMakerRuntimeClient().initialize(
                    endpoint_url="http://sm.example", transport_guard=_ENFORCING
                ),
                sagemaker_client_module,
                "forze_inference:SageMakerRuntimeClient",
            ),
        ],
        ids=["s3", "sqs", "sagemaker"],
    )
    async def test_a_refused_client_opens_no_session(
        self, build: Any, module: ModuleType, target: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        session = MagicMock()
        monkeypatch.setattr(module.aioboto3, "Session", session)

        with pytest.raises(CoreException) as caught:
            await build()

        assert caught.value.details == {"target": target, "rules": [PLAINTEXT]}
        session.assert_not_called()

    @pytest.mark.parametrize(
        ("step", "target"),
        [
            (s3_lifecycle_step("media", endpoint="http://store.example"), "forze_s3:media"),
            (
                s3_lifecycle_step("archive", endpoint="http://store.example", client=S3Client()),
                "forze_s3:archive",
            ),
            (sqs_lifecycle_step("jobs", endpoint="http://queue.example"), "forze_sqs:jobs"),
            (
                sagemaker_inference_lifecycle_step(
                    endpoint_url="http://sm.example", name="scoring"
                ),
                "forze_inference:scoring",
            ),
        ],
        ids=["s3", "s3-own-client", "sqs", "sagemaker"],
    )
    async def test_the_step_judges_under_its_own_name(self, step: Any, target: str) -> None:
        provided = {
            "transport.guard": _ENFORCING,
            "s3_client": S3Client(),
            "sqs_client": SQSClient(),
            "sagemaker_runtime_client": SageMakerRuntimeClient(),
        }
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: provided[key.name]

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == target

    def test_a_tenant_endpoint_is_its_own_leg(self) -> None:
        common: dict[str, Any] = {"secrets": MagicMock(), "secret_ref_for_tenant": {}}
        s3 = RoutedS3Client(
            tenant_provider=lambda: None,
            botocore_config=S3Config(proxies={"https": "http://p:3128"}),
            **common,
        )
        sqs = RoutedSQSClient(tenant_provider=lambda: None, botocore_config=SQSConfig(), **common)
        sagemaker = RoutedSageMakerRuntimeClient(tenant_provider=lambda: None, **common)

        s3_leg = s3.transport_leg(MagicMock(endpoint="https://tenant-store.example"))
        sqs_leg = sqs.transport_leg(MagicMock(endpoint="http://tenant-queue.example"))
        sagemaker_leg = sagemaker.transport_leg(
            MagicMock(endpoint_url=None, region_name="eu-west-1")
        )

        assert (s3_leg.target, s3_leg.proxied) == ("forze_s3:RoutedS3Client", True)
        assert (sqs_leg.target, TransportGuard().findings(sqs_leg)) == (
            "forze_sqs:RoutedSQSClient",
            (PLAINTEXT,),
        )
        assert sagemaker_leg.target == "forze_inference:RoutedSageMakerRuntimeClient"
        assert sagemaker_leg.host == "runtime.sagemaker.eu-west-1.amazonaws.com"


# ....................... #


class TestAnOpenClient:
    async def test_s3(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(S3Client, "_S3Client__create_client_cm", lambda self: _NullClient())
        client = S3Client()
        await client.initialize("http://store.example")

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                "http://store.example", transport_guard=_ENFORCING, transport_target="forze_s3:s"
            )

        assert caught.value.details == {"target": "forze_s3:s", "rules": [PLAINTEXT]}

    async def test_sqs(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(SQSClient, "_SQSClient__create_client_cm", lambda self: _NullClient())
        client = SQSClient()
        await client.initialize("http://queue.example")

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                "http://queue.example", transport_guard=_ENFORCING, transport_target="forze_sqs:q"
            )

        assert caught.value.details == {"target": "forze_sqs:q", "rules": [PLAINTEXT]}

    async def test_sagemaker(self, monkeypatch: pytest.MonkeyPatch) -> None:
        session = MagicMock()
        session.return_value.client.return_value = _NullClient()
        monkeypatch.setattr(sagemaker_client_module.aioboto3, "Session", session)
        client = SageMakerRuntimeClient()
        await client.initialize(endpoint_url="http://sm.example")

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                endpoint_url="http://sm.example",
                transport_guard=_ENFORCING,
                transport_target="forze_inference:m",
            )

        assert caught.value.details == {"target": "forze_inference:m", "rules": [PLAINTEXT]}
        assert session.call_count == 1


class _NullClient:
    async def __aenter__(self) -> Any:
        return AsyncMock()

    async def __aexit__(self, *_: Any) -> None:
        return None


# ....................... #


_CANARY = "AKIA-canary-41c7"


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


async def _s3(url: str, guard: TransportGuard) -> None:
    client = S3Client()
    config = S3Config(retries={"max_attempts": 1})
    await client.initialize(url, _CANARY, SecretStr("s"), config, transport_guard=guard)

    try:
        async with client.client() as raw:
            await raw.list_buckets()

    finally:
        await client.close()


async def _sqs(url: str, guard: TransportGuard) -> None:
    client = SQSClient()
    await client.initialize(
        url, _CANARY, SecretStr("s"), region_name="eu-west-1", transport_guard=guard
    )

    try:
        async with client.client() as raw:
            await raw.list_queues()

    finally:
        await client.close()


async def _sagemaker(url: str, guard: TransportGuard) -> None:
    client = SageMakerRuntimeClient()
    await client.initialize(
        endpoint_url=url,
        region_name="eu-west-1",
        access_key_id=_CANARY,
        secret_access_key=SecretStr("s"),
        transport_guard=guard,
    )

    try:
        await client.invoke_endpoint("e", body=b"{}")

    finally:
        await client.close()


_BODIES = {_s3: b"<ListAllMyBucketsResult/>", _sqs: b"{}", _sagemaker: b"{}"}


@pytest.fixture(params=[_s3, _sqs, _sagemaker], ids=["s3", "sqs", "sagemaker"])
def call(request: pytest.FixtureRequest) -> Any:
    return request.param


class TestRealPeers:
    """Each client signs a request with a canary key id, which only a verified peer may read."""

    async def test_the_ca_bundle_verifies_a_good_peer(
        self, call: Any, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("AWS_CA_BUNDLE", pki.ca_file)

        with TlsPeer(mode="good", pki=pki, body=_BODIES[call]) as peer:
            await call(peer.url, _enforcing())

        assert _CANARY.encode() in peer.received

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(
        self, call: Any, mode: Any, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("AWS_CA_BUNDLE", pki.ca_file)
        monkeypatch.setenv("AWS_MAX_ATTEMPTS", "1")

        with TlsPeer(mode=mode, pki=pki) as peer:
            with pytest.raises(Exception):  # noqa: B017  # each client maps the failure its own way
                await call(peer.url, _enforcing())

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_tls13_floor_is_refused_before_the_peer_accepts(
        self, call: Any, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("AWS_CA_BUNDLE", pki.ca_file)

        with TlsPeer(mode="tls12", pki=pki) as peer, pytest.raises(CoreException) as caught:
            await call(peer.url, _enforcing(min_tls=TlsFloor.TLS1_3))

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0

    async def test_verification_turned_off_is_refused_before_the_peer_accepts(
        self, call: Any, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("AWS_CA_BUNDLE", "")

        with TlsPeer(mode="untrusted", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                await call(peer.url, _enforcing())

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0

    async def test_a_plaintext_peer_is_refused_before_it_accepts(self, call: Any, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                await call(peer.url, _enforcing())

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
