"""KMS legs: AWS over aiobotocore, GCP and Yandex Cloud over gRPC, admitted before a client opens."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze.application.contracts.transport import (
    FLOOR_BELOW,
    LOCAL_UNDECLARED,
    PLAINTEXT,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_kms.aws.execution.lifecycle import awskms_lifecycle_step
from forze_kms.aws.kernel import transport as aws_transport
from forze_kms.aws.kernel.client import AwsKmsClient
from forze_kms.aws.kernel.client import client as aws_client_module
from forze_kms.gcp.kernel import transport as gcp_transport
from forze_kms.gcp.kernel.client import GcpKmsClient
from forze_kms.gcp.kernel.client import client as gcp_client_module
from forze_kms.yc.kernel import transport as yc_transport
from forze_kms.yc.kernel.client import YcKmsClient, YcKmsConfig
from forze_kms.yc.kernel.client import client as yc_client_module

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_AWS_ENV = (
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT_URL_KMS",
    "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    for name in _AWS_ENV:
        monkeypatch.delenv(name, raising=False)

    # No shared config file but the one a test writes.
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "aws-config"))


def _rules(derived: Any, *, production: bool = False, **policy: Any) -> tuple[str, ...]:
    return TransportGuard(policy=TransportPolicy(**policy), production=production).findings(derived)


# ....................... #


class TestAws:
    def test_the_regional_endpoint_is_https_with_its_hostname_check_undetermined(self) -> None:
        derived = aws_transport.leg(None, "eu-west-1", target="forze_kms:t")

        assert derived.host == "kms.eu-west-1.amazonaws.com"
        assert (derived.encrypted, derived.verifies_chain, derived.verifies_hostname) == (
            True,
            True,
            None,
        )
        assert _rules(derived) == (UNDETERMINED,)

    def test_without_a_region_the_endpoint_is_still_https(self) -> None:
        derived = aws_transport.leg(None, None, target="forze_kms:t")

        assert (derived.host, derived.encrypted) == (None, True)

    @pytest.mark.parametrize(
        ("endpoint", "env", "rules"),
        [
            ("http://kms.internal:4566", {}, (PLAINTEXT,)),
            (None, {"AWS_ENDPOINT_URL_KMS": "http://kms.internal:4566"}, (PLAINTEXT,)),
            (None, {"AWS_ENDPOINT_URL": "http://kms.internal:4566"}, (PLAINTEXT,)),
            (
                None,
                {
                    "AWS_ENDPOINT_URL": "http://kms.internal:4566",
                    "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true",
                    "AWS_REGION": "us-east-1",
                },
                (UNDETERMINED,),
            ),
        ],
    )
    def test_the_endpoint_comes_from_the_argument_then_the_environment(
        self,
        endpoint: str | None,
        env: dict[str, str],
        rules: tuple[str, ...],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        for name, value in env.items():
            monkeypatch.setenv(name, value)

        assert _rules(aws_transport.leg(endpoint, None, target="forze_kms:t")) == rules

    @pytest.mark.parametrize(
        ("config", "env"),
        [
            ("[default]\nendpoint_url = http://127.0.0.1:4566\n", {}),
            (
                "[default]\nservices = local\n\n[services local]\nkms =\n"
                "  endpoint_url = http://127.0.0.1:4566\n",
                {},
            ),
            (
                "[profile emulator]\nendpoint_url = http://127.0.0.1:4566\n",
                {"AWS_PROFILE": "emulator"},
            ),
            (
                "[default]\nendpoint_url = http://127.0.0.1:4566\n",
                {"AWS_ENDPOINT_URL_KMS": "https://kms.internal"},
            ),
            (
                "[default]\nendpoint_url = http://127.0.0.1:4566\n"
                "ignore_configured_endpoint_urls = true\n",
                {},
            ),
            ("", {"AWS_ENDPOINT_URL": "http://kms.internal:4566"}),
            ("", {}),
        ],
        ids=["profile", "services", "named-profile", "env-first", "ignored", "env", "none"],
    )
    def test_the_endpoint_is_the_one_botocore_resolves(
        self, config: str, env: dict[str, str], tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import botocore.session

        (tmp_path / "aws-config").write_text(config)

        for name, value in env.items():
            monkeypatch.setenv(name, value)

        resolved = (
            botocore.session.Session()
            .create_client(
                "kms",
                region_name="us-east-1",
                aws_access_key_id="k",
                aws_secret_access_key="s",
            )
            .meta.endpoint_url
        )

        assert aws_transport.endpoint_url(None, "us-east-1") == resolved

    def test_a_config_file_that_cannot_be_read_leaves_the_leg_undetermined(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("AWS_PROFILE", "missing")

        derived = aws_transport.leg(None, "us-east-1", target="forze_kms:t")

        assert derived.encrypted is None
        assert UNDETERMINED in _rules(derived)

    def test_a_loopback_emulator_is_a_local_leg(self) -> None:
        derived = aws_transport.leg("http://localhost:4566", None, target="forze_kms:t")

        assert _rules(derived) == ()
        assert _rules(derived, production=True) == (LOCAL_UNDECLARED,)

    def test_through_an_environment_proxy_the_chain_is_undetermined(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("HTTPS_PROXY", "http://proxy.internal:3128")

        derived = aws_transport.leg(None, "eu-west-1", target="forze_kms:t")

        assert (derived.proxied, derived.verifies_chain) == (True, None)

    async def test_a_refused_client_opens_no_session(self, monkeypatch: pytest.MonkeyPatch) -> None:
        session = MagicMock()
        monkeypatch.setattr(aws_client_module.aioboto3, "Session", session)

        with pytest.raises(CoreException) as caught:
            await AwsKmsClient().initialize(
                endpoint="http://kms.internal:4566", transport_guard=_ENFORCING
            )

        assert caught.value.details == {"target": "forze_kms:AwsKmsClient", "rules": [PLAINTEXT]}
        session.assert_not_called()

    async def test_the_step_judges_under_its_own_name(self) -> None:
        step = awskms_lifecycle_step("keys", endpoint="http://kms.internal:4566")
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else AwsKmsClient()
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_kms:keys"


class TestGcp:
    @pytest.mark.parametrize(
        ("endpoint", "emulator", "channel", "rules", "production_rules"),
        [
            (None, False, "tcp", (), ()),
            ("kms.example:443", False, "tcp", (), ()),
            ("localhost:8080", True, "loopback", (), (LOCAL_UNDECLARED,)),
            ("unix:/run/kms.sock", True, "unix", (), (LOCAL_UNDECLARED,)),
            ("kms-emulator:8080", True, "tcp", (PLAINTEXT,), (PLAINTEXT,)),
        ],
    )
    def test_facts_and_findings(
        self,
        endpoint: str | None,
        emulator: bool,
        channel: str,
        rules: tuple[str, ...],
        production_rules: tuple[str, ...],
    ) -> None:
        derived = gcp_transport.leg(endpoint, emulator=emulator, target="forze_kms:t")

        assert derived.channel == channel
        assert _rules(derived) == rules
        assert _rules(derived, production=True) == production_rules

    def test_a_tls13_floor_is_below_what_grpc_can_be_told(self) -> None:
        derived = gcp_transport.leg(None, emulator=False, target="forze_kms:t")

        assert _rules(derived, min_tls=TlsFloor.TLS1_3) == (FLOOR_BELOW,)

    async def test_a_refused_emulator_opens_no_channel(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        channel = MagicMock()
        monkeypatch.setattr(gcp_client_module.grpc.aio, "insecure_channel", channel)

        with pytest.raises(CoreException) as caught:
            await GcpKmsClient(allow_insecure_emulator=True).initialize(
                endpoint="kms-emulator:8080", transport_guard=_ENFORCING
            )

        assert caught.value.details == {"target": "forze_kms:GcpKmsClient", "rules": [PLAINTEXT]}
        channel.assert_not_called()


class TestYc:
    def test_the_sdk_s_channels_are_verified_tls(self) -> None:
        derived = yc_transport.leg(None, target="forze_kms:t")

        assert derived.host == "api.cloud.yandex.net"
        assert _rules(derived, production=True) == ()

    def test_an_endpoint_override_names_the_host(self) -> None:
        assert yc_transport.leg("api.example:443", target="forze_kms:t").host == "api.example"

    async def test_a_refused_client_builds_no_sdk(self, monkeypatch: pytest.MonkeyPatch) -> None:
        sdk = MagicMock()
        monkeypatch.setattr(yc_client_module.yandexcloud, "SDK", sdk)
        guard = TransportGuard(
            policy=TransportPolicy(enforce=True, min_tls=TlsFloor.TLS1_3), production=True
        )

        with pytest.raises(CoreException) as caught:
            await YcKmsClient().initialize(config=YcKmsConfig(), transport_guard=guard)

        assert caught.value.details == {"target": "forze_kms:YcKmsClient", "rules": [FLOOR_BELOW]}
        sdk.assert_not_called()


# ....................... #


class TestAnOpenClient:
    async def test_aws(self, monkeypatch: pytest.MonkeyPatch) -> None:
        session = MagicMock()
        monkeypatch.setattr(aws_client_module.aioboto3, "Session", session)
        client = AwsKmsClient()
        await client.initialize(endpoint="http://kms.internal:4566")

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                endpoint="http://kms.internal:4566",
                transport_guard=_ENFORCING,
                transport_target="forze_kms:aws",
            )

        assert caught.value.details == {"target": "forze_kms:aws", "rules": [PLAINTEXT]}
        assert session.call_count == 1

    async def test_gcp(self, monkeypatch: pytest.MonkeyPatch) -> None:
        channel = MagicMock()
        monkeypatch.setattr(gcp_client_module.grpc.aio, "insecure_channel", channel)
        monkeypatch.setattr(
            gcp_client_module, "KeyManagementServiceGrpcAsyncIOTransport", MagicMock()
        )
        monkeypatch.setattr(gcp_client_module, "KeyManagementServiceAsyncClient", MagicMock())
        client = GcpKmsClient()
        await client.initialize(endpoint="127.0.0.1:8080")

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                endpoint="127.0.0.1:8080",
                transport_guard=_ENFORCING,
                transport_target="forze_kms:gcp",
            )

        assert caught.value.details == {"target": "forze_kms:gcp", "rules": [LOCAL_UNDECLARED]}
        assert channel.call_count == 1

    async def test_yc(self, monkeypatch: pytest.MonkeyPatch) -> None:
        sdk = MagicMock()
        monkeypatch.setattr(yc_client_module.yandexcloud, "SDK", sdk)
        guard = TransportGuard(
            policy=TransportPolicy(enforce=True, min_tls=TlsFloor.TLS1_3), production=True
        )
        client = YcKmsClient()
        await client.initialize(config=YcKmsConfig())

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                config=YcKmsConfig(), transport_guard=guard, transport_target="forze_kms:yc"
            )

        assert caught.value.details == {"target": "forze_kms:yc", "rules": [FLOOR_BELOW]}
        assert sdk.call_count == 1
