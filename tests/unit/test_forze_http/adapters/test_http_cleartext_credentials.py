"""An operation that sends a credential goes only to an https or loopback destination.

# covers: forze_http.adapters.http_service
# covers: forze_http.execution.deps.configs

``HttpOperationSpec(sends_credential=True)`` marks a request whose body carries a credential —
an OAuth token request's client secret, a refresh token. The adapter refuses to send it over
plaintext ``http`` to any other host, static or tenant-routed, unless the service opts in with
``allow_cleartext_credentials=True``; the opt-in warns at wiring and is a posture finding.
"""

from __future__ import annotations

from unittest.mock import MagicMock
from uuid import UUID

import httpx
import pytest
from pydantic import BaseModel

from forze.application.contracts.http import HttpOperationSpec, HttpServiceSpec
from forze.application.contracts.secrets import SecretRef
from forze.application.integrations.http import build_http_service_spec
from forze.application.integrations.http.descriptors import BaseHttpIntegration, async_http_op
from forze.base.exceptions import CoreException, ExceptionKind
from forze_http import HttpDepsModule
from forze_http.adapters.http_service import HttpServiceAdapter
from forze_http.execution.deps import configs
from forze_http.execution.deps.configs import HttpServiceConfig
from forze_http.kernel.client import HttpClient, RoutedHttpClient
from forze_http.kernel.client.routing_credentials import HttpRoutingCredentials

pytestmark = pytest.mark.unit

# ----------------------- #

_PLAIN = "http://provider.example"
_TENANT = UUID("00000000-0000-0000-0000-000000000001")


class TokenArgs(BaseModel):
    client_secret: str


class TokenReply(BaseModel):
    access_token: str


def _spec() -> HttpServiceSpec:
    return HttpServiceSpec(
        name="provider",
        operations={
            "token": HttpOperationSpec(
                name="token",
                method="POST",
                path="/oauth/token",
                args_type=TokenArgs,
                return_type=TokenReply,
                body_encoding="form",
                sends_credential=True,
            ),
            "profile": HttpOperationSpec(
                name="profile",
                method="POST",
                path="/v1/profile",
                args_type=TokenArgs,
                return_type=TokenReply,
            ),
        },
    )


def _recording(sent: list[httpx.Request]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request)

        return httpx.Response(200, json={"access_token": "at"})

    return httpx.MockTransport(handler)


async def _static(base_url: str, sent: list[httpx.Request], **config: bool) -> HttpServiceAdapter:
    client = HttpClient()
    await client.initialize(base_url=base_url, transport=_recording(sent))

    return HttpServiceAdapter(
        client=client,
        config=HttpServiceConfig(base_url=base_url, **config),
        spec=_spec(),
    )


def _assert_refused(error: CoreException) -> None:
    assert error.kind is ExceptionKind.CONFIGURATION
    assert error.code == "http_cleartext_credential"
    # The destination's origin names what to fix; the credential is never in the message.
    assert "provider.example" in error.summary or "tenant.example" in error.summary
    assert "s3cret" not in error.summary


# ....................... #


class TestStaticService:
    async def test_a_credential_over_plaintext_http_is_refused(self) -> None:
        sent: list[httpx.Request] = []
        adapter = await _static(_PLAIN, sent)

        with pytest.raises(CoreException) as excinfo:
            await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        _assert_refused(excinfo.value)
        assert sent == []

    async def test_a_streamed_credential_over_plaintext_http_is_refused(self) -> None:
        sent: list[httpx.Request] = []
        adapter = await _static(_PLAIN, sent)

        with pytest.raises(CoreException) as excinfo:
            async for _chunk in adapter.stream("token", TokenArgs(client_secret="s3cret")):
                pass

        _assert_refused(excinfo.value)
        assert sent == []

    @pytest.mark.parametrize(
        "base_url",
        ["https://provider.example", "http://127.0.0.1:8080", "http://localhost", "http://[::1]"],
        ids=["https", "loopback-v4", "localhost", "loopback-v6"],
    )
    async def test_a_credential_goes_to_https_or_loopback(self, base_url: str) -> None:
        sent: list[httpx.Request] = []
        adapter = await _static(base_url, sent)

        reply = await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        assert isinstance(reply, TokenReply)
        assert len(sent) == 1

    async def test_an_operation_without_a_credential_is_unaffected(self) -> None:
        sent: list[httpx.Request] = []
        adapter = await _static(_PLAIN, sent)

        await adapter.invoke("profile", TokenArgs(client_secret="not declared as one"))

        assert len(sent) == 1

    async def test_the_opt_in_sends_it(self) -> None:
        sent: list[httpx.Request] = []
        adapter = await _static(_PLAIN, sent, allow_cleartext_credentials=True)

        await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        assert len(sent) == 1


class TestTheOptIn:
    def test_it_warns_at_wiring(self, monkeypatch: pytest.MonkeyPatch) -> None:
        spy = MagicMock()
        monkeypatch.setattr(configs, "logger", spy)

        HttpServiceConfig(base_url=_PLAIN, allow_cleartext_credentials=True)

        spy.warning.assert_called_once()
        assert "cleartext_credentials" in str(spy.warning.call_args)

    def test_it_is_a_posture_finding(self) -> None:
        module = HttpDepsModule(
            client=HttpClient(),
            services={"provider": HttpServiceConfig(base_url=_PLAIN, allow_cleartext_credentials=True)},
        )

        assert [f.target for f in module.posture_findings()] == ["http_service:provider"]

    def test_it_is_quiet_over_https(self, monkeypatch: pytest.MonkeyPatch) -> None:
        spy = MagicMock()
        monkeypatch.setattr(configs, "logger", spy)

        config = HttpServiceConfig(base_url="https://provider.example", allow_cleartext_credentials=True)

        spy.warning.assert_not_called()
        assert not config.sends_secrets_in_cleartext


# ....................... #


class _TenantSecrets:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url

    async def resolve_str(self, ref: SecretRef) -> str:
        return f'{{"base_url": "{self.base_url}"}}'

    async def exists(self, ref: SecretRef) -> bool:
        return True


async def _routed(tenant_url: str, sent: list[httpx.Request], **config: bool) -> HttpServiceAdapter:
    routed = RoutedHttpClient(
        secrets=_TenantSecrets(tenant_url),
        secret_ref_for_tenant={_TENANT: SecretRef(path="tenants/provider")},
        tenant_provider=lambda: _TENANT,
    )

    async def initialize_client(tenant_id: UUID, creds: HttpRoutingCredentials) -> HttpClient:
        client = HttpClient()
        await client.initialize(creds.base_url, transport=_recording(sent))

        return client

    routed.initialize_client = initialize_client  # type: ignore[method-assign]
    await routed.startup()

    return HttpServiceAdapter(
        client=routed,
        config=HttpServiceConfig(tenant_aware=True, **config),
        spec=_spec(),
    )


class TestTenantRoutedService:
    async def test_a_credential_to_a_plaintext_tenant_url_is_refused(self) -> None:
        sent: list[httpx.Request] = []
        adapter = await _routed("http://tenant.example", sent)

        try:
            with pytest.raises(CoreException) as excinfo:
                await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        finally:
            await adapter.client.close()

        _assert_refused(excinfo.value)
        assert sent == []

    @pytest.mark.parametrize(
        ("tenant_url", "config"),
        [("https://tenant.example", {}), ("http://tenant.example", {"allow_cleartext_credentials": True})],
        ids=["https", "opt-in"],
    )
    async def test_a_credential_to_an_https_or_opted_in_tenant_url_is_sent(
        self, tenant_url: str, config: dict[str, bool]
    ) -> None:
        sent: list[httpx.Request] = []
        adapter = await _routed(tenant_url, sent, **config)

        try:
            await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        finally:
            await adapter.client.close()

        assert [str(r.url) for r in sent] == [f"{tenant_url}/oauth/token"]


# ....................... #


class _Provider(BaseHttpIntegration):
    token = async_http_op(
        method="POST",
        path="/oauth/token",
        request=TokenArgs,
        response=TokenReply,
        body_encoding="form",
        sends_credential=True,
    )


def test_the_descriptor_carries_the_declaration() -> None:
    spec = build_http_service_spec(_Provider, name="provider")

    assert spec.operations["token"].sends_credential is True
