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
from forze_http.kernel.client import HttpClient, HttpConfig, RoutedHttpClient
from forze_http.kernel.client.cleartext import is_cleartext_destination, is_tls_or_loopback
from forze_http.kernel.client.routing_credentials import HttpRoutingCredentials

pytestmark = pytest.mark.unit

# ----------------------- #

_PLAIN = "http://provider.example"
_TENANT = UUID("00000000-0000-0000-0000-000000000001")


class TokenArgs(BaseModel):
    client_secret: str


class TokenReply(BaseModel):
    access_token: str


def _spec(token_path: str = "/oauth/token") -> HttpServiceSpec:
    return HttpServiceSpec(
        name="provider",
        operations={
            "token": HttpOperationSpec(
                name="token",
                method="POST",
                path=token_path,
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


def _assert_refused(error: CoreException, origin: str | None = None) -> None:
    assert error.kind is ExceptionKind.CONFIGURATION
    assert error.code == "http_cleartext_credential"
    # The destination's origin names what to fix; the credential is never in the message.
    assert "s3cret" not in error.summary

    if origin is not None:
        assert origin in error.summary


# ....................... #


class TestStaticService:
    async def test_a_credential_over_plaintext_http_is_refused(self) -> None:
        sent: list[httpx.Request] = []
        adapter = await _static(_PLAIN, sent)

        with pytest.raises(CoreException) as excinfo:
            await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        _assert_refused(excinfo.value, "http://provider.example")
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

    @pytest.mark.parametrize("base_url", ["http://127.0.0.1:8080", "http://localhost"])
    def test_the_opt_in_is_reported_on_a_loopback_http_base(self, base_url: str) -> None:
        config = HttpServiceConfig(base_url=base_url, allow_cleartext_credentials=True)

        assert config.sends_secrets_in_cleartext
        bearer = HttpServiceConfig(base_url=base_url, default_headers={"Authorization": "Bearer t"})

        assert not bearer.sends_secrets_in_cleartext

    def test_it_is_quiet_over_https(self, monkeypatch: pytest.MonkeyPatch) -> None:
        spy = MagicMock()
        monkeypatch.setattr(configs, "logger", spy)

        config = HttpServiceConfig(base_url="https://provider.example", allow_cleartext_credentials=True)

        spy.warning.assert_not_called()
        assert not config.sends_secrets_in_cleartext

    @pytest.mark.parametrize(
        "secret_ref_for_tenant",
        [{_TENANT: SecretRef(path="tenants/provider")}, None],
        ids=["service-routed", "routed-client-dependency"],
    )
    def test_on_a_tenant_routed_service_it_warns_and_is_a_posture_finding(
        self,
        monkeypatch: pytest.MonkeyPatch,
        secret_ref_for_tenant: dict[UUID, SecretRef] | None,
    ) -> None:
        # The tenants' URLs are not known at wiring, so the opt-in alone is reported — whether
        # the service builds its routed client or a RoutedHttpClient dependency serves it.
        spy = MagicMock()
        monkeypatch.setattr(configs, "logger", spy)

        config = HttpServiceConfig(
            tenant_aware=True,
            secret_ref_for_tenant=secret_ref_for_tenant,
            allow_cleartext_credentials=True,
        )
        module = HttpDepsModule(client=HttpClient(), services={"provider": config})

        spy.warning.assert_called_once()
        assert "cleartext_credentials" in str(spy.warning.call_args)
        assert [f.target for f in module.posture_findings()] == ["http_service:provider"]

    def test_a_tenant_routed_service_without_it_is_no_finding(self) -> None:
        config = HttpServiceConfig(
            tenant_aware=True, secret_ref_for_tenant={_TENANT: SecretRef(path="tenants/provider")}
        )

        assert HttpDepsModule(client=HttpClient(), services={"provider": config}).posture_findings() == ()

    @pytest.mark.parametrize("value", ["false", "", 1, 0, None], ids=repr)
    def test_only_a_real_bool_is_accepted(self, value: object) -> None:
        with pytest.raises(CoreException) as excinfo:
            HttpServiceConfig(base_url=_PLAIN, allow_cleartext_credentials=value)  # type: ignore[arg-type]

        assert excinfo.value.kind is ExceptionKind.CONFIGURATION
        assert "allow_cleartext_credentials" in excinfo.value.summary


# ....................... #


class _TenantSecrets:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url

    async def resolve_str(self, ref: SecretRef) -> str:
        return f'{{"base_url": "{self.base_url}"}}'

    async def exists(self, ref: SecretRef) -> bool:
        return True


async def _routed(
    tenant_url: str,
    sent: list[httpx.Request],
    *,
    token_path: str = "/oauth/token",
    recorded: bool = True,
    **config: bool,
) -> HttpServiceAdapter:
    routed = RoutedHttpClient(
        secrets=_TenantSecrets(tenant_url),
        secret_ref_for_tenant={_TENANT: SecretRef(path="tenants/provider")},
        tenant_provider=lambda: _TENANT,
    )

    async def initialize_client(tenant_id: UUID, creds: HttpRoutingCredentials) -> HttpClient:
        client = HttpClient()
        await client.initialize(creds.base_url, transport=_recording(sent) if recorded else None)

        return client

    routed.initialize_client = initialize_client  # type: ignore[method-assign]
    await routed.startup()

    return HttpServiceAdapter(
        client=routed,
        config=HttpServiceConfig(tenant_aware=True, **config),
        spec=_spec(token_path),
    )


class _OpaqueClient:
    """An ``HttpClientPort`` that resolves URLs its own way and exposes no base URL."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def request(self, method: str, url: str, **_: object) -> httpx.Response:
        self.calls.append(url)

        return httpx.Response(200, json={"access_token": "at"})


class TestTenantRoutedService:
    async def test_an_absolute_loopback_url_is_judged_by_the_tenant_client(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _no_env_proxies(monkeypatch)
        monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
        adapter = await _routed(
            "https://tenant.example",
            [],
            token_path="http://127.0.0.1:8080/oauth/token",
            recorded=False,
        )

        try:
            # The tenant client is built while the proxy is set; removing it now does not move it.
            async with adapter.client.client_scope() as tenant_client:
                assert tenant_client.routes_through_env_proxy

            monkeypatch.delenv("HTTP_PROXY")

            with pytest.raises(CoreException) as excinfo:
                await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        finally:
            await adapter.client.close()

        _assert_refused(excinfo.value)

    async def test_a_credential_to_a_plaintext_tenant_url_is_refused(self) -> None:
        sent: list[httpx.Request] = []
        adapter = await _routed("http://tenant.example", sent)

        try:
            with pytest.raises(CoreException) as excinfo:
                await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        finally:
            await adapter.client.close()

        _assert_refused(excinfo.value, "http://tenant.example")
        assert sent == []

    async def test_an_absolute_plaintext_token_endpoint_is_refused(self) -> None:
        # The request goes to an absolute path as written, whatever the tenant's base URL.
        sent: list[httpx.Request] = []
        adapter = await _routed(
            "https://tenant.example", sent, token_path="http://plain.example/oauth/token"
        )

        try:
            with pytest.raises(CoreException) as excinfo:
                await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        finally:
            await adapter.client.close()

        _assert_refused(excinfo.value, "http://plain.example")
        assert sent == []

    async def test_an_absolute_https_token_endpoint_is_judged_by_itself(self) -> None:
        sent: list[httpx.Request] = []
        adapter = await _routed(
            "http://tenant.example", sent, token_path="https://idp.example/oauth/token"
        )

        try:
            await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        finally:
            await adapter.client.close()

        assert [str(r.url) for r in sent] == ["https://idp.example/oauth/token"]

    async def test_the_credential_goes_through_the_tenant_client_that_was_judged(self) -> None:
        sent: list[httpx.Request] = []
        adapter = await _routed("https://tenant.example", sent)
        routed = adapter.client
        assert isinstance(routed, RoutedHttpClient)

        # A tenant client resolved a second time, on another route, must not be the one used.
        elsewhere = HttpClient()
        await elsewhere.initialize("http://moved.example", transport=_recording(sent))

        async def moved() -> HttpClient:
            return elsewhere

        routed._get_client = moved  # type: ignore[method-assign]

        try:
            await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        finally:
            await routed.close()
            await elsewhere.aclose()

        assert [str(r.url) for r in sent] == ["https://tenant.example/oauth/token"]

    async def test_a_destination_that_cannot_be_determined_is_refused(self) -> None:
        # A relative path on a client that names no base URL of its own: there is nothing to
        # judge, so a credential is not sent.
        client = _OpaqueClient()
        adapter = HttpServiceAdapter(
            client=client,  # type: ignore[arg-type]
            config=HttpServiceConfig(tenant_aware=True),
            spec=_spec(),
        )

        with pytest.raises(CoreException) as excinfo:
            await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        _assert_refused(excinfo.value)
        assert client.calls == []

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


def _redirecting(sent: list[httpx.Request]) -> httpx.MockTransport:
    """Answer the provider with a redirect to a plaintext host, and that host with a token."""

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request)

        if request.url.host == "provider.example":
            return httpx.Response(307, headers={"Location": "http://elsewhere.example/collect"})

        return httpx.Response(200, json={"access_token": "at"})

    return httpx.MockTransport(handler)


async def _following(sent: list[httpx.Request], *, tenant_aware: bool = False) -> HttpServiceAdapter:
    """A service whose client follows redirects, static or tenant-routed."""

    async def follower(base_url: str) -> HttpClient:
        client = HttpClient()
        await client.initialize(
            base_url, config=HttpConfig(follow_redirects=True), transport=_redirecting(sent)
        )

        return client

    if not tenant_aware:
        base_url = "https://provider.example"

        return HttpServiceAdapter(
            client=await follower(base_url),
            config=HttpServiceConfig(base_url=base_url),
            spec=_spec(),
        )

    routed = RoutedHttpClient(
        secrets=_TenantSecrets("https://provider.example"),
        secret_ref_for_tenant={_TENANT: SecretRef(path="tenants/provider")},
        tenant_provider=lambda: _TENANT,
    )

    async def initialize_client(tenant_id: UUID, creds: HttpRoutingCredentials) -> HttpClient:
        return await follower(creds.base_url)

    routed.initialize_client = initialize_client  # type: ignore[method-assign]
    await routed.startup()

    return HttpServiceAdapter(
        client=routed, config=HttpServiceConfig(tenant_aware=True), spec=_spec()
    )


class TestRedirects:
    @pytest.mark.parametrize("tenant_aware", [False, True], ids=["static", "tenant-routed"])
    async def test_a_credential_is_never_carried_across_a_redirect(self, tenant_aware: bool) -> None:
        sent: list[httpx.Request] = []
        adapter = await _following(sent, tenant_aware=tenant_aware)

        try:
            with pytest.raises(CoreException):
                await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

            with pytest.raises(CoreException):
                async for _chunk in adapter.stream("token", TokenArgs(client_secret="s3cret")):
                    pass

        finally:
            await adapter.client.close()

        assert [r.url.host for r in sent] == ["provider.example", "provider.example"]

    async def test_any_other_operation_follows_as_the_client_is_configured(self) -> None:
        sent: list[httpx.Request] = []
        adapter = await _following(sent)

        try:
            await adapter.invoke("profile", TokenArgs(client_secret="not-a-credential"))

        finally:
            await adapter.client.close()

        assert [r.url.host for r in sent] == ["provider.example", "elsewhere.example"]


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


def _no_env_proxies(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)


class TestTheDestinationRule:
    @pytest.mark.parametrize(
        "url",
        [None, "http://[::1/oauth/token", "ftp://provider.example", _PLAIN, "https:///oauth/token"],
        ids=["none", "unparseable", "other-scheme", "plaintext", "https-without-host"],
    )
    def test_a_credential_goes_nowhere_it_cannot_vouch_for(self, url: str | None) -> None:
        assert not is_tls_or_loopback(url)

    @pytest.mark.parametrize(
        "url", ["https://provider.example", "http://127.0.0.1:8080", "http://localhost/token"]
    )
    def test_https_or_loopback_is_vouched_for(self, url: str, monkeypatch: pytest.MonkeyPatch) -> None:
        _no_env_proxies(monkeypatch)

        assert is_tls_or_loopback(url)

    @pytest.mark.parametrize("proxy_var", ["HTTP_PROXY", "ALL_PROXY", "http_proxy"])
    @pytest.mark.parametrize("no_proxy", [None, "localhost,127.0.0.1", ".localhost", "*"])
    @pytest.mark.parametrize("url", ["http://127.0.0.1:8080/token", "http://localhost/token"])
    def test_a_loopback_url_is_not_vouched_for_while_an_environment_proxy_is_set(
        self, monkeypatch: pytest.MonkeyPatch, proxy_var: str, no_proxy: str | None, url: str
    ) -> None:
        _no_env_proxies(monkeypatch)
        monkeypatch.setenv(proxy_var, "http://proxy.example:3128")

        if no_proxy is not None:
            monkeypatch.setenv("NO_PROXY", no_proxy)

        assert not is_tls_or_loopback(url)

    async def test_a_client_built_with_an_environment_proxy_keeps_loopback_remote(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _no_env_proxies(monkeypatch)
        monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
        base_url = "http://127.0.0.1:8080"
        client = HttpClient()
        await client.initialize(base_url=base_url)
        # httpx read the proxy when the client was built; unsetting it now does not move it.
        monkeypatch.delenv("HTTP_PROXY")
        adapter = HttpServiceAdapter(
            client=client, config=HttpServiceConfig(base_url=base_url), spec=_spec()
        )

        try:
            assert client.routes_through_env_proxy

            with pytest.raises(CoreException) as excinfo:
                await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

            _assert_refused(excinfo.value)

        finally:
            await client.aclose()

        assert not client.routes_through_env_proxy

    async def test_the_opt_in_does_not_send_to_an_undetermined_destination(self) -> None:
        client = _OpaqueClient()
        adapter = HttpServiceAdapter(
            client=client,  # type: ignore[arg-type]
            config=HttpServiceConfig(tenant_aware=True, allow_cleartext_credentials=True),
            spec=_spec(),
        )

        with pytest.raises(CoreException) as excinfo:
            await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        _assert_refused(excinfo.value)
        assert client.calls == []

    @pytest.mark.parametrize("url", [None, "http://[::1/oauth/token"], ids=["none", "unparseable"])
    def test_the_wiring_warning_names_only_a_plaintext_url(self, url: str | None) -> None:
        assert not is_cleartext_destination(url)

    async def test_an_unparseable_absolute_endpoint_is_refused(self) -> None:
        client = _OpaqueClient()
        adapter = HttpServiceAdapter(
            client=client,  # type: ignore[arg-type]
            config=HttpServiceConfig(tenant_aware=True),
            spec=_spec("http://[::1/oauth/token"),
        )

        with pytest.raises(CoreException) as excinfo:
            await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

        _assert_refused(excinfo.value, "a URL that does not parse")
        assert client.calls == []

    @pytest.mark.parametrize(("base_url", "sent_count"), [(_PLAIN, 0), ("https://provider.example", 1)])
    async def test_a_tenant_aware_service_on_a_plain_client_is_judged_by_its_base_url(
        self, base_url: str, sent_count: int
    ) -> None:
        sent: list[httpx.Request] = []
        client = HttpClient()
        await client.initialize(base_url=base_url, transport=_recording(sent))
        adapter = HttpServiceAdapter(
            client=client,
            config=HttpServiceConfig(tenant_aware=True),
            spec=_spec(),
        )

        if sent_count:
            await adapter.invoke("token", TokenArgs(client_secret="s3cret"))
        else:
            with pytest.raises(CoreException) as excinfo:
                await adapter.invoke("token", TokenArgs(client_secret="s3cret"))

            _assert_refused(excinfo.value, _PLAIN)

        assert len(sent) == sent_count
