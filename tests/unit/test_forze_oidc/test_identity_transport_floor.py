"""Identity plane outbound legs: each is admitted before its client opens, and real TLS peers."""

from __future__ import annotations

import json
import ssl
from typing import Any, cast
from unittest.mock import MagicMock

import httpx
import pytest
from jwt import PyJWKClientConnectionError

from forze.application.contracts.authn import AccessTokenCredentials, AuthnSpec
from forze.application.contracts.transport import (
    LOCAL_UNDECLARED,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportGuardDepKey,
    TransportPolicy,
)
from forze.application.contracts.transport import guard as guard_module
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException
from forze_identity import _transport
from forze_identity.builtin.idp import _exchange
from forze_identity.builtin.idp._exchange import oidc_code_exchange
from forze_identity.builtin.idp.vk import verifier as vk_verifier
from forze_identity.builtin.idp.vk import VkPublicInfoTokenVerifier
from forze_identity.oidc import (
    BasicClientAuth,
    ConfigurableIntrospectionVerifier,
    ConfigurableOidcIdpVerifier,
    ConfigurableWhoamiVerifier,
    IntrospectionConfig,
    JwksKeyProvider,
    OidcIdpPreset,
    WhoamiConfig,
    fetch_oidc_configuration,
)
from forze_identity.oidc import discovery, introspection, whoami
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

ISSUER = "https://idp.example"
CANARY = "canary-77ab0c"


@pytest.fixture(autouse=True)
def spy(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    logger = MagicMock()
    monkeypatch.setattr(guard_module, "logger", logger)

    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)

    return logger


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**kwargs: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **kwargs), production=True)


def _ctx(guard: TransportGuard) -> ExecutionContext:
    ctx = MagicMock()
    ctx.deps.exists.side_effect = lambda key: key is TransportGuardDepKey
    ctx.deps.provide.side_effect = lambda key: guard

    return cast(ExecutionContext, ctx)


class _Counting:
    def __init__(self) -> None:
        self.calls = 0

    def transport(self) -> httpx.MockTransport:
        def handler(request: httpx.Request) -> httpx.Response:
            self.calls += 1

            return httpx.Response(200, json={})

        return httpx.MockTransport(handler)


# ....................... #


class TestAdmittedBeforeAnyRequest:
    async def test_an_injected_discovery_transport_is_undetermined_and_refused(self) -> None:
        seen = _Counting()

        with pytest.raises(CoreException) as caught:
            await fetch_oidc_configuration(
                ISSUER, transport=seen.transport(), transport_guard=_enforcing()
            )

        assert caught.value.details == {
            "target": "forze_identity:oidc_discovery",
            "rules": [UNDETERMINED],
        }
        assert seen.calls == 0

    async def test_a_plaintext_loopback_issuer_is_undeclared_local(self) -> None:
        with pytest.raises(CoreException) as caught:
            await fetch_oidc_configuration("http://127.0.0.1:1", transport_guard=_enforcing())

        assert caught.value.details["rules"] == [LOCAL_UNDECLARED]

    async def test_introspection_takes_the_scope_s_guard_from_its_factory(self) -> None:
        seen = _Counting()
        factory = ConfigurableIntrospectionVerifier(
            config=IntrospectionConfig(
                endpoint=f"{ISSUER}/introspect",
                issuer=ISSUER,
                audience="api",
                client_auth=BasicClientAuth(client_id="rs", client_secret="rs-pass"),
            )
        )
        verifier = factory(_ctx(_enforcing()), cast(AuthnSpec, None))
        object.__setattr__(verifier, "transport", seen.transport())

        with pytest.raises(CoreException) as caught:
            await verifier.verify_token(AccessTokenCredentials(token=CANARY))

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details["target"] == "forze_identity:introspection"
        assert seen.calls == 0

    async def test_whoami_takes_the_scope_s_guard_from_its_factory(self) -> None:
        seen = _Counting()
        factory = ConfigurableWhoamiVerifier(
            config=WhoamiConfig(
                endpoint=f"{ISSUER}/sessions/whoami", issuer=ISSUER, credential_style="x_session_token"
            )
        )
        verifier = factory(_ctx(_enforcing()), cast(AuthnSpec, None))
        object.__setattr__(verifier, "transport", seen.transport())

        with pytest.raises(CoreException) as caught:
            await verifier.verify_token(AccessTokenCredentials(token=CANARY))

        assert caught.value.details["target"] == "forze_identity:whoami"
        assert seen.calls == 0

    async def test_the_vk_verifier_is_judged_before_its_post(self) -> None:
        seen = _Counting()
        verifier = VkPublicInfoTokenVerifier(
            client_id="vk-app", transport=seen.transport(), transport_guard=_enforcing()
        )

        with pytest.raises(CoreException) as caught:
            await verifier.verify_token(AccessTokenCredentials(token=CANARY))

        assert caught.value.details["target"] == "forze_identity:vk_public_info"
        assert seen.calls == 0

    async def test_an_exemption_admits_the_leg(self) -> None:
        seen = _Counting()
        guard = TransportGuard(
            policy=TransportPolicy(enforce=True),
            production=True,
            exempt=frozenset({"forze_identity:vk_public_info"}),
        )
        verifier = VkPublicInfoTokenVerifier(
            client_id="vk-app", transport=seen.transport(), transport_guard=guard
        )

        with pytest.raises(CoreException):
            await verifier.verify_token(AccessTokenCredentials(token=CANARY))

        assert seen.calls == 1

    def test_the_oidc_factory_hands_its_key_provider_the_scope_s_guard(self) -> None:
        guard = _enforcing()
        factory = ConfigurableOidcIdpVerifier(
            preset=OidcIdpPreset(issuer=ISSUER, jwks_uri=f"{ISSUER}/certs", audience="api")
        )

        verifier = factory(_ctx(guard), cast(AuthnSpec, None))

        provider = verifier.key_provider
        assert isinstance(provider, JwksKeyProvider)
        assert provider.transport_guard is guard


class TestAFactorySharedByTwoScopes:
    """A factory two runtimes resolve hands each a verifier under its own scope's guard."""

    @staticmethod
    def _factories() -> list[Any]:
        loopback = "http://127.0.0.1:1"

        return [
            ConfigurableIntrospectionVerifier(
                config=IntrospectionConfig(
                    endpoint=f"{loopback}/introspect",
                    issuer=ISSUER,
                    audience="api",
                    client_auth=BasicClientAuth(client_id="rs", client_secret="rs-pass"),
                )
            ),
            ConfigurableWhoamiVerifier(
                config=WhoamiConfig(
                    endpoint=f"{loopback}/whoami", issuer=ISSUER, credential_style="x_session_token"
                )
            ),
        ]

    @pytest.mark.parametrize("which", [0, 1], ids=["introspection", "whoami"])
    async def test_a_later_scope_does_not_lend_an_earlier_one_its_guard(self, which: int) -> None:
        factory = self._factories()[which]
        enforced = factory(_ctx(_enforcing()), cast(AuthnSpec, None))
        reporting = factory(_ctx(TransportGuard()), cast(AuthnSpec, None))

        with pytest.raises(CoreException) as caught:
            await enforced.verify_token(AccessTokenCredentials(token=CANARY))

        assert caught.value.details["rules"] == [LOCAL_UNDECLARED]
        # The verdict cache is still the factory's one.
        assert enforced.cache is reporting.cache

    def test_each_scope_s_key_set_client_is_admitted_under_its_own_guard(self) -> None:
        factory = ConfigurableOidcIdpVerifier(
            preset=OidcIdpPreset(issuer=ISSUER, jwks_uri="http://127.0.0.1:1/certs", audience="api")
        )
        reporting = factory(_ctx(TransportGuard()), cast(AuthnSpec, None))
        enforced = factory(_ctx(_enforcing()), cast(AuthnSpec, None))

        with pytest.raises(CoreException) as caught:
            enforced.key_provider.get_signing_key("x.y.z")

        assert caught.value.details["rules"] == [LOCAL_UNDECLARED]
        # The same scope's guard gets the same verifier, and with it the same key-set cache.
        assert factory(_ctx(TransportGuard()), cast(AuthnSpec, None)) is reporting


class _Stop(BaseException):
    pass


class TestTheContextBase:
    def test_the_helper_starts_from_the_client_library_s_default(self) -> None:
        built: list[object] = []

        def default() -> ssl.SSLContext:
            built.append(1)

            return ssl.create_default_context()

        _transport.admit_url(
            ISSUER,
            target="forze_identity:t",
            guard=TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3)),
            injected=False,
            driver_default=default,
        )

        assert built == [1]

    def test_the_admitted_leg_trusts_what_the_client_library_trusts(self) -> None:
        evidence = MagicMock()

        def default() -> ssl.SSLContext:
            return ssl.create_default_context()

        _transport.admit_url(
            ISSUER,
            target="forze_identity:t",
            guard=TransportGuard(evidence=evidence),
            injected=False,
            driver_default=default,
        )

        assert evidence.admitted.call_args.args[0].driver_default is default

    @pytest.mark.parametrize(
        "module", [_exchange, vk_verifier, introspection, whoami, discovery], ids=lambda m: m.__name__
    )
    async def test_each_httpx_leg_starts_from_httpx_s_own_default(
        self, module: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen: dict[str, Any] = {}

        def admit(*args: Any, **kwargs: Any) -> None:
            seen.update(kwargs)
            raise _Stop

        monkeypatch.setattr(module, "admit_url", admit)
        guard = TransportGuard()
        credentials = AccessTokenCredentials(token=CANARY)

        with pytest.raises(_Stop):
            if module is _exchange:
                await oidc_code_exchange(
                    token_endpoint=f"{ISSUER}/token",
                    data={},
                    headers={},
                    provider="Test",
                    error_code="test_exchange_failed",
                    timeout=5,
                    transport_guard=guard,
                )

            elif module is vk_verifier:
                await VkPublicInfoTokenVerifier(client_id="vk-app", transport_guard=guard).verify_token(
                    credentials
                )

            elif module is introspection:
                config = IntrospectionConfig(
                    endpoint=f"{ISSUER}/introspect",
                    issuer=ISSUER,
                    audience="api",
                    client_auth=BasicClientAuth(client_id="rs", client_secret="rs-pass"),
                )
                factory = ConfigurableIntrospectionVerifier(config=config)
                await factory(_ctx(guard), cast(AuthnSpec, None)).verify_token(credentials)

            elif module is whoami:
                config = WhoamiConfig(
                    endpoint=f"{ISSUER}/sessions/whoami", issuer=ISSUER, credential_style="x_session_token"
                )
                factory = ConfigurableWhoamiVerifier(config=config)
                await factory(_ctx(guard), cast(AuthnSpec, None)).verify_token(credentials)

            else:
                await fetch_oidc_configuration(ISSUER, transport_guard=guard)

        assert seen["driver_default"] is httpx.create_ssl_context


# ....................... #


class TestRealPeers:
    async def test_the_code_exchange_verifies_with_the_policy_ca(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            payload = await oidc_code_exchange(
                token_endpoint=f"{peer.url}/token",
                data={"code": CANARY},
                headers={"X-Canary": CANARY},
                provider="Test",
                error_code="test_exchange_failed",
                timeout=5,
                transport_guard=_enforcing(ca_file=pki.ca_file),
            )

        assert payload == {}
        assert CANARY.encode() in peer.received

    async def test_a_floor_alone_keeps_the_anchors_httpx_reads_from_the_environment(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SSL_CERT_FILE", pki.ca_file)

        with TlsPeer(mode="good", pki=pki) as peer:
            payload = await oidc_code_exchange(
                token_endpoint=f"{peer.url}/token",
                data={"code": CANARY},
                headers={},
                provider="Test",
                error_code="test_exchange_failed",
                timeout=5,
                transport_guard=_enforcing(min_tls=TlsFloor.TLS1_3),
            )

        assert payload == {}

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_the_code_exchange_sends_nothing_to_a_bad_peer(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer:
            with pytest.raises(CoreException):
                await oidc_code_exchange(
                    token_endpoint=f"{peer.url}/token",
                    data={"code": CANARY},
                    headers={"X-Canary": CANARY},
                    provider="Test",
                    error_code="test_exchange_failed",
                    timeout=5,
                    transport_guard=_enforcing(ca_file=pki.ca_file),
                )

        assert bytes(peer.received) == b""

    async def test_a_plaintext_token_endpoint_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                await oidc_code_exchange(
                    token_endpoint=f"{peer.url.replace('localhost', '127.0.0.1')}/token",
                    data={"code": CANARY},
                    headers={"X-Canary": CANARY},
                    provider="Test",
                    error_code="test_exchange_failed",
                    timeout=5,
                    transport_guard=_enforcing(),
                )

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0

    def _jwks(self, peer: TlsPeer, guard: TransportGuard) -> Any:
        provider = JwksKeyProvider(jwks_uri=f"{peer.url}/certs", transport_guard=guard)

        return provider._require_client().fetch_data()

    def test_the_jwks_client_verifies_with_the_policy_ca(self, pki: Pki) -> None:
        body = json.dumps({"keys": [{"kty": "oct", "k": "c2VjcmV0", "kid": "k1"}]}).encode()

        with TlsPeer(mode="good", pki=pki, body=body) as peer:
            data = self._jwks(peer, _enforcing(ca_file=pki.ca_file))

        assert data["keys"][0]["kid"] == "k1"

    def test_without_the_policy_ca_the_jwks_client_keeps_the_system_store(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            with pytest.raises(PyJWKClientConnectionError):
                self._jwks(peer, TransportGuard())

        assert bytes(peer.received) == b""

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    def test_the_jwks_client_sends_nothing_to_a_bad_peer(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer:
            with pytest.raises(PyJWKClientConnectionError):
                self._jwks(peer, _enforcing(ca_file=pki.ca_file))

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    def test_the_jwks_client_holds_a_tls13_floor(self, pki: Pki) -> None:
        with TlsPeer(mode="tls12", pki=pki) as peer:
            with pytest.raises(PyJWKClientConnectionError):
                self._jwks(peer, _enforcing(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3))

        assert bytes(peer.received) == b""

    def test_a_plaintext_jwks_uri_is_refused_when_the_client_is_created(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                self._jwks(peer, _enforcing())

        assert caught.value.details == {"target": "forze_identity:jwks", "rules": [LOCAL_UNDECLARED]}
        assert peer.accepts == 0
