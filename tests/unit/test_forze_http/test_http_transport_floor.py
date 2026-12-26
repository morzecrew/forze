"""httpx legs: derivation, the client's admission, the destination hook, and real TLS peers."""

from __future__ import annotations

import socket
from typing import Any
from unittest.mock import MagicMock
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID, uuid4

import httpx
import pytest
from pydantic import BaseModel

from forze.application.contracts.secrets import SecretRef
from forze.application.contracts.transport import (
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
    url_leg,
)
from forze.application.contracts.transport import guard as guard_module
from forze.application.contracts.transport.evidence import MAX_ORIGINS
from forze.application.execution import Exempt, ProductionPosture, build_runtime
from forze.base.exceptions import CoreException
from forze_http import HttpClientDepKey, http_lifecycle_step
from forze_http.execution.deps.configs import HttpServiceConfig
from forze_http.execution.deps.factories import ConfigurableHttpService
from forze_http.execution.deps.module import HttpDepsModule
from forze_http.kernel.client import HttpClient, HttpRoutingCredentials, RoutedHttpClient
from forze_http.kernel.client.client import _origin_url, _redact_url
from forze_http.kernel.client.port import HttpClientPort
from forze_http.kernel.client.transport import leg, policy_verify
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

CANARY = "canary-3d1f9e"


def _target() -> str:
    return f"forze_http:{uuid4().hex[:8]}"


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    logger = MagicMock()
    monkeypatch.setattr(guard_module, "logger", logger)

    return logger


@pytest.fixture(autouse=True)
def _no_env_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**kwargs: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **kwargs), production=True)


class _LegRecorder:
    """An evidence double that records every leg admitted."""

    def __init__(self) -> None:
        self.legs: list[Any] = []

    def strict_groups(self, target: str) -> tuple[str, ...] | None:
        return None

    def admitted(
        self,
        leg: Any,
        transport: Any,
        *,
        tenant: Any = None,
        owner: Any = None,
        context: Any = None,
        refusing: bool = False,
        alternative: bool = False,
    ) -> bool:
        self.legs.append(leg)
        return True

    def forget(self, owner: Any) -> None:
        pass

    def forget_admitted(self, owner: Any) -> None:
        pass


# ....................... #


class TestTheLeg:
    @pytest.fixture(autouse=True)
    def _offline(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def refuse(*args: object, **kwargs: object) -> None:
            raise AssertionError("a leg derivation touched the network")

        monkeypatch.setattr(socket.socket, "connect", refuse)
        monkeypatch.setattr(socket, "getaddrinfo", refuse)

    @pytest.mark.parametrize(
        ("url", "injected", "facts"),
        [
            ("https://api.example.com/v1", False, (True, True, True, TlsFloor.TLS1_2, "tcp")),
            ("http://api.example.com", False, (False, None, None, None, "tcp")),
            ("http://localhost:8080", False, (False, None, None, None, "loopback")),
            ("https://api.example.com", True, (None, None, None, None, "tcp")),
            ("http://api.example.com", True, (False, None, None, None, "tcp")),
            ("ftp://api.example.com", False, (None, None, None, None, "tcp")),
            ("https://[::1", False, (None, None, None, None, "tcp")),
        ],
        ids=["https", "http", "loopback-http", "injected-https", "injected-http", "ftp", "unparseable"],
    )
    def test_facts_per_url(self, url: str, injected: bool, facts: tuple[Any, ...]) -> None:
        derived = leg(url, target="forze_http:t", guard=TransportGuard(), injected=injected)

        assert (
            derived.encrypted,
            derived.verifies_chain,
            derived.verifies_hostname,
            derived.min_tls,
            derived.channel,
        ) == facts
        assert derived.policy_context is False

    def test_the_leg_carries_no_userinfo_path_or_query(self) -> None:
        derived = leg(
            "https://user:pw@api.example.com/v1?key=k", target="t:x", guard=TransportGuard(), injected=False
        )

        assert derived.host == "api.example.com"

    @pytest.mark.parametrize(
        ("url", "port"),
        [
            ("https://api.example.com/v1", 443),
            ("http://api.example.com", 80),
            ("https://api.example.com:8443", 8443),
            ("https://api.example.com:0", 0),
        ],
        ids=["https-default", "http-default", "explicit", "zero"],
    )
    def test_the_leg_carries_the_port_the_client_connects_to(self, url: str, port: int) -> None:
        derived = leg(url, target="t:x", guard=TransportGuard(), injected=False)

        assert derived.port == port

    def test_the_leg_trusts_what_httpx_trusts(self) -> None:
        derived = leg("https://api.example.com", target="t:x", guard=TransportGuard(), injected=False)

        assert derived.driver_default is httpx.create_ssl_context

    def test_a_plaintext_leg_is_plaintext_alone(self) -> None:
        derived = leg("http://api.example.com", target="t:x", guard=TransportGuard(), injected=True)

        assert TransportGuard().findings(derived) == (PLAINTEXT,)

    def test_an_injected_transport_is_undetermined(self) -> None:
        derived = leg("https://api.example.com", target="t:x", guard=TransportGuard(), injected=True)

        assert TransportGuard().findings(derived) == (UNDETERMINED,)

    def test_a_policy_that_asks_puts_the_handshake_on_its_context(self) -> None:
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))

        derived = leg("https://api.example.com", target="t:x", guard=guard, injected=False)

        assert derived.policy_context is True
        assert derived.min_tls is TlsFloor.TLS1_3

    def test_an_environment_proxy_is_recorded_and_makes_loopback_remote(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("HTTPS_PROXY", "http://proxy.internal:3128")

        derived = leg("https://localhost:8443", target="t:x", guard=TransportGuard(), injected=False)

        assert derived.proxied is True
        assert derived.channel == "tcp"
        # A transport forze did not build reads no environment proxy forze can see.
        injected = url_leg(
            "https://localhost", target="t:x", kind="http", policy=TransportPolicy(), injected=True
        )
        assert injected.proxied is False
        assert injected.channel == "loopback"


# ....................... #


class TestTheClient:
    async def test_a_refused_base_leg_opens_nothing(self) -> None:
        client = HttpClient()
        transport = httpx.MockTransport(lambda request: httpx.Response(200))

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                "http://api.example.com", transport=transport, transport_guard=_enforcing()
            )

        assert caught.value.code == TRANSPORT_REFUSED
        assert client.in_flight_requests() is None

    async def test_report_mode_warns_once_and_opens(self, spy: MagicMock) -> None:
        client = HttpClient()
        target = _target()

        await client.initialize("http://api.example.com", transport_target=target)

        try:
            assert client.in_flight_requests() == 0
            assert spy.warning.call_args.kwargs == spy.warning.call_args.kwargs | {
                "target": target,
                "rule": PLAINTEXT,
            }

        finally:
            await client.close()

    async def test_a_refusal_carries_no_value(self) -> None:
        with pytest.raises(CoreException) as caught:
            await HttpClient().initialize(
                "http://user:pw-9c1e@api-4471.example.com", transport_guard=_enforcing()
            )

        for text in (caught.value.summary, repr(caught.value.details)):
            assert "pw-9c1e" not in text
            assert "api-4471" not in text


class TestDestinations:
    def test_a_destination_origin_url_strips_userinfo(self) -> None:
        assert (
            _origin_url("https://user:secret@api.example.com:8443/v1?key=k")
            == "https://api.example.com:8443"
        )
        assert _origin_url("https://api.example.com:8443/v1") == "https://api.example.com:8443"

    def test_a_destination_origin_url_keeps_ipv6_brackets(self) -> None:
        origin = _origin_url("https://user:secret@[2001:db8::1]:8443/v1?key=k")

        assert origin == "https://[2001:db8::1]:8443"
        assert urlsplit(origin).hostname == "2001:db8::1"
        assert urlsplit(origin).port == 8443
        assert _origin_url("https://user@[2001:db8::1]/v1") == "https://[2001:db8::1]"

    @pytest.mark.parametrize(
        ("url", "redacted", "origin"),
        [
            (
                "https://user:secret@api.example.com:8443/v1?key=k",
                "https://api.example.com:8443/v1?key=k",
                "https://api.example.com:8443",
            ),
            (
                "https://api.example.com:8443/v1",
                "https://api.example.com:8443/v1",
                "https://api.example.com:8443",
            ),
            ("https://:@api.example.com/x", "https://api.example.com/x", "https://api.example.com"),
            (
                "https://user@api.example.com:0/x",
                "https://api.example.com:0/x",
                "https://api.example.com:0",
            ),
            (
                "https://user:secret@[2001:db8::1]:8443/v1?key=k",
                "https://[2001:db8::1]:8443/v1?key=k",
                "https://[2001:db8::1]:8443",
            ),
            (
                "https://user@[2001:db8::1]/x",
                "https://[2001:db8::1]/x",
                "https://[2001:db8::1]",
            ),
            (
                "http://user:pass@[v1.fe80::a+en1]:8080/p?q=1#f",
                "http://[v1.fe80::a+en1]:8080/p?q=1#f",
                "http://[v1.fe80::a+en1]:8080",
            ),
            ("https://@api.example.com/x", "https://api.example.com/x", "https://api.example.com"),
            (
                "https://user:@api.example.com/x",
                "https://api.example.com/x",
                "https://api.example.com",
            ),
            (
                "https://:pass@api.example.com/x",
                "https://api.example.com/x",
                "https://api.example.com",
            ),
            (
                "https://user:pass@api.example.com:443/x",
                "https://api.example.com:443/x",
                "https://api.example.com:443",
            ),
            (
                "ftp://user:pass@ftp.example.com:2121/pub/file.txt",
                "ftp://ftp.example.com:2121/pub/file.txt",
                "ftp://ftp.example.com:2121",
            ),
            ("relative/path?x=1#frag", "relative/path?x=1#frag", ""),
            (
                "https://User:Pass@API.Example.COM:8443/Path?q=1#Frag",
                "https://API.Example.COM:8443/Path?q=1#Frag",
                "https://API.Example.COM:8443",
            ),
            (
                "https://user:pass@api.example.com/a@b?q=c@d#e@f",
                "https://api.example.com/a@b?q=c@d#e@f",
                "https://api.example.com",
            ),
        ],
    )
    def test_the_authority_strips_all_userinfo_textually(
        self, url: str, redacted: str, origin: str
    ) -> None:
        parts = urlsplit(url)
        authority = parts.netloc.rpartition("@")[2] if "@" in parts.netloc else parts.netloc

        assert _redact_url(url) == redacted
        assert _redact_url(url) == urlunsplit(
            (parts.scheme, authority, parts.path, parts.query, parts.fragment)
        )
        assert _origin_url(url) == origin
        assert _origin_url(url) == urlunsplit((parts.scheme, authority, "", "", ""))

    def test_redact_url_checks_edge_inputs(self) -> None:
        assert _redact_url(None) is None
        assert _redact_url("") == ""
        assert _redact_url("https://u:p@h:0/p?q") == "https://h:0/p?q"
        assert _redact_url("https://:@h/p") == "https://h/p"

        with pytest.raises(ValueError):
            _redact_url("https://[::1")

        with pytest.raises(ValueError):
            _origin_url("https://[::1")

    async def test_destinations_stop_at_the_origin_cap(self) -> None:
        recorder = _LegRecorder()
        guard = TransportGuard(policy=TransportPolicy(), evidence=recorder)  # type: ignore[arg-type]
        client = HttpClient()
        await client.initialize(
            "https://base.example",
            transport=httpx.MockTransport(lambda request: httpx.Response(200)),
            transport_guard=guard,
            transport_target="forze_http:h",
        )

        try:
            for index in range(MAX_ORIGINS + 1):
                await client.request("GET", f"https://h{index}.example/x")

            # The client's own leg, then every request was judged, past the cap too.
            assert len(recorder.legs) == 1 + MAX_ORIGINS + 1
            assert recorder.legs[-1].host == f"h{MAX_ORIGINS}.example"
            destinations = client._HttpClient__destinations  # type: ignore[attr-defined]
            origins = [entry[0] for entry in destinations]
            assert origins == [f"https://h{index}.example" for index in range(MAX_ORIGINS)]

        finally:
            await client.close()

    async def test_a_destination_keeps_the_proxy_the_client_was_built_with(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from forze.application.contracts.transport import LocalLeg

        local = LocalLeg(
            target="forze_http:h", channel="loopback", reachable_by="this host", attested_by="test"
        )
        guard = _enforcing(local=(local,))
        monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
        client = HttpClient()
        await client.initialize(transport_guard=guard, transport_target="forze_http:h")
        monkeypatch.delenv("HTTP_PROXY")

        try:
            # httpx still sends through the proxy it read when it was built.
            with pytest.raises(CoreException) as caught:
                await client.request("GET", "http://localhost:8123/x")

        finally:
            await client.close()

        assert caught.value.details["target"] == "forze_http:h"
        assert "plaintext transport" in caught.value.details["rules"]

    async def test_a_request_leaving_a_service_s_base_url_is_judged_under_the_client_s_target(
        self,
    ) -> None:
        guard = TransportGuard(
            policy=TransportPolicy(enforce=True), production=True, exempt=frozenset({"http_service:billing"})
        )
        client = HttpClient()
        client.admit_service("http://billing.example", target="http_service:billing")
        await client.initialize(transport_guard=guard, transport_target="forze_http:h")

        try:
            with pytest.raises(CoreException) as caught:
                await client.request("GET", "http://billing-mirror.example/x")

        finally:
            await client.close()

        assert caught.value.details == {"target": "forze_http:h", "rules": [PLAINTEXT]}

    async def test_an_off_route_plaintext_url_and_a_redirect_to_one_are_judged(
        self, spy: MagicMock
    ) -> None:
        sent: list[str] = []
        target = _target()

        def handler(request: httpx.Request) -> httpx.Response:
            sent.append(str(request.url))

            if request.url.host == "svc.example":
                return httpx.Response(302, headers={"Location": "http://elsewhere.example/x"})

            return httpx.Response(200)

        guard = TransportGuard(
            policy=TransportPolicy(enforce=True),
            production=True,
            exempt=frozenset({"http_service:svc"}),
        )
        client = HttpClient()
        client.admit_service("https://svc.example", target="http_service:svc")
        await client.initialize(
            transport=httpx.MockTransport(handler), transport_guard=guard, transport_target=target
        )

        try:
            # Under the admitted (and exempt) base URL: not judged again.
            response = await client.request("GET", "https://svc.example/a", raise_for_status=False)
            assert response.status_code == 302

            for call in (
                lambda: client.request("GET", "http://elsewhere.example/y"),
                lambda: client.request("GET", "https://svc.example/a", follow_redirects=True),
            ):
                with pytest.raises(CoreException) as caught:
                    await call()

                assert caught.value.details == {"target": target, "rules": [PLAINTEXT]}

            assert sent == ["https://svc.example/a", "https://svc.example/a"]

        finally:
            await client.close()

    async def test_in_report_mode_a_destination_warns_under_the_client_s_target(
        self, spy: MagicMock
    ) -> None:
        target = _target()
        client = HttpClient()
        await client.initialize(
            "https://svc.example",
            transport=httpx.MockTransport(lambda request: httpx.Response(200)),
            transport_target=target,
        )

        try:
            await client.request("GET", "http://elsewhere.example/y")

        finally:
            await client.close()

        rules = {call.kwargs["rule"] for call in spy.warning.call_args_list if call.kwargs["target"] == target}

        assert PLAINTEXT in rules


def test_a_policy_context_starts_from_httpx_s_own_default(monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[object] = []
    original = httpx.create_ssl_context
    monkeypatch.setattr(httpx, "create_ssl_context", lambda: built.append(1) or original())

    policy_verify(TransportPolicy(min_tls=TlsFloor.TLS1_3))

    assert built == [1]


# ....................... #


class TestRealPeers:
    async def _get(self, url: str, guard: TransportGuard) -> httpx.Response:
        client = HttpClient()
        await client.initialize(url, transport_guard=guard)

        try:
            return await client.request("GET", "/", headers={"Authorization": f"Bearer {CANARY}"})

        finally:
            await client.close()

    async def test_the_policy_ca_verifies_a_good_peer(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            response = await self._get(peer.url, _enforcing(ca_file=pki.ca_file))

        assert response.status_code == 200
        assert CANARY.encode() in peer.received

    async def test_without_the_policy_ca_httpx_keeps_its_own_anchors(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            with pytest.raises(CoreException):
                await self._get(peer.url, TransportGuard())

        assert bytes(peer.received) == b""

    async def test_a_floor_alone_keeps_the_anchors_httpx_reads_from_the_environment(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SSL_CERT_FILE", pki.ca_file)

        with TlsPeer(mode="good", pki=pki) as peer:
            response = await self._get(peer.url, _enforcing(min_tls=TlsFloor.TLS1_3))

        assert response.status_code == 200

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_is_refused_before_any_byte(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer:
            with pytest.raises(CoreException):
                await self._get(peer.url, _enforcing(ca_file=pki.ca_file))

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_tls12_peer_meets_the_default_floor_not_tls13(self, pki: Pki) -> None:
        with TlsPeer(mode="tls12", pki=pki) as peer:
            assert (await self._get(peer.url, _enforcing(ca_file=pki.ca_file))).status_code == 200

        with TlsPeer(mode="tls12", pki=pki) as peer:
            with pytest.raises(CoreException):
                await self._get(peer.url, _enforcing(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3))

        assert bytes(peer.received) == b""

    async def test_a_plaintext_peer_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                await self._get(peer.url.replace("localhost", "127.0.0.1"), _enforcing())

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0

    async def test_a_policy_built_client_still_routes_through_the_environment_proxy(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as proxy:
            monkeypatch.setenv("HTTPS_PROXY", proxy.url)

            with pytest.raises(CoreException):
                await self._get("https://api.example.test", TransportGuard(policy=TransportPolicy(ca_file=pki.ca_file)))

        assert bytes(proxy.received).startswith(b"CONNECT api.example.test:443")


# ....................... #


class _Settings(BaseModel):
    env: str | None = None


class TestStaticServices:
    def _runtime(self, base_url: str, **posture: Any) -> Any:
        module = HttpDepsModule(
            client=HttpClient(), services={"ledger": HttpServiceConfig(base_url=base_url)}
        )

        return build_runtime(
            module,
            lifecycle_steps=http_lifecycle_step(),
            posture=ProductionPosture(
                settings=_Settings(),
                transport=TransportPolicy(enforce=True),
                **posture,
            ),
        )

    async def test_a_plaintext_service_refuses_the_boot(self) -> None:
        runtime = self._runtime("http://ledger.internal")

        with pytest.raises(CoreException) as caught:
            async with runtime.scope():
                pass

        assert caught.value.details == {"target": "http_service:ledger", "rules": [PLAINTEXT]}

    async def test_its_exemption_lets_it_boot(self) -> None:
        runtime = self._runtime(
            "http://ledger.internal",
            exempt=(Exempt(target="http_service:ledger", reason="mesh sidecar terminates TLS"),),
        )

        async with runtime.scope():
            pass

    async def test_a_verified_service_boots(self) -> None:
        async with self._runtime("https://ledger.example").scope():
            pass

    async def test_a_client_forze_did_not_build_leaves_the_service_undetermined(self) -> None:
        module = HttpDepsModule(
            client=MagicMock(spec=HttpClientPort),
            services={"ledger": HttpServiceConfig(base_url="https://ledger.example")},
        )
        runtime = build_runtime(
            module,
            posture=ProductionPosture(
                settings=_Settings(), transport=TransportPolicy(enforce=True)
            ),
        )

        with pytest.raises(CoreException) as caught:
            async with runtime.scope():
                pass

        assert caught.value.details == {"target": "http_service:ledger", "rules": [UNDETERMINED]}

    async def _opened_before(self, base_url: str) -> tuple[HttpClient, Any]:
        client = HttpClient()
        await client.initialize()
        module = HttpDepsModule(
            client=client, services={"ledger": HttpServiceConfig(base_url=base_url)}
        )
        runtime = build_runtime(
            module,
            posture=ProductionPosture(
                settings=_Settings(), transport=TransportPolicy(enforce=True)
            ),
        )

        return client, runtime

    async def test_a_client_opened_before_the_runtime_takes_the_runtime_s_guard(self) -> None:
        client, runtime = await self._opened_before("http://ledger.internal")

        try:
            with pytest.raises(CoreException) as caught:
                async with runtime.scope():
                    pass

        finally:
            await client.close()

        assert caught.value.details == {"target": "http_service:ledger", "rules": [PLAINTEXT]}

    async def test_it_admits_every_destination_with_it_from_then_on(self) -> None:
        client, runtime = await self._opened_before("https://ledger.example")

        try:
            async with runtime.scope():
                with pytest.raises(CoreException) as caught:
                    await client.request("GET", "http://other.internal/x")

        finally:
            await client.close()

        assert caught.value.details["rules"] == [PLAINTEXT]

    async def test_a_routed_client_started_before_the_runtime_takes_the_runtime_s_guard(
        self,
    ) -> None:
        tenant = UUID("00000000-0000-0000-0000-0000000000a1")

        class _Secrets:
            async def resolve_str(self, ref: SecretRef) -> str:
                return '{"base_url": "https://tenant.example"}'

            async def exists(self, ref: SecretRef) -> bool:
                return True

        routed = RoutedHttpClient(
            secrets=_Secrets(),
            secret_ref_for_tenant={tenant: SecretRef(path="tenants/a")},
            tenant_provider=lambda: tenant,
        )
        await routed.startup()
        module = HttpDepsModule(
            client=routed, services={"ledger": HttpServiceConfig(base_url="http://ledger.invalid")}
        )
        runtime = build_runtime(
            module,
            posture=ProductionPosture(
                settings=_Settings(), transport=TransportPolicy(enforce=True)
            ),
        )

        try:
            async with runtime.scope():
                with pytest.raises(CoreException) as caught:
                    await routed.request("GET", "http://ledger.invalid/x")

        finally:
            await routed.close()

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details["rules"] == [PLAINTEXT]

    async def test_a_closed_client_opens_under_the_guard_its_service_was_declared_with(
        self,
    ) -> None:
        client = HttpClient()
        client.admit_service(
            "http://ledger.internal", target="http_service:ledger", transport_guard=_enforcing()
        )

        with pytest.raises(CoreException) as caught:
            await client.initialize()

        assert caught.value.details == {"target": "http_service:ledger", "rules": [PLAINTEXT]}

    async def test_it_admits_every_destination_with_that_guard(self) -> None:
        client = HttpClient()
        client.admit_service(
            "https://ledger.example", target="http_service:ledger", transport_guard=_enforcing()
        )
        await client.initialize()

        try:
            with pytest.raises(CoreException) as caught:
                await client.request("GET", "http://other.internal/x")

        finally:
            await client.close()

        assert caught.value.details["rules"] == [PLAINTEXT]

    async def test_a_guard_the_opening_call_brings_governs_in_its_place(self, spy: MagicMock) -> None:
        client = HttpClient()
        target = f"http_service:{uuid4().hex[:8]}"
        client.admit_service("http://ledger.internal", target=target, transport_guard=_enforcing())

        await client.initialize(transport_guard=TransportGuard())
        await client.close()

        assert spy.warning.call_args.kwargs == {
            "target": target,
            "rule": PLAINTEXT,
            "exempt": False,
            "enforce": False,
            "production": False,
        }

    async def test_a_closed_client_opens_again_under_no_guard_it_held_before(self) -> None:
        client = HttpClient()
        await client.initialize("https://api.example", transport_guard=_enforcing())
        await client.close()

        await client.initialize("http://api.internal")
        await client.close()

    async def test_a_service_declared_again_is_judged_once_when_the_client_opens(self) -> None:
        guard = MagicMock(spec=TransportGuard)
        guard.policy = guard.policy_for.return_value = TransportPolicy()
        client = HttpClient()
        client.admit_service("https://ledger.example", target="http_service:ledger")
        client.admit_service("https://ledger.example", target="http_service:ledger")

        await client.initialize("https://api.example", transport_guard=guard)
        await client.close()

        targets = [call.args[0].target for call in guard.admit.call_args_list]
        assert targets.count("http_service:ledger") == 1

    async def test_the_client_s_own_leg_is_judged_under_its_step(self) -> None:
        module = HttpDepsModule(client=HttpClient())
        runtime = build_runtime(
            module,
            lifecycle_steps=http_lifecycle_step("payments", base_url="http://payments.internal"),
            posture=ProductionPosture(
                settings=_Settings(), transport=TransportPolicy(enforce=True)
            ),
        )

        with pytest.raises(CoreException) as caught:
            async with runtime.scope():
                pass

        assert caught.value.details == {"target": "forze_http:payments", "rules": [PLAINTEXT]}

    def test_a_module_without_a_static_service_adds_no_step(self) -> None:
        module = HttpDepsModule(client=HttpClient())

        assert module.lifecycle_steps(None, MagicMock(), MagicMock()) == ()


class TestRoutedTenants:
    def test_a_plaintext_tenant_leg_is_plaintext(self) -> None:
        routed = RoutedHttpClient(
            secrets=MagicMock(), secret_ref_for_tenant={}, tenant_provider=lambda: None
        )

        derived = routed.transport_leg(HttpRoutingCredentials(base_url="http://tenant.example"))

        assert TransportGuard().findings(derived) == (PLAINTEXT,)
        assert derived.target == "forze_http:RoutedHttpClient"

    def test_a_service_s_routed_client_carries_its_target_and_the_scope_s_guard(self) -> None:
        guard = _enforcing()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key, **kwargs: {
            "transport.guard": guard,
        }.get(key.name, MagicMock())
        factory = ConfigurableHttpService(
            config=HttpServiceConfig(tenant_aware=True, secret_ref_for_tenant={})
        )

        spec = MagicMock()
        spec.name = "ledger"

        routed = factory._resolve_client(ctx, spec)

        assert isinstance(routed, RoutedHttpClient)
        assert routed.transport_guard is guard
        assert routed.leg_target == "http_service:ledger"

    def test_a_later_scope_does_not_lend_an_earlier_one_its_guard(self) -> None:
        def ctx(guard: TransportGuard) -> Any:
            built = MagicMock()
            built.deps.exists.return_value = True
            built.deps.provide.side_effect = lambda key, **kwargs: {
                "transport.guard": guard,
            }.get(key.name, MagicMock())

            return built

        factory = ConfigurableHttpService(
            config=HttpServiceConfig(tenant_aware=True, secret_ref_for_tenant={})
        )
        spec = MagicMock()
        spec.name = "ledger"
        enforcing, reporting = _enforcing(), TransportGuard()

        reporting_ctx = ctx(reporting)
        reported = factory._resolve_client(reporting_ctx, spec)
        enforced = factory._resolve_client(ctx(enforcing), spec)

        assert isinstance(enforced, RoutedHttpClient)
        assert enforced.transport_guard is enforcing
        assert factory._resolve_client(reporting_ctx, spec) is reported

    async def test_a_tenant_service_on_the_shared_client_is_judged_under_the_client_s_target(
        self,
    ) -> None:
        shared = RoutedHttpClient(
            secrets=MagicMock(), secret_ref_for_tenant={}, tenant_provider=lambda: None
        )
        await shared.startup(transport_guard=_enforcing(), transport_target="forze_http:http")
        ctx = MagicMock()
        ctx.deps.provide.side_effect = lambda key, **kwargs: (
            shared if key is HttpClientDepKey else MagicMock()
        )
        spec = MagicMock()
        spec.name = "ledger"

        resolved = ConfigurableHttpService(
            config=HttpServiceConfig(tenant_aware=True)
        )._resolve_client(ctx, spec)
        derived = shared.transport_leg(HttpRoutingCredentials(base_url="https://tenant.example"))

        assert resolved is shared
        assert derived.target == "forze_http:http"



# ....................... #


class TestAnOpenClient:
    async def test_a_later_guard_judges_the_open_legs(self) -> None:
        client = HttpClient()
        client.admit_service("http://billing.example", target="http_service:billing")
        await client.initialize("https://api.example")

        try:
            with pytest.raises(CoreException) as caught:
                await client.initialize(
                    "https://api.example", transport_guard=_enforcing(), transport_target="forze_http:h"
                )

        finally:
            await client.close()

        assert caught.value.details == {"target": "http_service:billing", "rules": [PLAINTEXT]}

    async def test_a_request_under_a_refused_service_is_judged_under_its_target(self) -> None:
        sent: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            sent.append(str(request.url))

            return httpx.Response(200)

        target = _target()
        guard = TransportGuard(
            policy=TransportPolicy(enforce=True), production=True, exempt=frozenset({target})
        )
        client = HttpClient()
        await client.initialize(
            "http://api.example",
            transport=httpx.MockTransport(handler),
            transport_guard=guard,
            transport_target=target,
        )

        try:
            with pytest.raises(CoreException) as refused:
                client.admit_service("http://api.example/v1", target="http_service:v1")

            with pytest.raises(CoreException) as caught:
                await client.request("GET", "/v1/x")

            # The client's own base URL, outside the service, is still admitted.
            await client.request("GET", "/v2/x")

        finally:
            await client.close()

        for error in (refused, caught):
            assert error.value.details == {"target": "http_service:v1", "rules": [PLAINTEXT]}

        assert sent == ["http://api.example/v2/x"]

    async def test_a_later_guard_judges_every_destination_from_then_on(self) -> None:
        client = HttpClient()
        await client.initialize("https://api.example")

        try:
            await client.initialize(
                "https://api.example", transport_guard=_enforcing(), transport_target="forze_http:h"
            )

            with pytest.raises(CoreException) as caught:
                await client.request("GET", "http://elsewhere.example/x")

        finally:
            await client.close()

        assert caught.value.details == {"target": "forze_http:h", "rules": [PLAINTEXT]}

    @pytest.mark.parametrize(
        ("ca_file", "probed"),
        [("/etc/later-ca.pem", False), (None, True)],
        ids=["other-ca", "same-ca"],
    )
    async def test_a_later_guard_probes_only_on_the_open_client_s_anchors(
        self, ca_file: str | None, probed: bool
    ) -> None:
        guard = MagicMock(policy=TransportPolicy(ca_file=ca_file))
        guard.policy_for.side_effect = lambda target: guard.policy
        guard.evidence = None
        client = HttpClient()
        await client.initialize("https://api.example")

        try:
            await client.initialize("https://api.example", transport_guard=guard)

            assert guard.admit.call_args.args[0].accepts_context is probed

        finally:
            await client.close()

    async def test_a_later_guard_probes_again_once_it_names_the_opening_anchors(self) -> None:
        between = MagicMock(policy=TransportPolicy(ca_file="/etc/later-ca.pem"))
        between.policy_for.side_effect = lambda target: between.policy
        between.changing.side_effect = None
        between.evidence = None
        later = MagicMock(policy=TransportPolicy())
        later.policy_for.side_effect = lambda target: later.policy
        later.evidence = None
        client = HttpClient()
        await client.initialize("https://api.example")

        try:
            await client.initialize("https://api.example", transport_guard=between)
            await client.initialize("https://api.example", transport_guard=later)

            assert later.admit.call_args.args[0].accepts_context is True

        finally:
            await client.close()

    @pytest.mark.parametrize(
        ("ca_file", "probed"),
        [("/etc/later-ca.pem", False), (None, True)],
        ids=["other-ca", "same-ca"],
    )
    async def test_a_destination_is_anchored_to_the_open_client_s_context(
        self, ca_file: str | None, probed: bool
    ) -> None:
        guard = MagicMock(policy=TransportPolicy(ca_file=ca_file))
        guard.policy_for.side_effect = lambda target: guard.policy
        guard.evidence = None
        client = HttpClient()
        await client.initialize("https://api.example")
        await client.initialize("https://api.example", transport_guard=guard)

        try:
            await client._HttpClient__judge_destination(  # type: ignore[attr-defined]
                httpx.Request("GET", "https://elsewhere.example/x")
            )

            assert guard.admit.call_args.args[0].accepts_context is probed

        finally:
            await client.close()

    async def test_a_service_admitted_after_a_guard_swap_is_anchored_to_the_open_context(
        self,
    ) -> None:
        guard = MagicMock(policy=TransportPolicy(ca_file="/etc/later-ca.pem"))
        guard.policy_for.side_effect = lambda target: guard.policy
        guard.evidence = None
        client = HttpClient()
        await client.initialize("https://api.example")
        await client.initialize("https://api.example", transport_guard=guard)

        try:
            client.admit_service("https://svc.example", target="http_service:svc")

            assert guard.admit.call_args.args[0].accepts_context is False

        finally:
            await client.close()
