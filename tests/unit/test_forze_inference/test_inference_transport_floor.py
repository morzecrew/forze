"""The served-model endpoint leg is admitted before its client opens."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest

from forze.application.contracts.transport import (
    LOCAL_UNDECLARED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportGuardDepKey,
    TransportPolicy,
)
from forze.application.contracts.transport import guard as guard_module
from forze.base.exceptions import CoreException
from forze_inference.http import (
    InferenceHttpClient,
    InferenceHttpClientDepKey,
    InferenceHttpRoutingCredentials,
    RoutedInferenceHttpClient,
    inference_http_lifecycle_step,
)
from forze_inference.http.kernel.client import endpoint_leg
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #


@pytest.fixture(autouse=True)
def spy(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    logger = MagicMock()
    monkeypatch.setattr(guard_module, "logger", logger)

    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)

    return logger


def _enforcing(**kwargs: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **kwargs), production=True)


async def test_a_refused_endpoint_builds_no_transport() -> None:
    built: list[httpx.AsyncBaseTransport] = []

    def factory() -> httpx.AsyncBaseTransport:
        built.append(httpx.MockTransport(lambda request: httpx.Response(200)))

        return built[-1]

    client = InferenceHttpClient()

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            "http://models.internal", transport_factory=factory, transport_guard=_enforcing()
        )

    assert caught.value.details == {
        "target": "forze_inference:InferenceHttpClient",
        "rules": [PLAINTEXT],
    }
    assert built == []


async def test_a_transport_forze_did_not_build_is_undetermined() -> None:
    with pytest.raises(CoreException) as caught:
        await InferenceHttpClient().initialize(
            "https://models.example",
            transport=httpx.MockTransport(lambda request: httpx.Response(200)),
            transport_guard=_enforcing(),
        )

    assert caught.value.details["rules"] == [UNDETERMINED]


async def test_the_step_judges_under_its_own_name() -> None:
    client = InferenceHttpClient()
    step = inference_http_lifecycle_step("http://models.internal", name="scoring")
    guard = _enforcing()
    ctx = MagicMock()
    ctx.deps.exists.side_effect = lambda key: key is TransportGuardDepKey
    ctx.deps.provide.side_effect = lambda key: (
        guard if key is TransportGuardDepKey else client if key is InferenceHttpClientDepKey else None
    )

    with pytest.raises(CoreException) as caught:
        await step.startup(ctx)

    assert caught.value.code == TRANSPORT_REFUSED
    assert caught.value.details["target"] == "forze_inference:scoring"


def test_an_endpoint_leg_trusts_what_httpx_trusts() -> None:
    derived = endpoint_leg(
        "https://models.example", target="t:x", guard=TransportGuard(), injected=False
    )

    assert derived.driver_default is httpx.create_ssl_context


def test_a_tenant_endpoint_leg() -> None:
    def routed(**kwargs: Any) -> RoutedInferenceHttpClient:
        return RoutedInferenceHttpClient(
            secrets=MagicMock(), secret_ref_for_tenant={}, tenant_provider=lambda: None, **kwargs
        )

    creds = InferenceHttpRoutingCredentials(base_url="http://tenant-models.example")
    guard = TransportGuard()

    assert guard.findings(routed().transport_leg(creds)) == (PLAINTEXT,)

    https = InferenceHttpRoutingCredentials(base_url="https://tenant-models.example")
    factory_built = routed(transport_factory=lambda: httpx.AsyncHTTPTransport())

    assert guard.findings(factory_built.transport_leg(https)) == (UNDETERMINED,)
    assert guard.findings(routed().transport_leg(https)) == ()


async def test_a_floor_alone_keeps_the_anchors_httpx_reads_from_the_environment(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    pki: Pki = make_pki(tmp_path)
    monkeypatch.setenv("SSL_CERT_FILE", pki.ca_file)
    client = InferenceHttpClient()

    with TlsPeer(mode="good", pki=pki) as peer:
        await client.initialize(peer.url, transport_guard=_enforcing(min_tls=TlsFloor.TLS1_3))

        try:
            assert await client.post_json("/v1/score", {"x": 1}) == {}

        finally:
            await client.close()


async def test_a_policy_context_starts_from_httpx_s_own_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    built: list[object] = []
    original = httpx.create_ssl_context
    monkeypatch.setattr(httpx, "create_ssl_context", lambda: built.append(1) or original())
    client = InferenceHttpClient()

    await client.initialize(
        "https://models.example",
        transport_guard=TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3)),
    )
    await client.close()

    assert built == [1]


async def test_the_policy_ca_verifies_a_real_peer(tmp_path: Any) -> None:
    pki: Pki = make_pki(tmp_path)
    client = InferenceHttpClient()

    with TlsPeer(mode="good", pki=pki) as peer:
        await client.initialize(peer.url, transport_guard=_enforcing(ca_file=pki.ca_file))

        try:
            assert await client.post_json("/v1/score", {"x": 1}) == {}

        finally:
            await client.close()

    with TlsPeer(mode="untrusted", pki=pki) as peer:
        untrusted = InferenceHttpClient()
        await untrusted.initialize(peer.url, transport_guard=_enforcing(ca_file=pki.ca_file))

        try:
            with pytest.raises(CoreException):
                await untrusted.post_json("/v1/score", {"x": 1})

        finally:
            await untrusted.close()

    assert bytes(peer.received) == b""



async def test_a_later_guard_judges_an_open_client_s_leg() -> None:
    client = InferenceHttpClient()
    await client.initialize("http://models.example")

    try:
        with pytest.raises(CoreException) as caught:
            await client.initialize(
                "http://models.example", transport_guard=_enforcing(), transport_target="forze_inference:m"
            )

    finally:
        await client.close()

    assert caught.value.details == {"target": "forze_inference:m", "rules": [PLAINTEXT]}


async def test_a_request_to_another_origin_is_judged_before_it_is_sent(tmp_path: Any) -> None:
    pki: Pki = make_pki(tmp_path)
    client = InferenceHttpClient()

    with TlsPeer(mode="good", pki=pki) as peer, TlsPeer(mode="plaintext", pki=pki) as elsewhere:
        await client.initialize(peer.url, transport_guard=_enforcing(ca_file=pki.ca_file))

        try:
            assert await client.post_json("/v1/score", {"x": 1}) == {}

            with pytest.raises(CoreException) as caught:
                await client.post_json(f"{elsewhere.url}/v1/score", {"x": 1})

        finally:
            await client.close()

    assert caught.value.details == {
        "target": "forze_inference:InferenceHttpClient",
        "rules": [LOCAL_UNDECLARED],
    }
    assert bytes(elsewhere.received) == b""


async def test_a_later_guard_judges_each_request_to_another_origin() -> None:
    client = InferenceHttpClient()
    await client.initialize("https://models.example")

    try:
        await client.initialize(
            "https://models.example", transport_guard=_enforcing(), transport_target="forze_inference:m"
        )

        with pytest.raises(CoreException) as caught:
            await client.post_json("http://127.0.0.1:9/v1/score", {"x": 1})

    finally:
        await client.close()

    assert caught.value.details == {"target": "forze_inference:m", "rules": [LOCAL_UNDECLARED]}


async def test_a_destination_keeps_the_proxy_the_client_was_built_with(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from forze.application.contracts.transport import LocalLeg

    local = LocalLeg(
        target="forze_inference:m", channel="loopback", reachable_by="this host", attested_by="test"
    )
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    client = InferenceHttpClient()
    await client.initialize(
        "https://localhost:1",
        transport_guard=_enforcing(local=(local,)),
        transport_target="forze_inference:m",
    )
    monkeypatch.delenv("HTTP_PROXY")

    try:
        # httpx still sends through the proxy it read when it was built.
        with pytest.raises(CoreException) as caught:
            await client.post_json("http://127.0.0.1:9000/v1/score", {"x": 1})

    finally:
        await client.close()

    assert caught.value.details["target"] == "forze_inference:m"
    assert PLAINTEXT in caught.value.details["rules"]


@pytest.mark.parametrize(
    ("ca_file", "probed"),
    [("/etc/later-ca.pem", False), (None, True)],
    ids=["other-ca", "same-ca"],
)
async def test_a_later_guard_probes_only_on_the_open_client_s_anchors(
    ca_file: str | None, probed: bool
) -> None:
    guard = MagicMock(policy=TransportPolicy(ca_file=ca_file))
    guard.policy_for.side_effect = lambda target: guard.policy
    guard.evidence = None
    client = InferenceHttpClient()
    await client.initialize("https://models.example")
    await client.initialize("https://models.example", transport_guard=guard)

    try:
        assert guard.admit.call_args.args[0].accepts_context is probed

    finally:
        await client.close()


@pytest.mark.parametrize(
    ("ca_file", "probed"),
    [("/etc/later-ca.pem", False), (None, True)],
    ids=["other-ca", "same-ca"],
)
async def test_a_destination_is_anchored_to_the_open_client_s_context(
    ca_file: str | None, probed: bool
) -> None:
    guard = MagicMock(policy=TransportPolicy(ca_file=ca_file))
    guard.policy_for.side_effect = lambda target: guard.policy
    guard.evidence = None
    client = InferenceHttpClient()
    await client.initialize("https://models.example")
    await client.initialize("https://models.example", transport_guard=guard)

    try:
        await client._InferenceHttpClient__judge_destination(  # type: ignore[attr-defined]
            httpx.Request("GET", "https://elsewhere.example/v1/score")
        )

        assert guard.admit.call_args.args[0].accepts_context is probed

    finally:
        await client.close()
