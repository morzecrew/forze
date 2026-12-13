"""gcloud-aio-storage legs: the facts read from the API root, the policy's session, and where they
are admitted (no I/O)."""

from __future__ import annotations

import asyncio
import ssl
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import pytest
from gcloud.aio.storage import Storage

from forze.application.contracts.transport import (
    CHAIN_OFF,
    FLOOR_BELOW,
    HOSTNAME_OFF,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TlsFloor,
    UNDETERMINED,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException, ExceptionKind
from forze_gcs.execution.lifecycle import gcs_lifecycle_step
from forze_gcs.kernel import transport
from forze_gcs.kernel.client import GCSClient, RoutedGCSClient
from forze_gcs.kernel.client import client as client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #


def _mock_guard(policy: TransportPolicy) -> MagicMock:
    """A guard double whose policy every target builds its context from."""

    guard = MagicMock(policy=policy)
    guard.policy_for.return_value = policy

    return guard


_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)


@pytest.fixture(autouse=True)
def _no_emulator(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("STORAGE_EMULATOR_HOST", raising=False)


@pytest.fixture
def storage(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    built = MagicMock()
    built.return_value.close = AsyncMock()
    monkeypatch.setattr(client_module, "Storage", built)

    return built


def _facts(api_root: str | None, *, api_is_dev: bool = False) -> tuple[Any, ...]:
    derived = transport.leg(api_root, api_is_dev=api_is_dev, target="t", policy=TransportPolicy())

    return (
        derived.host,
        derived.port,
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.verifies_hostname,
        derived.min_tls,
        derived.accepts_context,
    )


class TestTheLeg:
    @pytest.mark.parametrize(
        ("api_root", "api_is_dev", "facts", "rules"),
        [
            (
                None,
                False,
                ("www.googleapis.com", 443, "tcp", True, True, True, TlsFloor.TLS1_2, True),
                (),
            ),
            (
                "https://gcs.internal.example:8443",
                False,
                ("gcs.internal.example", 8443, "tcp", True, True, True, TlsFloor.TLS1_2, True),
                (),
            ),
            (
                "https://fake-gcs.example:4443",
                True,
                ("fake-gcs.example", 4443, "tcp", True, False, False, TlsFloor.TLS1_2, False),
                (CHAIN_OFF, HOSTNAME_OFF),
            ),
            (
                "http://localhost:4443",
                True,
                ("localhost", 4443, "loopback", False, None, None, None, False),
                (),
            ),
            (
                "fake-gcs.example:4443",
                True,
                ("fake-gcs.example", 4443, "tcp", False, None, None, None, False),
                (PLAINTEXT,),
            ),
        ],
    )
    def test_facts_and_findings(
        self, api_root: str | None, api_is_dev: bool, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(api_root, api_is_dev=api_is_dev) == facts
        derived = transport.leg(
            api_root, api_is_dev=api_is_dev, target="t", policy=TransportPolicy()
        )
        assert TransportGuard().findings(derived) == rules

    def test_a_tls13_floor_is_met_on_the_policy_s_session(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        derived = transport.leg(None, api_is_dev=False, target="t", policy=policy)

        assert derived.policy_context
        assert TransportGuard(policy=policy).findings(derived) == ()

    def test_an_emulator_takes_no_policy_context(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        derived = transport.leg(
            "https://fake-gcs.example", api_is_dev=True, target="t", policy=policy
        )

        assert not derived.policy_context
        assert FLOOR_BELOW in TransportGuard(policy=policy).findings(derived)


    def test_an_api_root_that_does_not_parse_is_undetermined(self) -> None:
        derived = transport.leg(
            "https://[broken", api_is_dev=False, target="t", policy=TransportPolicy()
        )

        assert (derived.host, derived.port) == (None, None)
        assert TransportGuard().findings(derived) == (UNDETERMINED,)

class TestTheSession:
    async def test_it_runs_on_the_policy_s_context(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        leg = transport.leg(None, api_is_dev=False, target="t", policy=policy)
        session = transport.session(transport.context(leg, policy))

        assert isinstance(session, aiohttp.ClientSession)
        context = session.connector._ssl  # type: ignore[union-attr]
        assert isinstance(context, ssl.SSLContext)
        assert context.minimum_version is ssl.TLSVersion.TLSv1_3
        assert not session.trust_env
        await session.close()

    def test_without_a_request_the_library_opens_its_own(self) -> None:
        derived = transport.leg(None, api_is_dev=False, target="t", policy=TransportPolicy())

        assert transport.context(derived, TransportPolicy()) is None
        assert transport.session(None) is None


class TestWhereItIsAdmitted:
    async def test_a_refused_client_builds_no_storage(
        self, storage: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("STORAGE_EMULATOR_HOST", "https://fake-gcs.example:4443")

        with pytest.raises(CoreException) as caught:
            await GCSClient(allow_insecure_emulator=True).initialize(
                "p", transport_guard=_ENFORCING
            )

        assert caught.value.details == {
            "target": "forze_gcs:GCSClient",
            "rules": [CHAIN_OFF, HOSTNAME_OFF],
        }
        storage.assert_not_called()

    async def test_the_storage_runs_on_the_policy_s_session_and_closes_it(
        self, storage: MagicMock
    ) -> None:
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))
        client = GCSClient()
        await client.initialize("p", transport_guard=guard)
        session = storage.call_args.kwargs["session"]

        assert isinstance(session, aiohttp.ClientSession)
        await client.close()
        assert session.closed

    async def test_the_session_runs_on_the_context_the_guard_admitted(
        self, storage: MagicMock
    ) -> None:
        guard = _mock_guard(TransportPolicy(min_tls=TlsFloor.TLS1_3))
        client = GCSClient()
        await client.initialize("p", transport_guard=guard)
        admitted = guard.admit.call_args.kwargs["context"]

        assert isinstance(admitted, ssl.SSLContext)
        assert storage.call_args.kwargs["session"].connector._ssl is admitted
        await client.close()

    async def test_a_cancelled_storage_close_still_closes_the_session(
        self, storage: MagicMock
    ) -> None:
        storage.return_value.close.side_effect = asyncio.CancelledError
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))
        client = GCSClient()
        await client.initialize("p", transport_guard=guard)

        with pytest.raises(asyncio.CancelledError):
            await client.close()

        assert storage.call_args.kwargs["session"].closed

    async def test_a_storage_that_cannot_be_built_closes_the_session(
        self, storage: MagicMock
    ) -> None:
        storage.side_effect = ValueError("key file")
        client = GCSClient()

        with pytest.raises(ValueError, match="key file"):
            await client.initialize(
                "p", transport_guard=TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))
            )

        assert storage.call_args.kwargs["session"].closed

    async def test_a_client_that_fails_to_open_takes_no_key_file_over(
        self, storage: MagicMock, tmp_path: Path
    ) -> None:
        # The file stays the caller's, so a retry with another file cannot orphan it.
        key_file = tmp_path / "key.json"
        key_file.write_text("{}")
        guard = TransportGuard(policy=TransportPolicy(ca_file=str(tmp_path / "missing.pem")))
        client = GCSClient()

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                "p", service_file=str(key_file), service_file_owned=True, transport_guard=guard
            )

        await client.close()

        assert caught.value.kind is ExceptionKind.CONFIGURATION
        storage.assert_not_called()
        assert key_file.exists()

    async def test_the_step_judges_under_its_own_name(
        self, storage: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("STORAGE_EMULATOR_HOST", "https://fake-gcs.example:4443")
        step = gcs_lifecycle_step("media", project_id="p")
        client = GCSClient(allow_insecure_emulator=True)
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else client
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert (caught.value.details or {})["target"] == "forze_gcs:media"

    def test_a_tenant_leg_is_read_as_its_client_reads_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        routed = RoutedGCSClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            transport_guard=TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3)),
        )

        derived = routed.transport_leg(MagicMock())

        assert derived.target == "forze_gcs:RoutedGCSClient"
        assert derived.min_tls is TlsFloor.TLS1_3
        monkeypatch.setenv("STORAGE_EMULATOR_HOST", "http://localhost:4443")
        assert routed.transport_leg(MagicMock()).channel == "loopback"

    def test_a_tenant_s_insecure_emulator_leg_is_unverified_and_logs_nothing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("STORAGE_EMULATOR_HOST", "https://fake-gcs.example:4443")
        logged = MagicMock()
        monkeypatch.setattr(client_module, "logger", logged)
        routed = RoutedGCSClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            allow_insecure_emulator=True,
        )

        derived = routed.transport_leg(MagicMock())

        # The tenant's client logs it when it is built, not the leg read before it.
        logged.warning.assert_not_called()
        assert TransportGuard().findings(derived) == (CHAIN_OFF, HOSTNAME_OFF)


# ....................... #


async def test_a_later_guard_judges_an_open_client_s_leg(
    storage: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STORAGE_EMULATOR_HOST", "https://fake-gcs.example:4443")
    client = GCSClient(allow_insecure_emulator=True)
    await client.initialize("p")

    with pytest.raises(CoreException) as caught:
        await client.initialize("p", transport_guard=_ENFORCING, transport_target="forze_gcs:g")

    assert caught.value.details == {"target": "forze_gcs:g", "rules": [CHAIN_OFF, HOSTNAME_OFF]}
    assert storage.call_count == 1
    await client.close()


@pytest.mark.parametrize(
    ("ca_file", "probed"), [("/etc/later-ca.pem", False), (None, True)], ids=["other-ca", "same-ca"]
)
async def test_a_later_guard_probes_only_on_the_open_client_s_anchors(
    storage: MagicMock, ca_file: str | None, probed: bool
) -> None:
    # A probe under the later guard trusts its policy's CA file, not the open client's.
    guard = _mock_guard(TransportPolicy(ca_file=ca_file))
    client = GCSClient()
    await client.initialize("p")
    await client.initialize("p", transport_guard=guard)

    assert guard.admit.call_args.args[0].accepts_context is probed
    await client.close()


# ....................... #


_CANARY = "canary-ya29-5f0b"


class _Token:
    """Stands in for the OAuth token, whose own leg the SDK opens (listed, not judged)."""

    async def get(self) -> str:
        return _CANARY

    async def close(self) -> None:
        return None


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


class TestRealPeers:
    """The storage client on the session the leg takes, as :class:`GCSClient` builds it, sending a
    bearer canary only a verified peer may read."""

    async def _list(self, api_root: str, guard: TransportGuard) -> None:
        leg = transport.leg(
            api_root, api_is_dev=False, target="forze_gcs:peer", policy=guard.policy
        )
        context = transport.context(leg, guard.policy)
        guard.admit(leg, context=context)
        session = transport.session(context)
        storage = Storage(
            token=_Token(),  # type: ignore[arg-type]
            session=session,  # type: ignore[arg-type]
            api_root=api_root,
            api_is_dev=False,
        )

        try:
            await storage.list_objects("bucket")

        finally:
            await storage.close()

            if session is not None:
                await session.close()

    async def test_the_policy_ca_reaches_the_storage_client(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            await self._list(peer.url, _enforcing(ca_file=pki.ca_file))

        assert _CANARY.encode() in peer.received

    async def test_without_the_policy_session_the_library_keeps_its_own_anchors(
        self, pki: Pki
    ) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            with pytest.raises(aiohttp.ClientConnectorCertificateError):
                await self._list(peer.url, _enforcing())

        assert bytes(peer.received) == b""

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(self, pki: Pki, mode: Any) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer:
            with pytest.raises(aiohttp.ClientConnectorCertificateError):
                await self._list(peer.url, _enforcing(ca_file=pki.ca_file))

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_tls13_floor_fails_against_a_tls12_peer(self, pki: Pki) -> None:
        with TlsPeer(mode="tls12", pki=pki) as peer:
            with pytest.raises(aiohttp.ClientConnectorError):
                await self._list(peer.url, _enforcing(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3))

        assert bytes(peer.received) == b""

    async def test_a_plaintext_root_is_refused_before_it_accepts(self, pki: Pki) -> None:
        with TlsPeer(mode="plaintext", pki=pki) as peer:
            with pytest.raises(CoreException) as caught:
                await self._list(peer.url, _enforcing())

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
