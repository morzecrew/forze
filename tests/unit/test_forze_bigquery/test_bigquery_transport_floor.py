"""gcloud-aio-bigquery legs: the facts read from the API root, the session forze builds, and where
they are admitted (no I/O)."""

from __future__ import annotations

import ssl
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from forze.application.contracts.transport import (
    LOCAL_UNDECLARED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException, ExceptionKind
from forze_bigquery.execution.lifecycle import bigquery_lifecycle_step
from forze_bigquery.kernel import transport
from forze_bigquery.kernel.client import BigQueryClient, RoutedBigQueryClient
from forze_bigquery.kernel.client import client as client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)


@pytest.fixture(autouse=True)
def _no_emulator(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BIGQUERY_EMULATOR_HOST", raising=False)


def _facts(api_root: str | None) -> tuple[Any, ...]:
    derived = transport.leg(api_root, target="t", policy=TransportPolicy())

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
        ("api_root", "facts", "rules"),
        [
            (
                None,
                ("www.googleapis.com", 443, "tcp", True, True, True, TlsFloor.TLS1_2, True),
                (),
            ),
            (
                "https://bq-emulator.example:9050",
                ("bq-emulator.example", 9050, "tcp", True, True, True, TlsFloor.TLS1_2, True),
                (),
            ),
            (
                "http://localhost:9050",
                ("localhost", 9050, "loopback", False, None, None, None, False),
                (),
            ),
            (
                "bq-emulator.example:9050",
                ("bq-emulator.example", 9050, "tcp", False, None, None, None, False),
                (PLAINTEXT,),
            ),
        ],
    )
    def test_facts_and_findings(
        self, api_root: str | None, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(api_root) == facts
        derived = transport.leg(api_root, target="t", policy=TransportPolicy())
        assert TransportGuard().findings(derived) == rules

    @pytest.mark.parametrize("api_root", [None, "https://localhost:9050"], ids=["api", "emulator"])
    def test_a_tls13_floor_is_met_on_the_policy_s_session(self, api_root: str | None) -> None:
        # An emulator's root is verified too: it only goes without credentials.
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        derived = transport.leg(api_root, target="t", policy=policy)

        assert derived.policy_context
        assert TransportGuard(policy=policy).findings(derived) == ()

    def test_an_api_root_that_does_not_parse_is_undetermined(self) -> None:
        derived = transport.leg("https://[broken", target="t", policy=TransportPolicy())

        assert (derived.host, derived.port) == (None, None)
        assert TransportGuard().findings(derived) == (UNDETERMINED,)


class TestTheSession:
    async def test_it_runs_on_the_policy_s_context(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        session = transport.session(transport.leg(None, target="t", policy=policy), policy)

        context = session.connector._ssl  # type: ignore[union-attr]
        assert isinstance(context, ssl.SSLContext)
        assert context.minimum_version is ssl.TLSVersion.TLSv1_3
        assert not session.trust_env
        await session.close()

    async def test_without_a_request_it_verifies_on_aiohttp_s_default(self) -> None:
        derived = transport.leg(None, target="t", policy=TransportPolicy())
        session = transport.session(derived, TransportPolicy())

        assert session.connector._ssl is True  # type: ignore[union-attr]
        assert not session.trust_env
        await session.close()


class TestWhereItIsAdmitted:
    async def test_a_refused_client_builds_no_session(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("BIGQUERY_EMULATOR_HOST", "http://bq-emulator.example:9050")
        built = MagicMock()
        monkeypatch.setattr(transport, "session", built)

        with pytest.raises(CoreException) as caught:
            await BigQueryClient(allow_insecure_emulator=True).initialize(
                "p", transport_guard=_ENFORCING
            )

        assert caught.value.details == {
            "target": "forze_bigquery:BigQueryClient",
            "rules": [PLAINTEXT],
        }
        built.assert_not_called()

    async def test_the_client_runs_on_the_policy_s_session_and_closes_it(self) -> None:
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))
        client = BigQueryClient()
        await client.initialize("p", transport_guard=guard)
        session = client.session

        assert session.connector._ssl.minimum_version is ssl.TLSVersion.TLSv1_3
        await client.close()
        assert session.closed

    async def test_a_client_that_fails_to_open_takes_no_key_file_over(self, tmp_path: Path) -> None:
        # The file stays the caller's, so a retry with another file cannot orphan it.
        key_file = tmp_path / "key.json"
        key_file.write_text("{}")
        guard = TransportGuard(policy=TransportPolicy(ca_file=str(tmp_path / "missing.pem")))
        client = BigQueryClient()

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                "p", service_file=str(key_file), service_file_owned=True, transport_guard=guard
            )

        assert caught.value.kind is ExceptionKind.CONFIGURATION

        await client.close()

        assert key_file.exists()

    async def test_the_step_judges_under_its_own_name(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("BIGQUERY_EMULATOR_HOST", "http://bq-emulator.example:9050")
        step = bigquery_lifecycle_step("warehouse", project_id="p")
        client = BigQueryClient(allow_insecure_emulator=True)
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else client
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert (caught.value.details or {})["target"] == "forze_bigquery:warehouse"

    def test_a_tenant_leg_is_read_as_its_client_reads_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        routed = RoutedBigQueryClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            transport_guard=TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3)),
        )

        derived = routed.transport_leg(MagicMock())

        assert derived.target == "forze_bigquery:RoutedBigQueryClient"
        assert derived.min_tls is TlsFloor.TLS1_3
        monkeypatch.setenv("BIGQUERY_EMULATOR_HOST", "http://localhost:9050")
        assert routed.transport_leg(MagicMock()).channel == "loopback"

    def test_a_tenant_s_insecure_emulator_leg_is_plaintext_and_logs_nothing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("BIGQUERY_EMULATOR_HOST", "http://bq-emulator.example:9050")
        logged = MagicMock()
        monkeypatch.setattr(client_module, "logger", logged)
        routed = RoutedBigQueryClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            allow_insecure_emulator=True,
        )

        derived = routed.transport_leg(MagicMock())

        # The tenant's client logs it when it is built, not the leg read before it.
        logged.warning.assert_not_called()
        assert TransportGuard().findings(derived) == (PLAINTEXT,)


# ....................... #


async def test_a_later_guard_judges_an_open_client_s_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BIGQUERY_EMULATOR_HOST", "http://localhost:9050")
    client = BigQueryClient()
    await client.initialize("p")
    session = client.session

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            "p", transport_guard=_ENFORCING, transport_target="forze_bigquery:g"
        )

    assert caught.value.details == {"target": "forze_bigquery:g", "rules": [LOCAL_UNDECLARED]}
    assert client.session is session
    await client.close()


@pytest.mark.parametrize(
    ("ca_file", "probed"), [("/etc/later-ca.pem", False), (None, True)], ids=["other-ca", "same-ca"]
)
async def test_a_later_guard_probes_only_on_the_open_client_s_anchors(
    ca_file: str | None, probed: bool
) -> None:
    # A probe under the later guard trusts its policy's CA file, not the open client's.
    guard = MagicMock(policy=TransportPolicy(ca_file=ca_file))
    client = BigQueryClient()
    await client.initialize("p")
    await client.initialize("p", transport_guard=guard)

    assert guard.admit.call_args.args[0].accepts_context is probed
    await client.close()


# ....................... #


_CANARY = "canary-project-5f0b"


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


def _enforcing(**policy: Any) -> TransportGuard:
    return TransportGuard(policy=TransportPolicy(enforce=True, **policy), production=True)


class TestRealPeers:
    """:class:`BigQueryClient` itself against a loopback emulator root, sending a query whose path
    carries a canary project id only a verified peer may read."""

    async def _query(
        self, monkeypatch: pytest.MonkeyPatch, api_root: str, guard: TransportGuard
    ) -> bool:
        monkeypatch.setenv("BIGQUERY_EMULATOR_HOST", api_root)
        client = BigQueryClient()

        try:
            await client.initialize(_CANARY, transport_guard=guard)
            _, ok = await client.health()

            return ok

        finally:
            await client.close()

    async def test_the_policy_ca_reaches_the_client(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            await self._query(monkeypatch, peer.url, _enforcing(ca_file=pki.ca_file))

        assert _CANARY.encode() in peer.received

    async def test_without_the_policy_ca_an_emulator_root_is_still_verified(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            assert not await self._query(monkeypatch, peer.url, _enforcing())

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    @pytest.mark.parametrize("mode", ["wrong_hostname", "untrusted"])
    async def test_a_bad_certificate_fails_before_any_byte(
        self, pki: Pki, mode: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with TlsPeer(mode=mode, pki=pki) as peer:
            assert not await self._query(monkeypatch, peer.url, _enforcing(ca_file=pki.ca_file))

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_tls13_floor_fails_against_a_tls12_peer(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        guard = _enforcing(ca_file=pki.ca_file, min_tls=TlsFloor.TLS1_3)

        with TlsPeer(mode="tls12", pki=pki) as peer:
            assert not await self._query(monkeypatch, peer.url, guard)

        assert peer.accepts >= 1
        assert bytes(peer.received) == b""

    async def test_a_plaintext_root_is_refused_before_it_accepts(
        self, pki: Pki, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with (
            TlsPeer(mode="plaintext", pki=pki) as peer,
            pytest.raises(CoreException) as caught,
        ):
            await self._query(monkeypatch, peer.url, _enforcing())

        assert caught.value.code == TRANSPORT_REFUSED
        assert peer.accepts == 0
