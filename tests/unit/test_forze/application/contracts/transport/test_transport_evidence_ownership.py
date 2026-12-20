"""Deployment key-exchange evidence is owned by the direct client that admitted it."""

from __future__ import annotations

import asyncio
import ssl
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import pytest

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    SuiteId,
)
from forze.application.contracts.transport import (
    TlsFloor,
    TransportEvidence,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
)
from forze.application.contracts.transport import evidence as evidence_module
from forze.application.contracts.transport.kex import KexObservation
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, GuardedLifecycle, bind_time_source, utcnow
from forze_bigquery.kernel.client import BigQueryClient
from forze_bigquery.kernel.client import client as bigquery_module
from forze_duckdb.kernel.client import DuckDbClient
from forze_duckdb.kernel.client import client as duckdb_module
from forze_gcs.kernel.client import GCSClient
from forze_gcs.kernel.client import client as gcs_module
from forze_http.kernel.client.client import HttpClient
from forze_inference.http.kernel.client import InferenceHttpClient
from forze_inngest.kernel.client import InngestClient, InngestConfig
from forze_kafka.kernel.client import KafkaClient, KafkaConfig
from forze_kafka.kernel.client import client as kafka_module
from forze_meilisearch.kernel.client import MeilisearchClient
from forze_meilisearch.kernel.client import client as meili_module
from forze_neo4j.kernel.client import Neo4jClient
from forze_neo4j.kernel.client import client as neo4j_module
from forze_vault.kernel.client import VaultClient, VaultConfig
from tests.support.tls_peer import make_pki, wait_for_probes

# ----------------------- #

TTL = timedelta(minutes=15)
KEX = CryptoRequirement(
    id="transport.kex",
    purpose=CryptoPurpose.TRANSPORT,
    permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
)
URL = "https://search.example"
TARGET = "forze_meilisearch:ownership"
NOW = datetime(2027, 3, 1, 12, tzinfo=UTC)


def _evidence() -> tuple[TransportEvidence, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
    policy = CryptoPolicy(name="app/1", requirements=(KEX,), mode="report", evidence_ttl=TTL)

    return TransportEvidence(ledger=ledger, policy=policy), ledger


def _guard(evidence: TransportEvidence, **policy: Any) -> TransportGuard:
    transport_policy = TransportPolicy(ca_file=policy.get("ca_file"))
    return TransportGuard(policy=transport_policy, evidence=evidence)


def _admitted(evidence: TransportEvidence, target: str = TARGET) -> list[tuple[Any, ...]]:
    state = evidence._targets.get(target)
    if state is None:
        return []

    return [key for key in state.sources if key[1] == "leg"]


def _sources(evidence: TransportEvidence, target: str = TARGET) -> dict[tuple[Any, ...], Any]:
    state = evidence._targets.get(target)
    return {} if state is None else dict(state.sources)


def _leg(target: str) -> TransportLeg:
    return TransportLeg(
        target=target,
        kind="database",
        host="db.internal.example",
        port=5432,
        channel="tcp",
        encrypted=True,
        verifies_chain=True,
        verifies_hostname=True,
        min_tls=TlsFloor.TLS1_2,
        stack="python-ssl",
        policy_context=False,
        accepts_context=False,
    )


@pytest.fixture
def sdk(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    built = MagicMock()
    built.aclose = AsyncMock()
    monkeypatch.setattr(meili_module, "AsyncClient", MagicMock(return_value=built))

    return built


class TestTheAdmissionOwner:
    async def test_each_direct_client_owns_its_admitted_leg(self, sdk: MagicMock) -> None:
        evidence, _ = _evidence()
        guard = _guard(evidence)
        first, second = MeilisearchClient(), MeilisearchClient()

        try:
            await first.initialize(URL, transport_guard=guard, transport_target=TARGET)
            await second.initialize(URL, transport_guard=guard, transport_target=TARGET)

            owners = {key[0] for key in _admitted(evidence)}

            assert owners == {id(first), id(second)}
            assert None not in owners

        finally:
            await first.close()
            await second.close()

    async def test_closing_a_direct_client_releases_its_admitted_leg(self, sdk: MagicMock) -> None:
        evidence, ledger = _evidence()
        guard = _guard(evidence)
        client = MeilisearchClient()

        await client.initialize(URL, transport_guard=guard, transport_target=TARGET)
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

        await client.close()

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _admitted(evidence) == []


class TestReworkFindings:
    async def test_vault_failed_setup_clears_client_and_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        guard = _guard(evidence)
        created = MagicMock()
        attempts = {"n": 0}
        monkeypatch.setattr(VaultClient, "_create_client", lambda self: created)

        async def renew(self: VaultClient) -> None:
            attempts["n"] += 1

            if attempts["n"] == 1:
                raise RuntimeError("token lookup failed")

        monkeypatch.setattr(VaultClient, "_start_token_renewal", renew)
        client = VaultClient(
            config=VaultConfig(
                url="https://vault.example",
                token="token",
                renew_token=True,
            )
        )

        with pytest.raises(RuntimeError):
            await client.initialize(transport_guard=guard, transport_target=TARGET)

        assert client._client is None
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None

        await client.initialize(transport_guard=guard, transport_target=TARGET)

        assert client._client is created
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        await client.close()
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None

    async def test_inference_http_closed_client_does_not_regain_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        guard = _guard(evidence)
        client = InferenceHttpClient()
        await client.initialize(
            "https://api.example",
            transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
            transport_guard=guard,
            transport_target=TARGET,
        )
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        triggered = False
        original = GuardedLifecycle.initialize

        async def hook(
            self: GuardedLifecycle,
            setup: Any,
            *,
            ready: Any,
        ) -> None:
            await original(self, setup, ready=ready)
            nonlocal triggered

            if not triggered:
                triggered = True
                await client.close()

        monkeypatch.setattr(GuardedLifecycle, "initialize", hook)

        await client.initialize(
            "https://api.example",
            transport_guard=guard,
            transport_target=TARGET,
        )

        assert client._InferenceHttpClient__client is None
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _admitted(evidence) == []

    async def test_inference_http_guard_swap_transfers_admitted_origins(
        self,
    ) -> None:
        evidence, ledger = _evidence()
        guard_a, guard_b = _guard(evidence), _guard(evidence)
        target_a, target_b = f"{TARGET}:a", f"{TARGET}:b"
        client = InferenceHttpClient()

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={})

        await client.initialize(
            "https://api.example",
            transport=httpx.MockTransport(handler),
            transport_guard=guard_a,
            transport_target=target_a,
        )
        await client.post_json("https://other.example/v1", {})

        assert any(key[2] == ("other.example", 443) for key in _admitted(evidence, target_a))

        await client.initialize(
            "https://api.example",
            transport_guard=guard_b,
            transport_target=target_b,
        )

        origins = {key[2] for key in _admitted(evidence, target_b) if key[0] == id(client)}
        assert origins == {("api.example", 443), ("other.example", 443)}
        assert ledger.current(target_a, CryptoPurpose.TRANSPORT) is None
        assert ledger.current(target_b, CryptoPurpose.TRANSPORT) is not None
        await client.close()

    async def test_duckdb_close_cancellation_still_releases_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(duckdb_module.duckdb, "connect", MagicMock())
        monkeypatch.setattr(duckdb_module, "ThreadPoolExecutor", MagicMock())
        client = DuckDbClient()
        await client.initialize(
            extensions=(),
            transport_legs=(_leg(TARGET),),
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        started = asyncio.Event()

        async def block(*args: Any, **kwargs: Any) -> None:
            started.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(duckdb_module.asyncio, "to_thread", block)
        task = asyncio.create_task(client.close())
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _admitted(evidence) == []

    async def test_bigquery_close_cancellation_still_releases_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        started = asyncio.Event()

        class _Session:
            async def close(self) -> None:
                started.set()
                await asyncio.Event().wait()

        monkeypatch.setattr(
            bigquery_module.transport, "session", lambda *args, **kwargs: _Session()
        )
        client = BigQueryClient()
        await client.initialize(
            "p",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        task = asyncio.create_task(client.close())
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _admitted(evidence) == []

    async def test_gcs_close_cancellation_still_releases_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        started = asyncio.Event()

        class _Storage:
            async def close(self) -> None:
                started.set()
                await asyncio.Event().wait()

        class _Session:
            async def close(self) -> None:
                return None

        monkeypatch.setattr(gcs_module, "Storage", lambda **kwargs: _Storage())
        monkeypatch.setattr(gcs_module.transport, "session", lambda *args, **kwargs: _Session())
        client = GCSClient()
        await client.initialize(
            "p",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        task = asyncio.create_task(client.close())
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _admitted(evidence) == []

    async def test_inngest_close_resets_judged_so_send_initializes_again(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for name in (
            "INNGEST_DEV",
            "INNGEST_BASE_URL",
            "INNGEST_API_BASE_URL",
            "INNGEST_EVENT_API_BASE_URL",
            "INNGEST_EVENT_KEY",
            "INNGEST_SIGNING_KEY",
        ):
            monkeypatch.delenv(name, raising=False)

        evidence, ledger = _evidence()
        guard = _guard(evidence)
        calls: list[dict[str, Any]] = []
        original = InngestClient.initialize

        async def spy(self: InngestClient, **kwargs: Any) -> None:
            calls.append(kwargs)
            await original(self, **kwargs)

        monkeypatch.setattr(InngestClient, "initialize", spy)
        client = InngestClient(
            app_id="forze-evidence-ownership",
            config=InngestConfig(is_production=True),
        )
        await client.initialize(transport_guard=guard, transport_target=TARGET)
        assert len(calls) == 1

        await client.close()
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        calls.clear()
        send = AsyncMock(return_value=[])
        monkeypatch.setattr(client.native, "send", send)

        await client.send([])

        assert len(calls) == 1
        assert send.await_count == 1


class _KafkaResource:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        pass

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    async def close(self) -> None:
        pass


class TestReinit:
    async def test_http_refused_reinit_preserves_the_old_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        allowed = TransportGuard(evidence=evidence)
        refusing = TransportGuard(
            policy=TransportPolicy(enforce=True),
            production=True,
            evidence=evidence,
        )
        client = HttpClient()
        await client.initialize(
            URL,
            transport=httpx.MockTransport(lambda request: httpx.Response(200)),
            transport_guard=allowed,
            transport_target=TARGET,
        )
        before = _sources(evidence)
        assert before

        with pytest.raises(CoreException):
            await client.initialize(URL, transport_guard=refusing, transport_target=TARGET)

        assert _sources(evidence) == before
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        await client.aclose()

    async def test_http_successful_reinit_records_the_new_admission_and_releases_the_old(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        evidence, ledger = _evidence()
        pki = make_pki(tmp_path)
        allowed = TransportGuard(evidence=evidence)
        new_policy = TransportPolicy(ca_file=pki.ca_file)
        replacement = TransportGuard(policy=new_policy, evidence=evidence)
        admitted_policies: list[TransportPolicy] = []
        original = TransportEvidence.admitted

        def spy(
            self: TransportEvidence,
            leg: TransportLeg,
            transport: TransportPolicy,
            *,
            tenant: Any = None,
            owner: Any = None,
            context: Any = None,
            refusing: bool = False,
            alternative: bool = False,
        ) -> bool:
            admitted_policies.append(transport)
            return original(
                self,
                leg,
                transport,
                tenant=tenant,
                owner=owner,
                context=context,
                refusing=refusing,
                alternative=alternative,
            )

        monkeypatch.setattr(TransportEvidence, "admitted", spy)
        client = HttpClient()
        await client.initialize(
            URL,
            transport=httpx.MockTransport(lambda request: httpx.Response(200)),
            transport_guard=allowed,
            transport_target=TARGET,
        )
        before = _sources(evidence)

        await client.initialize(URL, transport_guard=replacement, transport_target=TARGET)

        after = _sources(evidence)
        assert after
        assert set(after) == set(before)
        assert all(after[key] is not before[key] for key in before)
        assert admitted_policies[-1] is new_policy
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        await client.aclose()

    async def test_kafka_refused_reinit_preserves_the_old_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(kafka_module, "AIOKafkaProducer", _KafkaResource)
        monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _KafkaResource)
        allowed = TransportGuard(evidence=evidence)
        refusing = TransportGuard(
            policy=TransportPolicy(enforce=True, min_tls=TlsFloor.TLS1_3),
            production=True,
            evidence=evidence,
        )
        client = KafkaClient()
        config = KafkaConfig(security_protocol="SSL")
        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=allowed,
            transport_target=TARGET,
        )
        before = _sources(evidence)

        with pytest.raises(CoreException):
            await client.initialize(
                "broker.example:9093",
                config=config,
                transport_guard=refusing,
                transport_target=TARGET,
            )

        assert _sources(evidence) == before
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        await client.close()

    async def test_kafka_successful_reinit_records_the_new_admission_and_releases_the_old(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(kafka_module, "AIOKafkaProducer", _KafkaResource)
        monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _KafkaResource)
        allowed = TransportGuard(evidence=evidence)
        replacement = TransportGuard(
            policy=TransportPolicy(min_tls=TlsFloor.TLS1_2), evidence=evidence
        )
        client = KafkaClient()
        config = KafkaConfig(security_protocol="SSL")
        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=allowed,
            transport_target=TARGET,
        )
        before = _sources(evidence)

        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=replacement,
            transport_target=TARGET,
        )

        after = _sources(evidence)
        assert after
        assert set(after) == set(before)
        assert all(after[key] is not before[key] for key in before)
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        await client.close()

    async def test_duckdb_refused_reinit_preserves_the_old_evidence(self) -> None:
        evidence, ledger = _evidence()
        allowed = TransportGuard(evidence=evidence)
        refusing = TransportGuard(
            policy=TransportPolicy(enforce=True, min_tls=TlsFloor.TLS1_3),
            production=True,
            evidence=evidence,
        )
        client = DuckDbClient()
        await client.initialize(
            extensions=(),
            transport_legs=(_leg(TARGET),),
            transport_guard=allowed,
            transport_target=TARGET,
        )
        before = _sources(evidence)

        with pytest.raises(CoreException):
            await client.initialize(
                extensions=(),
                transport_legs=(_leg(TARGET),),
                transport_guard=refusing,
                transport_target=TARGET,
            )

        assert _sources(evidence) == before
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        await client.close()

    async def test_duckdb_successful_reinit_records_the_new_admission_and_releases_the_old(
        self,
    ) -> None:
        evidence, ledger = _evidence()
        allowed = TransportGuard(evidence=evidence)
        replacement = TransportGuard(
            policy=TransportPolicy(min_tls=TlsFloor.TLS1_2), evidence=evidence
        )
        client = DuckDbClient()
        await client.initialize(
            extensions=(),
            transport_legs=(_leg(TARGET),),
            transport_guard=allowed,
            transport_target=TARGET,
        )
        before = _sources(evidence)

        await client.initialize(
            extensions=(),
            transport_legs=(_leg(TARGET),),
            transport_guard=replacement,
            transport_target=TARGET,
        )

        after = _sources(evidence)
        assert after
        assert set(after) == set(before)
        assert all(after[key] is not before[key] for key in before)
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        await client.close()

    async def test_inngest_refused_reinit_preserves_the_old_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for name in (
            "INNGEST_DEV",
            "INNGEST_BASE_URL",
            "INNGEST_API_BASE_URL",
            "INNGEST_EVENT_API_BASE_URL",
            "INNGEST_EVENT_KEY",
            "INNGEST_SIGNING_KEY",
        ):
            monkeypatch.delenv(name, raising=False)

        evidence, ledger = _evidence()
        allowed = TransportGuard(evidence=evidence)
        refusing = TransportGuard(
            policy=TransportPolicy(enforce=True, min_tls=TlsFloor.TLS1_3),
            production=True,
            evidence=evidence,
        )
        client = InngestClient(
            app_id="forze-evidence-ownership",
            config=InngestConfig(is_production=True),
        )
        await client.initialize(transport_guard=allowed, transport_target=TARGET)
        before = _sources(evidence)
        assert len(before) == 2

        with pytest.raises(CoreException):
            await client.initialize(transport_guard=refusing, transport_target=TARGET)

        assert _sources(evidence) == before
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        await client.close()

    async def test_inngest_successful_reinit_records_the_new_admission_and_releases_the_old(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for name in (
            "INNGEST_DEV",
            "INNGEST_BASE_URL",
            "INNGEST_API_BASE_URL",
            "INNGEST_EVENT_API_BASE_URL",
            "INNGEST_EVENT_KEY",
            "INNGEST_SIGNING_KEY",
        ):
            monkeypatch.delenv(name, raising=False)

        evidence, ledger = _evidence()
        allowed = TransportGuard(evidence=evidence)
        replacement = TransportGuard(
            policy=TransportPolicy(min_tls=TlsFloor.TLS1_2), evidence=evidence
        )
        client = InngestClient(
            app_id="forze-evidence-ownership",
            config=InngestConfig(is_production=True),
        )
        await client.initialize(transport_guard=allowed, transport_target=TARGET)
        before = _sources(evidence)
        assert len(before) == 2

        await client.initialize(transport_guard=replacement, transport_target=TARGET)

        after = _sources(evidence)
        assert after
        assert set(after) == set(before)
        assert all(after[key] is not before[key] for key in before)
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        await client.close()

    async def test_reopening_under_another_ca_file_is_a_new_admission(
        self, sdk: MagicMock, tmp_path: Path
    ) -> None:
        evidence, _ = _evidence()
        pki = make_pki(tmp_path)
        first = MeilisearchClient()

        await first.initialize(
            URL,
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        await first.close()

        reopened = MeilisearchClient()
        await reopened.initialize(
            URL,
            transport_guard=_guard(evidence, ca_file=pki.ca_file),
            transport_target=TARGET,
        )

        try:
            owners = {key[0] for key in _admitted(evidence)}

            assert owners == {id(reopened)}
            assert None not in owners

        finally:
            await reopened.close()


class TestRenewal:
    async def test_renewal_probes_the_reopened_client_s_source(
        self,
        sdk: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        evidence, ledger = _evidence()
        (tmp_path / "first").mkdir()
        (tmp_path / "second").mkdir()
        first_pki = make_pki(tmp_path / "first")
        second_pki = make_pki(tmp_path / "second")
        clock = FrozenTimeSource(NOW)
        context_owner: dict[int, str | None] = {}
        probed: list[str | None] = []
        original_context = TransportPolicy.client_context

        def spy_context(self: TransportPolicy, **kwargs: Any) -> Any:
            if kwargs.get("groups") is not None:
                # The probe's context, built without restricting groups on this runtime.
                context = (
                    ssl.create_default_context(cafile=self.ca_file)
                    if self.ca_file is not None
                    else ssl.create_default_context()
                )

            else:
                context = original_context(self, **kwargs)

            context_owner[id(context)] = self.ca_file
            return context

        def fake_probe(
            host: str,
            port: int,
            context: Any,
            timeout: float,
            *,
            enforced: bool = False,
        ) -> KexObservation:
            probed.append(context_owner.get(id(context)))
            return KexObservation(
                verification="passed",
                negotiated="x25519mlkem768",
                limitations=frozenset({"not_enforced"}),
                observed_at=utcnow(),
            )

        monkeypatch.setattr(TransportPolicy, "client_context", spy_context)
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: True)
        monkeypatch.setattr(evidence_module, "probe_handshake", fake_probe)

        with bind_time_source(clock):
            first = MeilisearchClient()
            await first.initialize(
                URL,
                transport_guard=_guard(evidence, ca_file=first_pki.ca_file),
                transport_target=TARGET,
            )
            wait_for_probes(evidence)
            await first.close()

            reopened = MeilisearchClient()
            await reopened.initialize(
                URL,
                transport_guard=_guard(evidence, ca_file=second_pki.ca_file),
                transport_target=TARGET,
            )
            wait_for_probes(evidence)
            probed.clear()

            try:
                clock.instant += TTL / 2
                evidence.reprobe_due()
                wait_for_probes(evidence)

                assert probed == [second_pki.ca_file]
                record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)
                assert record is not None
                assert record.observed_at == clock.instant

            finally:
                await reopened.close()


class TestRelease:
    async def test_kafka_keeps_the_old_guard_after_a_refused_reinit_and_close_releases_its_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class _Resource:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                pass

            async def start(self) -> None:
                pass

            async def stop(self) -> None:
                pass

            async def close(self) -> None:
                pass

        evidence, ledger = _evidence()
        monkeypatch.setattr(kafka_module, "AIOKafkaProducer", _Resource)
        monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _Resource)
        allow = TransportGuard(evidence=evidence)
        refusing = TransportGuard(
            policy=TransportPolicy(enforce=True, min_tls=TlsFloor.TLS1_3),
            production=True,
            evidence=evidence,
        )
        client = KafkaClient()
        config = KafkaConfig(security_protocol="SSL")
        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=allow,
            transport_target=TARGET,
        )
        assert _admitted(evidence) == [(id(client), "leg", ("broker.example", 9093))]

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                "broker.example:9093",
                config=config,
                transport_guard=refusing,
                transport_target=TARGET,
            )

        assert caught.value.code == "core.transport.refused"
        await client.close()
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _admitted(evidence) == []

    async def test_closing_one_of_two_clients_on_the_same_target_keeps_the_other(
        self, sdk: MagicMock
    ) -> None:
        evidence, ledger = _evidence()
        guard = _guard(evidence)
        first, second = MeilisearchClient(), MeilisearchClient()
        await first.initialize(URL, transport_guard=guard, transport_target=TARGET)
        await second.initialize(URL, transport_guard=guard, transport_target=TARGET)

        await first.close()

        assert {key[0] for key in _admitted(evidence)} == {id(second)}
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        await second.close()

    async def test_closing_a_direct_client_leaves_other_clients_and_tenants(
        self, sdk: MagicMock
    ) -> None:
        evidence, ledger = _evidence()
        guard = _guard(evidence)
        first_target, second_target, tenant_target = (
            f"{TARGET}:first",
            f"{TARGET}:second",
            f"{TARGET}:tenant",
        )
        first, second = MeilisearchClient(), MeilisearchClient()
        await first.initialize(URL, transport_guard=guard, transport_target=first_target)
        await second.initialize(URL, transport_guard=guard, transport_target=second_target)
        tenant = ("pool", uuid4())
        evidence.admitted(_leg(tenant_target), TransportPolicy(), tenant=tenant)

        await first.close()

        assert ledger.current(first_target, CryptoPurpose.TRANSPORT) is None
        assert ledger.current(second_target, CryptoPurpose.TRANSPORT) is not None
        assert ledger.current(tenant_target, CryptoPurpose.TRANSPORT) is not None
        assert {key[0] for key in _admitted(evidence, second_target)} == {id(second)}
        assert [key[0] for key in _admitted(evidence, tenant_target)] == [tenant]
        await second.close()

    async def test_a_construction_failure_after_admit_releases_the_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        guard = _guard(evidence)
        client = MeilisearchClient()

        def boom(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("cannot build the SDK client")

        monkeypatch.setattr(meili_module, "AsyncClient", boom)

        with pytest.raises(RuntimeError):
            await client.initialize(URL, transport_guard=guard, transport_target=TARGET)

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _admitted(evidence) == []

    async def test_neo4j_construction_failure_after_admit_releases_the_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        guard = _guard(evidence)
        client = Neo4jClient()
        graph = MagicMock()
        graph.driver.side_effect = RuntimeError("cannot build the driver")
        monkeypatch.setattr(neo4j_module, "AsyncGraphDatabase", graph)

        with pytest.raises(RuntimeError):
            await client.initialize(
                "neo4j+s://graph.example", transport_guard=guard, transport_target=TARGET
            )

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _admitted(evidence) == []

    async def test_closing_the_http_client_releases_its_admitted_leg(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        client = HttpClient()
        await client.initialize(
            URL,
            transport=httpx.MockTransport(lambda request: httpx.Response(200)),
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        assert _admitted(evidence)[0][0] == id(client)

        await client.aclose()

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _admitted(evidence) == []
