"""Deployment key-exchange evidence is owned by the direct client that admitted it."""

from __future__ import annotations

import asyncio
import ssl
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import attrs
import httpx
import pytest

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    CryptoScope,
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
from forze.application.contracts.transport import guard as guard_module
from forze.application.contracts.transport.kex import KexObservation
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, GuardedLifecycle, bind_time_source, utcnow
from forze_clickhouse.kernel.client import ClickHouseClient, ClickHouseConfig
from forze_clickhouse.kernel.client import client as clickhouse_module
from forze_duckdb.kernel.client import DuckDbClient
from forze_duckdb.kernel.client import client as duckdb_module
from forze_gcs.kernel.client import GCSClient
from forze_gcs.kernel.client import client as gcs_module
from forze_http.kernel.client.client import HttpClient
from forze_inference.http.kernel import client as inference_module
from forze_inference.http.kernel.client import InferenceHttpClient
from forze_inference.sagemaker.kernel import client as sagemaker_module
from forze_inference.sagemaker.kernel.client import SageMakerRuntimeClient
from forze_kafka.kernel.client import KafkaClient, KafkaConfig
from forze_kafka.kernel.client import client as kafka_module
from forze_kms.aws.kernel.client import AwsKmsClient
from forze_kms.aws.kernel.client import client as aws_kms_module
from forze_kms.gcp.kernel.client import GcpKmsClient
from forze_kms.gcp.kernel.client import client as gcp_kms_module
from forze_kms.yc.kernel.client import YcKmsClient
from forze_kms.yc.kernel.client import client as yc_kms_module
from forze_meilisearch.kernel.client import MeilisearchClient
from forze_meilisearch.kernel.client import client as meili_module
from forze_mongo.kernel.client import MongoClient
from forze_mongo.kernel.client import client as mongo_module
from forze_neo4j.kernel.client import Neo4jClient
from forze_neo4j.kernel.client import client as neo4j_module
from forze_postgres.kernel.client import PostgresClient
from forze_postgres.kernel.client import client as postgres_module
from forze_rabbitmq.kernel.client import RabbitMQClient, RabbitMQConfig
from forze_rabbitmq.kernel.client import client as rabbitmq_module
from forze_redis.kernel.client import RedisClient
from forze_redis.kernel.client import client as redis_module
from forze_s3.kernel.client import S3Client
from forze_s3.kernel.client import client as s3_module
from forze_sandbox.container.kernel import client as sandbox_module
from forze_sandbox.container.kernel.client import ContainerEngine
from forze_sqs.kernel.client import SQSClient
from forze_sqs.kernel.client import client as sqs_module
from forze_temporal.kernel.client import TemporalClient, TemporalConfig
from forze_temporal.kernel.client import client as temporal_module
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


def _assert_token_owner(
    evidence: TransportEvidence,
    kind: str,
    origin: tuple[str, int],
    target: str = TARGET,
) -> Any:
    admitted = _admitted(evidence, target)
    assert len(admitted) == 1
    owner, leg, found = admitted[0]
    assert type(owner).__name__ == kind
    assert (leg, found) == ("leg", origin)
    return owner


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

    async def test_inference_http_refused_swap_preserves_the_old_evidence(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
        policy = CryptoPolicy(name="app/1", requirements=(KEX,), mode="enforce", evidence_ttl=TTL)
        evidence = TransportEvidence(ledger=ledger, policy=policy)
        pki = make_pki(tmp_path)
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        allowed = TransportGuard(policy=TransportPolicy(ca_file=pki.ca_file), evidence=evidence)
        refusing = TransportGuard(
            policy=TransportPolicy(enforce=True, ca_file=pki.ca_file),
            production=True,
            evidence=evidence,
        )
        client = InferenceHttpClient()
        await client.initialize(
            "https://api.example",
            transport_guard=allowed,
            transport_target=TARGET,
        )
        before_sources = _sources(evidence)
        before_record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)
        assert before_sources and before_record is not None

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                "https://api.example",
                transport_guard=refusing,
                transport_target=TARGET,
            )

        assert caught.value.code == "core.transport.refused"
        assert _sources(evidence) == before_sources
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is before_record
        assert client._InferenceHttpClient__guard is allowed
        await client.close()
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None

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
        release = asyncio.Event()
        calls = 0
        original = duckdb_module.asyncio.to_thread

        async def block(func: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            calls += 1
            if calls == 1:
                started.set()
                await release.wait()
            return await original(func, *args, **kwargs)

        monkeypatch.setattr(duckdb_module.asyncio, "to_thread", block)
        task = asyncio.create_task(client.close())
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        release.set()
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

    async def test_kafka_successful_reinit_reuses_owner_and_close_releases_evidence(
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
        token = _assert_token_owner(evidence, "_KafkaGeneration", ("broker.example", 9093))

        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=replacement,
            transport_target=TARGET,
        )

        after = _sources(evidence)
        assert after
        assert set(after) == set(before)
        assert all(key[0] is token for key in after)
        assert all(after[key] is before[key] for key in before)
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

        await client.close()
        assert _admitted(evidence) == []
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None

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
        assert _assert_token_owner(evidence, "_KafkaGeneration", ("broker.example", 9093))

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


class _BlockingConnection:
    def __init__(self, close_gate: asyncio.Event | None = None) -> None:
        self.is_closed = False
        self.close_gate = close_gate
        self.close_started = asyncio.Event()

    async def close(self) -> None:
        self.close_started.set()

        if self.close_gate is not None:
            await self.close_gate.wait()


class _BlockingKafkaResource:
    def __init__(
        self,
        *,
        start_gate: asyncio.Event | None = None,
        stop_gate: asyncio.Event | None = None,
        close_gate: asyncio.Event | None = None,
    ) -> None:
        self.start_gate = start_gate
        self.stop_gate = stop_gate
        self.close_gate = close_gate
        self.started = asyncio.Event()
        self.stopping = asyncio.Event()
        self.closing = asyncio.Event()

    async def start(self) -> None:
        self.started.set()

        if self.start_gate is not None:
            await self.start_gate.wait()

    async def stop(self) -> None:
        self.stopping.set()

        if self.stop_gate is not None:
            await self.stop_gate.wait()

    async def close(self) -> None:
        self.closing.set()

        if self.close_gate is not None:
            await self.close_gate.wait()


class TestCloseCancellation:
    async def test_rabbitmq_cancelled_close_before_the_lock_keeps_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        connect_started = asyncio.Event()
        release = asyncio.Event()
        connection = _BlockingConnection()

        async def connect(*args: Any, **kwargs: Any) -> _BlockingConnection:
            connect_started.set()
            await release.wait()
            return connection

        monkeypatch.setattr(rabbitmq_module, "connect_robust", connect)
        client = RabbitMQClient()
        initializing = asyncio.create_task(
            client.initialize(
                "amqps://broker.example:5671",
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )
        )
        await asyncio.wait_for(connect_started.wait(), 1)
        closing = asyncio.create_task(client.close())
        await asyncio.sleep(0)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        assert _assert_token_owner(evidence, "_RMQGeneration", ("broker.example", 5671))
        release.set()
        await initializing
        await client.close()
        assert _admitted(evidence) == []
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None

    async def test_kafka_interrupted_close_retires_predecessor_guard_until_release(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        old_evidence, _ = _evidence()
        new_evidence, _ = _evidence()
        old_guard = _guard(old_evidence)
        new_guard = _guard(new_evidence)
        admin_started = asyncio.Event()
        admin_release = asyncio.Event()
        admin_completed = asyncio.Event()

        class _Producer:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                pass

            async def start(self) -> None:
                pass

            async def stop(self) -> None:
                pass

        class _Admin:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                pass

            async def start(self) -> None:
                pass

            async def close(self) -> None:
                admin_started.set()
                await admin_release.wait()
                admin_completed.set()

        monkeypatch.setattr(kafka_module, "AIOKafkaProducer", _Producer)
        monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _Admin)
        client = KafkaClient()
        config = KafkaConfig(security_protocol="SSL")
        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=old_guard,
            transport_target=TARGET,
        )
        assert _assert_token_owner(old_evidence, "_KafkaGeneration", ("broker.example", 9093))

        task = asyncio.create_task(client.close())
        await admin_started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=new_guard,
            transport_target=TARGET,
        )
        assert _assert_token_owner(new_evidence, "_KafkaGeneration", ("broker.example", 9093))
        assert _assert_token_owner(old_evidence, "_KafkaGeneration", ("broker.example", 9093))

        admin_release.set()
        await admin_completed.wait()
        for _ in range(50):
            if not _admitted(old_evidence):
                break
            await asyncio.sleep(0.01)
        assert _admitted(old_evidence) == []

        await client.close()
        assert _admitted(new_evidence) == []

    async def test_rabbitmq_interrupted_close_retires_predecessor_guard_until_release(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        old_evidence, _ = _evidence()
        new_evidence, _ = _evidence()
        old_guard = _guard(old_evidence)
        new_guard = _guard(new_evidence)
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        close_started = asyncio.Event()
        close_release = asyncio.Event()
        old_close_completed = asyncio.Event()

        class _OldConnection:
            is_closed = False

            async def close(self) -> None:
                self.is_closed = True
                close_started.set()
                await close_release.wait()
                old_close_completed.set()

        class _NewConnection:
            is_closed = False

            async def close(self) -> None:
                self.is_closed = True

        old_connection = _OldConnection()
        new_connection = _NewConnection()
        connections = iter([old_connection, new_connection])

        async def connect(*args: Any, **kwargs: Any) -> Any:
            return next(connections)

        monkeypatch.setattr(rabbitmq_module, "connect_robust", connect)
        client = RabbitMQClient()
        await client.initialize(
            "amqps://broker.example:5671",
            transport_guard=old_guard,
            transport_target=TARGET,
        )
        assert _assert_token_owner(old_evidence, "_RMQGeneration", ("broker.example", 5671))

        task = asyncio.create_task(client.close())
        await close_started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        await client.initialize(
            "amqps://broker.example:5671",
            transport_guard=new_guard,
            transport_target=TARGET,
        )
        assert _assert_token_owner(new_evidence, "_RMQGeneration", ("broker.example", 5671))
        assert _assert_token_owner(old_evidence, "_RMQGeneration", ("broker.example", 5671))

        close_release.set()
        await old_close_completed.wait()
        for _ in range(50):
            if not _admitted(old_evidence):
                break
            await asyncio.sleep(0.01)
        assert _admitted(old_evidence) == []

        await client.close()
        assert _admitted(new_evidence) == []


def _hybrid_tls() -> MagicMock:
    return MagicMock(
        version=lambda: "TLSv1.3",
        session_reused=False,
        group=lambda: "X25519MLKEM768",
    )


class TestTransactionIsolation:
    def test_a_failed_transaction_keeps_another_clients_admission(self) -> None:
        evidence, ledger = _evidence()
        other_target = f"{TARGET}:other"
        done = threading.Event()

        def admit() -> None:
            evidence.admitted(_leg(other_target), TransportPolicy(), owner="other")
            done.set()

        with pytest.raises(RuntimeError, match="refused"), evidence.transaction():
            worker = threading.Thread(target=admit)
            worker.start()
            assert done.wait(2), "unrelated admission did not finish during the transaction"
            worker.join(timeout=2)
            raise RuntimeError("refused")

        assert ledger.current(other_target, CryptoPurpose.TRANSPORT) is not None
        assert _sources(evidence, other_target)

    def test_a_failed_transaction_keeps_an_unrelated_probe_record(self) -> None:
        evidence, ledger = _evidence()
        victim = f"{TARGET}:victim"
        evidence.admitted(_leg(victim), TransportPolicy(), owner="victim")
        before = ledger.current(victim, CryptoPurpose.TRANSPORT)
        assert before is not None
        assert "not_enforced" not in before.limitations

        def probe() -> None:
            evidence.observe(victim, "prober", ("probe.example", 5432), _hybrid_tls())

        with pytest.raises(RuntimeError, match="refused"), evidence.transaction():
            worker = threading.Thread(target=probe)
            worker.start()
            worker.join(timeout=2)
            assert not worker.is_alive()
            raise RuntimeError("refused")

        after = ledger.current(victim, CryptoPurpose.TRANSPORT)
        assert after is not None
        assert "not_enforced" in after.limitations

    def test_overlapping_transactions_keep_each_others_evidence(self) -> None:
        evidence, ledger = _evidence()
        other_target = f"{TARGET}:overlap"
        entered = threading.Event()
        proceed = threading.Event()
        errors: list[BaseException] = []

        def refused() -> None:
            try:
                with evidence.transaction():
                    entered.set()
                    assert proceed.wait(5)
                    raise RuntimeError("refused")
            except BaseException as error:
                errors.append(error)

        worker = threading.Thread(target=refused)
        worker.start()
        assert entered.wait(5)

        with evidence.transaction():
            evidence.admitted(_leg(other_target), TransportPolicy(), owner="other")

        proceed.set()
        worker.join(timeout=5)
        assert not worker.is_alive()
        assert [str(error) for error in errors] == ["refused"]
        assert ledger.current(other_target, CryptoPurpose.TRANSPORT) is not None
        assert _sources(evidence, other_target)

    def test_a_failed_transaction_drops_its_new_target(self) -> None:
        evidence, ledger = _evidence()
        created = f"{TARGET}:created"

        with pytest.raises(RuntimeError, match="refused"), evidence.transaction():
            evidence.admitted(_leg(created), TransportPolicy(), owner="new")
            raise RuntimeError("refused")

        assert _sources(evidence, created) == {}
        assert ledger.current(created, CryptoPurpose.TRANSPORT) is None

    def test_a_failed_transaction_restores_a_deleted_target(self) -> None:
        evidence, ledger = _evidence()
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
        before_sources = _sources(evidence, TARGET)
        before_record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)
        assert before_record is not None

        with pytest.raises(RuntimeError, match="refused"), evidence.transaction():
            evidence.forget("client")
            raise RuntimeError("refused")

        assert _sources(evidence, TARGET) == before_sources
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is before_record

    def test_a_failed_transaction_restores_a_recreated_target_s_facts(self) -> None:
        evidence, _ = _evidence()
        tenant_leg = attrs.evolve(_leg(TARGET), stack="rustls")
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")

        original = evidence._targets[TARGET]
        assert (original.scope, original.implementation, original.routed) == (
            CryptoScope.DEPLOYMENT,
            "python-ssl",
            False,
        )

        with pytest.raises(RuntimeError, match="refused"), evidence.transaction():
            evidence.forget("client")
            evidence.admitted(tenant_leg, TransportPolicy(), tenant="tenant-1")
            recreated = evidence._targets[TARGET]
            assert (recreated.scope, recreated.implementation, recreated.routed) == (
                CryptoScope.TENANT_STORAGE,
                "rustls",
                True,
            )
            raise RuntimeError("refused")

        restored = evidence._targets[TARGET]
        assert (restored.scope, restored.implementation, restored.routed) == (
            CryptoScope.DEPLOYMENT,
            "python-ssl",
            False,
        )

    def test_a_failed_add_source_transaction_keeps_a_concurrent_recreated_target_s_facts(
        self,
    ) -> None:
        evidence, ledger = _evidence()
        tenant_leg = attrs.evolve(_leg(TARGET), stack="rustls")
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="existing")
        done = threading.Event()

        def recreate() -> None:
            evidence.forget("existing")
            evidence.forget("added")
            evidence.admitted(tenant_leg, TransportPolicy(), tenant="tenant-1")
            done.set()

        with pytest.raises(RuntimeError, match="refused"), evidence.transaction():
            evidence.admitted(_leg(TARGET), TransportPolicy(), owner="added")
            worker = threading.Thread(target=recreate)
            worker.start()
            assert done.wait(2), "the concurrent recreate did not finish during the transaction"
            worker.join(timeout=2)
            raise RuntimeError("refused")

        recreated = evidence._targets[TARGET]
        assert (recreated.scope, recreated.implementation, recreated.routed) == (
            CryptoScope.TENANT_STORAGE,
            "rustls",
            True,
        )
        assert [key[0] for key in _admitted(evidence)] == ["tenant-1"]
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

    def test_a_failed_transaction_keeps_a_concurrent_observation_and_syncs_it(self) -> None:
        evidence, ledger = _evidence()
        victim = f"{TARGET}:shared"
        evidence.admitted(_leg(victim), TransportPolicy(), owner="client")
        evidence.admitted(_leg(victim), TransportPolicy(), owner="keep")

        def probe() -> None:
            evidence.observe(victim, "prober", ("probe.example", 5432), _hybrid_tls())

        with pytest.raises(RuntimeError, match="refused"), evidence.transaction():
            evidence.forget("client")
            worker = threading.Thread(target=probe)
            worker.start()
            worker.join(timeout=2)
            assert not worker.is_alive()
            raise RuntimeError("refused")

        sources = _sources(evidence, victim)
        assert ("client", "leg", ("db.internal.example", 5432)) in sources
        assert any(key[:2] == ("prober", "connection") for key in sources)
        record = ledger.current(victim, CryptoPurpose.TRANSPORT)
        assert record is not None
        assert "not_enforced" in record.limitations

    def test_nested_transactions_commit_and_roll_back_separately(self) -> None:
        evidence, ledger = _evidence()
        committed = f"{TARGET}:inner-committed"
        rolled = f"{TARGET}:inner-rolled"

        with evidence.transaction():
            with evidence.transaction():
                evidence.admitted(_leg(committed), TransportPolicy(), owner="inner")

            assert ledger.current(committed, CryptoPurpose.TRANSPORT) is None

            try:
                with evidence.transaction():
                    evidence.admitted(_leg(rolled), TransportPolicy(), owner="rolled")
                    raise RuntimeError("inner refused")
            except RuntimeError:
                pass

            assert _sources(evidence, rolled) == {}
            evidence.admitted(_leg(TARGET), TransportPolicy(), owner="outer")

        assert ledger.current(committed, CryptoPurpose.TRANSPORT) is not None
        assert ledger.current(rolled, CryptoPurpose.TRANSPORT) is None
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

    def test_a_failed_transaction_keeps_a_concurrent_overwrite(self) -> None:
        evidence, ledger = _evidence()
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
        captured: list[dict[tuple[Any, ...], Any]] = []

        def overwrite() -> None:
            evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
            captured.append(_sources(evidence, TARGET))

        with pytest.raises(RuntimeError, match="refused"), evidence.transaction():
            evidence.forget("client")
            worker = threading.Thread(target=overwrite)
            worker.start()
            worker.join(timeout=2)
            assert not worker.is_alive()
            raise RuntimeError("refused")

        assert captured
        assert _sources(evidence, TARGET) == captured[0]
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

    def test_a_failed_transaction_keeps_a_concurrent_removal(self) -> None:
        evidence, ledger = _evidence()
        target = f"{TARGET}:removed"

        def remove() -> None:
            evidence.forget("new")

        with pytest.raises(RuntimeError, match="refused"), evidence.transaction():
            evidence.admitted(_leg(target), TransportPolicy(), owner="new")
            worker = threading.Thread(target=remove)
            worker.start()
            worker.join(timeout=2)
            assert not worker.is_alive()
            raise RuntimeError("refused")

        assert _sources(evidence, target) == {}
        assert ledger.current(target, CryptoPurpose.TRANSPORT) is None

    def test_a_failed_transaction_restores_the_origin_cap(self) -> None:
        evidence, ledger = _evidence()
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="seed")
        tls = _hybrid_tls()

        for port in range(evidence_module.MAX_ORIGINS - 1):
            evidence.observe(TARGET, "client", ("h", port), tls)

        base = ledger.current(TARGET, CryptoPurpose.TRANSPORT)
        assert base is not None and "not_verified" not in base.limitations
        extra = attrs.evolve(_leg(TARGET), host="new.example", port=443)

        with pytest.raises(RuntimeError, match="refused"), evidence.transaction():
            evidence.admitted(extra, TransportPolicy(), owner="new")
            assert evidence._targets[TARGET].overflow is True
            raise RuntimeError("refused")

        assert evidence._targets[TARGET].overflow is False
        record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)
        assert record is not None and "not_verified" not in record.limitations

    def test_an_inner_rollback_keeps_the_outer_journal_consistent(self) -> None:
        evidence, ledger = _evidence()
        target = f"{TARGET}:nested-journal"

        with pytest.raises(RuntimeError, match="outer"), evidence.transaction():
            evidence.admitted(_leg(target), TransportPolicy(), owner="client")
            assert _sources(evidence, target)

            try:
                with evidence.transaction():
                    evidence.forget("client")
                    raise RuntimeError("inner")
            except RuntimeError:
                pass

            assert _sources(evidence, target)
            raise RuntimeError("outer")

        assert _sources(evidence, target) == {}
        assert ledger.current(target, CryptoPurpose.TRANSPORT) is None

    def test_an_inner_rollback_keeps_the_outer_commit_from_invalidating(self) -> None:
        evidence, ledger = _evidence()
        target = f"{TARGET}:nested-commit"

        with evidence.transaction():
            evidence.admitted(_leg(target), TransportPolicy(), owner="client")
            assert _sources(evidence, target)

            try:
                with evidence.transaction():
                    evidence.forget("client")
                    raise RuntimeError("inner")
            except RuntimeError:
                pass

            assert _sources(evidence, target)

        assert _sources(evidence, target)
        assert ledger.current(target, CryptoPurpose.TRANSPORT) is not None

    def test_a_deferred_invalidation_does_not_erase_a_newer_admission(self) -> None:
        evidence, ledger = _evidence()
        evidence.admitted(_leg(TARGET), TransportPolicy(), owner="old")
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        admitted = threading.Event()

        def admit_new_owner() -> None:
            evidence.admitted(_leg(TARGET), TransportPolicy(), owner="new")
            admitted.set()

        with evidence.transaction():
            evidence.forget("old")
            worker = threading.Thread(target=admit_new_owner)
            worker.start()
            assert admitted.wait(2), "new admission did not finish during the transaction"
            worker.join(timeout=2)
            assert not worker.is_alive()
            assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

        assert _sources(evidence, TARGET)
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None


class TestRetainedConnectionEvidence:
    def test_expired_retained_observations_do_not_taint_a_new_report(self) -> None:
        evidence, ledger = _evidence()

        with bind_time_source(FrozenTimeSource(NOW)):
            evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
            evidence.observe(TARGET, "client", ("db.internal.example", 5432), _hybrid_tls())
            evidence.forget_admitted("client")

        with bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))):
            evidence.observe(TARGET, "fresh", ("db.internal.example", 5432), _hybrid_tls())
            record = ledger.current(TARGET, CryptoPurpose.TRANSPORT)

        assert record is not None
        assert "not_verified" not in record.limitations
        assert ("client", "connection") not in {key[:2] for key in _sources(evidence, TARGET)}

    def test_a_target_kept_only_by_expired_retained_observations_is_dropped(self) -> None:
        evidence, ledger = _evidence()

        with bind_time_source(FrozenTimeSource(NOW)):
            evidence.admitted(_leg(TARGET), TransportPolicy(), owner="client")
            evidence.observe(TARGET, "client", ("db.internal.example", 5432), _hybrid_tls())
            evidence.forget_admitted("client")

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

        with bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))):
            evidence.reprobe_due()

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _sources(evidence, TARGET) == {}

    def test_a_routed_clients_connection_observations_go_with_its_release(self) -> None:
        evidence, ledger = _evidence()
        source = ("pool", uuid4())
        evidence.admitted(_leg(TARGET), TransportPolicy(), tenant=source)
        evidence.observe(TARGET, "client", ("db.internal.example", 5432), _hybrid_tls())
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

        evidence.forget(source)
        evidence.forget_admitted("client")

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        assert _sources(evidence, TARGET) == {}

    def test_reprobe_due_prunes_expired_retained_sources_without_mutation(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: True)

        def fail_context(self: Any, *args: Any, **kwargs: Any) -> None:
            raise OSError("cannot read ca")

        monkeypatch.setattr(TransportPolicy, "client_context", fail_context)
        leg = attrs.evolve(_leg(TARGET), accepts_context=True)
        tls = _hybrid_tls()

        with bind_time_source(FrozenTimeSource(NOW)):
            evidence.admitted(leg, TransportPolicy(), owner="leg-client")
            evidence.observe(TARGET, "closed-client", ("db.internal.example", 5432), tls)
            evidence.forget_admitted("closed-client")

        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

        with bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))):
            evidence.reprobe_due()

        assert ("closed-client", "connection") not in {
            key[:2] for key in _sources(evidence, TARGET)
        }


def _enforcing_evidence() -> tuple[TransportGuard, TransportEvidence, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
    policy = CryptoPolicy(name="app/1", requirements=(KEX,), mode="enforce", evidence_ttl=TTL)
    evidence = TransportEvidence(ledger=ledger, policy=policy)
    guard = TransportGuard(policy=TransportPolicy(enforce=True), production=True, evidence=evidence)
    return guard, evidence, ledger


async def _open_sandbox_engine(guard: TransportGuard) -> None:
    ContainerEngine(
        "https://daemon.example",
        timeout=1.0,
        transport_guard=guard,
        transport_target=TARGET,
    )


_INITIAL_ADMISSIONS: list[tuple[str, Any]] = [
    (
        "clickhouse",
        lambda guard: ClickHouseClient().initialize(
            ClickHouseConfig(host="olap.example", secure=True),
            transport_guard=guard,
            transport_target=TARGET,
        ),
    ),
    (
        "gcs",
        lambda guard: GCSClient().initialize("p", transport_guard=guard, transport_target=TARGET),
    ),
    (
        "inference",
        lambda guard: InferenceHttpClient().initialize(
            "https://api.example", transport_guard=guard, transport_target=TARGET
        ),
    ),
    (
        "sagemaker",
        lambda guard: SageMakerRuntimeClient().initialize(
            endpoint_url="https://runtime.example",
            transport_guard=guard,
            transport_target=TARGET,
        ),
    ),
    (
        "kafka",
        lambda guard: KafkaClient().initialize(
            "broker.example:9093",
            config=KafkaConfig(security_protocol="SSL"),
            transport_guard=guard,
            transport_target=TARGET,
        ),
    ),
    (
        "aws_kms",
        lambda guard: AwsKmsClient().initialize(
            region_name="us-east-1", transport_guard=guard, transport_target=TARGET
        ),
    ),
    (
        "gcp_kms",
        lambda guard: GcpKmsClient().initialize(transport_guard=guard, transport_target=TARGET),
    ),
    (
        "yc_kms",
        lambda guard: YcKmsClient().initialize(transport_guard=guard, transport_target=TARGET),
    ),
    (
        "meilisearch",
        lambda guard: MeilisearchClient().initialize(
            URL, transport_guard=guard, transport_target=TARGET
        ),
    ),
    (
        "mongo",
        lambda guard: MongoClient().initialize(
            "mongodb+srv://cluster.example/app",
            db_name="app",
            transport_guard=guard,
            transport_target=TARGET,
        ),
    ),
    (
        "neo4j",
        lambda guard: Neo4jClient().initialize(
            "neo4j+s://graph.example", transport_guard=guard, transport_target=TARGET
        ),
    ),
    (
        "postgres",
        lambda guard: PostgresClient().initialize(
            "host=db.example sslmode=verify-full",
            transport_guard=guard,
            transport_target=TARGET,
        ),
    ),
    (
        "rabbitmq",
        lambda guard: RabbitMQClient().initialize(
            "amqps://broker.example:5671", transport_guard=guard, transport_target=TARGET
        ),
    ),
    (
        "redis",
        lambda guard: RedisClient().initialize(
            "rediss://cache.example/0", transport_guard=guard, transport_target=TARGET
        ),
    ),
    (
        "s3",
        lambda guard: S3Client().initialize(
            "https://s3.example",
            access_key_id="k",
            secret_access_key="s",
            transport_guard=guard,
            transport_target=TARGET,
        ),
    ),
    (
        "sqs",
        lambda guard: SQSClient().initialize(
            "https://sqs.example",
            access_key_id="k",
            secret_access_key="s",
            region_name="us-east-1",
            transport_guard=guard,
            transport_target=TARGET,
        ),
    ),
    (
        "vault",
        lambda guard: VaultClient(
            config=VaultConfig(url="https://vault.example", token="token")
        ).initialize(transport_guard=guard, transport_target=TARGET),
    ),
    (
        "temporal",
        lambda guard: TemporalClient().initialize(
            "temporal.example:7233",
            config=TemporalConfig(tls=True),
            transport_guard=guard,
            transport_target=TARGET,
        ),
    ),
    (
        "sandbox",
        _open_sandbox_engine,
    ),
]


class TestAdapterOwnershipFindings:
    @pytest.mark.parametrize(
        ("name", "initialize"),
        _INITIAL_ADMISSIONS,
        ids=[name for name, _ in _INITIAL_ADMISSIONS],
    )
    async def test_an_initial_refusal_leaves_no_owner_source(
        self,
        monkeypatch: pytest.MonkeyPatch,
        name: str,
        initialize: Any,
    ) -> None:
        del name
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        monkeypatch.setattr(guard_module, "kex_capable", lambda: False)
        guard, evidence, ledger = _enforcing_evidence()

        with pytest.raises(CoreException) as caught:
            await initialize(guard)

        assert caught.value.code == "core.transport.refused"
        assert _admitted(evidence) == []
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None

    async def test_an_http_guard_swap_keeps_its_admitted_destination_legs(self) -> None:
        evidence, ledger = _evidence()
        client = HttpClient()
        await client.initialize(
            URL,
            transport=httpx.MockTransport(lambda request: httpx.Response(200)),
            transport_guard=TransportGuard(evidence=evidence),
            transport_target=TARGET,
        )

        try:
            await client.request("GET", "https://other.example/hook")
            assert any(key[2] == ("other.example", 443) for key in _sources(evidence, TARGET))

            await client.initialize(
                URL,
                transport_guard=TransportGuard(evidence=evidence),
                transport_target=TARGET,
            )

            assert any(key[2] == ("other.example", 443) for key in _sources(evidence, TARGET))
            assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        finally:
            await client.aclose()

    async def test_an_http_refused_destination_does_not_block_an_exempt_service(self) -> None:
        sent: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            sent.append(str(request.url))

            return httpx.Response(200)

        client = HttpClient()
        await client.initialize(
            "http://api.example/v1",
            transport=httpx.MockTransport(handler),
        )

        try:
            await client.request("GET", "http://api.example/other")
            client.admit_service("http://api.example/v2", target="http_service:exempt")
            refusing = TransportGuard(
                policy=TransportPolicy(enforce=True),
                production=True,
                exempt=frozenset({"http_service:exempt"}),
            )

            with pytest.raises(CoreException) as caught:
                await client.initialize(
                    "http://api.example/v1",
                    transport_guard=refusing,
                    transport_target=TARGET,
                )

            assert caught.value.code == "core.transport.refused"
            await client.request("GET", "http://api.example/v2/x")

        finally:
            await client.aclose()

        assert sent == ["http://api.example/other", "http://api.example/v2/x"]

    async def test_kafka_cancelled_consumer_stop_still_readmits(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, _ = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        gate = asyncio.Event()
        consumer = _BlockingKafkaResource(stop_gate=gate)
        monkeypatch.setattr(kafka_module, "AIOKafkaProducer", _KafkaResource)
        monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _KafkaResource)
        client = KafkaClient()
        config = KafkaConfig(security_protocol="SSL")
        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        client._KafkaClient__consumers[("g", "m", ("t",))] = consumer
        closing = asyncio.create_task(client.close())
        await asyncio.wait_for(consumer.stopping.wait(), 1)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        await client.initialize(
            "broker.example:9093",
            config=config,
        )
        assert _assert_token_owner(evidence, "_KafkaGeneration", ("broker.example", 9093))
        gate.set()
        await client.close()

    async def test_kafka_cancelled_producer_stop_retains_client_until_release(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, _ = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        gate = asyncio.Event()
        producer = _BlockingKafkaResource(stop_gate=gate)
        monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: producer)
        monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _KafkaResource)
        client = KafkaClient()
        config = KafkaConfig(security_protocol="SSL")
        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        closing = asyncio.create_task(client.close())
        await asyncio.wait_for(producer.stopping.wait(), 1)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        assert client._KafkaClient__producer is None
        assert client._KafkaClient__admin is None
        gate.set()
        await client.close()
        assert client._KafkaClient__producer is None
        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        assert _assert_token_owner(evidence, "_KafkaGeneration", ("broker.example", 9093))
        await client.close()

    async def test_kafka_cancelled_admin_close_retains_client_until_release(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, _ = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        gate = asyncio.Event()
        admin = _BlockingKafkaResource(close_gate=gate)
        monkeypatch.setattr(kafka_module, "AIOKafkaProducer", _KafkaResource)
        monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", lambda *a, **k: admin)
        client = KafkaClient()
        config = KafkaConfig(security_protocol="SSL")
        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        closing = asyncio.create_task(client.close())
        await asyncio.wait_for(admin.closing.wait(), 1)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        assert client._KafkaClient__producer is None
        assert client._KafkaClient__admin is None
        gate.set()
        await client.close()
        assert client._KafkaClient__admin is None
        await client.initialize(
            "broker.example:9093",
            config=config,
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        assert _assert_token_owner(evidence, "_KafkaGeneration", ("broker.example", 9093))
        await client.close()

    async def test_rabbitmq_cancelled_requeue_keeps_evidence_until_close(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        connection = _BlockingConnection()
        started = asyncio.Event()
        release = asyncio.Event()

        async def connect(*args: Any, **kwargs: Any) -> _BlockingConnection:
            return connection

        async def blocking_nack(self: RabbitMQClient) -> None:
            started.set()
            await release.wait()

        monkeypatch.setattr(rabbitmq_module, "connect_robust", connect)
        monkeypatch.setattr(RabbitMQClient, "_RabbitMQClient__nack_pending_on_close", blocking_nack)
        client = RabbitMQClient()
        await client.initialize(
            "amqps://broker.example:5671",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        closing = asyncio.create_task(client.close())
        await asyncio.wait_for(started.wait(), 1)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        await client.initialize(
            "amqps://broker.example:5671",
        )
        assert _assert_token_owner(evidence, "_RMQGeneration", ("broker.example", 5671))
        release.set()
        await client.close()
        assert _admitted(evidence) == []
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None

    async def test_rabbitmq_cancelled_connection_close_resets_dead_letter_state(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, _ = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        gate = asyncio.Event()
        connection = _BlockingConnection(gate)

        async def connect(*args: Any, **kwargs: Any) -> _BlockingConnection:
            return connection

        monkeypatch.setattr(rabbitmq_module, "connect_robust", connect)
        client = RabbitMQClient()
        await client.initialize(
            "amqps://broker.example:5671/old",
            config=RabbitMQConfig(dead_letter_exchange="old.dlx"),
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        old_channel = MagicMock()
        old_channel.declare_exchange = AsyncMock()
        old_dlq = MagicMock()
        old_dlq.bind = AsyncMock()
        old_channel.declare_queue = AsyncMock(return_value=old_dlq)
        await client._RabbitMQClient__ensure_dead_letter(old_channel)  # type: ignore[attr-defined]
        assert client._RabbitMQClient__dead_letter_ready is True  # type: ignore[attr-defined]
        closing = asyncio.create_task(client.close())
        await asyncio.wait_for(connection.close_started.wait(), 1)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        await client.initialize(
            "amqps://broker.example:5671/new",
            config=RabbitMQConfig(dead_letter_exchange="new.dlx"),
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        admitted = _admitted(evidence)
        assert len(admitted) == 2
        assert {entry[2] for entry in admitted} == {("broker.example", 5671)}
        owners = {entry[0] for entry in admitted}
        assert len(owners) == 2
        assert all(type(owner).__name__ == "_RMQGeneration" for owner in owners)
        new_channel = MagicMock()
        new_channel.declare_exchange = AsyncMock()
        new_dlq = MagicMock()
        new_dlq.bind = AsyncMock()
        new_channel.declare_queue = AsyncMock(return_value=new_dlq)
        await client._RabbitMQClient__ensure_dead_letter(new_channel)  # type: ignore[attr-defined]

        assert new_channel.declare_exchange.await_count == 1
        gate.set()
        await client.close()


class _FakeClientCM:
    def __init__(
        self,
        value: Any,
        *,
        enter_error: Exception | None = None,
    ) -> None:
        self.value = value
        self.enter_error = enter_error
        self.exited = False

    async def __aenter__(self) -> Any:
        if self.enter_error is not None:
            raise self.enter_error

        return self.value

    async def __aexit__(self, *exc: Any) -> bool:
        self.exited = True
        return False


class _FakeAwsSession:
    def __init__(
        self,
        value: Any | None = None,
        *,
        client_error: Exception | None = None,
        enter_error: Exception | None = None,
    ) -> None:
        self.value = value if value is not None else MagicMock()
        self.client_error = client_error
        self.enter_error = enter_error
        self.created: list[_FakeClientCM] = []

    def client(self, service: str, **kwargs: Any) -> _FakeClientCM:
        if self.client_error is not None:
            raise self.client_error

        cm = _FakeClientCM(self.value, enter_error=self.enter_error)
        self.created.append(cm)
        return cm


async def _reinit_and_close(
    client: Any,
    evidence: TransportEvidence,
    ledger: InMemoryCryptoEvidenceLedger,
    initialize: Any,
    *,
    reuse_token: bool = False,
) -> None:
    first = _guard(evidence)
    second = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_2), evidence=evidence)

    await initialize(first)
    before = _sources(evidence)
    assert before
    assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

    await initialize(second)
    after = _sources(evidence)
    assert after
    assert set(after) == set(before)

    if reuse_token:
        assert all(after[key] is before[key] for key in before)
    else:
        assert all(after[key] is not before[key] for key in before)

    await initialize(second)

    await client.close()
    assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
    assert _admitted(evidence) == []


class TestReworkCoverage:
    async def test_clickhouse_reinit_and_close_cover_evidence_lifecycle(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        monkeypatch.setattr(clickhouse_module, "create_async_client", AsyncMock())
        client = ClickHouseClient()
        config = ClickHouseConfig(host="olap.example", secure=True)

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(config, transport_guard=guard, transport_target=TARGET)

        await _reinit_and_close(client, evidence, ledger, initialize)

        monkeypatch.setattr(
            clickhouse_module,
            "create_async_client",
            AsyncMock(side_effect=RuntimeError("cannot connect clickhouse")),
        )

        with pytest.raises(RuntimeError, match="cannot connect clickhouse"):
            await ClickHouseClient().initialize(
                config,
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_aws_kms_reinit_swaps_evidence(self, monkeypatch: pytest.MonkeyPatch) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        session = _FakeAwsSession()
        monkeypatch.setattr(aws_kms_module.aioboto3, "Session", lambda: session)
        client = AwsKmsClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                region_name="us-east-1",
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

        monkeypatch.setattr(
            aws_kms_module.aioboto3,
            "Session",
            lambda: _FakeAwsSession(enter_error=RuntimeError("cannot enter kms")),
        )

        with pytest.raises(RuntimeError, match="cannot enter kms"):
            await AwsKmsClient().initialize(
                region_name="us-east-1",
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_gcp_kms_reinit_swaps_evidence(self, monkeypatch: pytest.MonkeyPatch) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        built = MagicMock()
        built.transport.close = AsyncMock()
        monkeypatch.setattr(
            gcp_kms_module,
            "KeyManagementServiceAsyncClient",
            MagicMock(return_value=built),
        )
        client = GcpKmsClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(transport_guard=guard, transport_target=TARGET)

        await _reinit_and_close(client, evidence, ledger, initialize)

        monkeypatch.setattr(
            gcp_kms_module,
            "KeyManagementServiceAsyncClient",
            MagicMock(side_effect=RuntimeError("cannot build gcp kms")),
        )

        with pytest.raises(RuntimeError, match="cannot build gcp kms"):
            await GcpKmsClient().initialize(
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_yc_kms_reinit_and_failed_build_cover_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        sdk = MagicMock()
        sdk.client = MagicMock(side_effect=lambda _stub: MagicMock())
        monkeypatch.setattr(yc_kms_module.yandexcloud, "SDK", MagicMock(return_value=sdk))
        client = YcKmsClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(transport_guard=guard, transport_target=TARGET)

        await _reinit_and_close(client, evidence, ledger, initialize)

        failing = YcKmsClient()
        monkeypatch.setattr(
            yc_kms_module.yandexcloud,
            "SDK",
            MagicMock(side_effect=RuntimeError("cannot build SDK")),
        )

        with pytest.raises(RuntimeError, match="cannot build SDK"):
            await failing.initialize(
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_mongo_reinit_swaps_evidence(self, monkeypatch: pytest.MonkeyPatch) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        built = MagicMock()
        built.close = AsyncMock()
        monkeypatch.setattr(mongo_module, "AsyncMongoClient", MagicMock(return_value=built))
        client = MongoClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                "mongodb+srv://cluster.example/app",
                db_name="app",
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

    async def test_postgres_reinit_and_failed_open_cover_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        pool = MagicMock()
        pool.open = AsyncMock()
        pool.close = AsyncMock()
        monkeypatch.setattr(
            postgres_module,
            "AsyncConnectionPool",
            MagicMock(return_value=pool),
        )
        client = PostgresClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                "host=db.example sslmode=verify-full",
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

        failing_pool = MagicMock()
        failing_pool.open = AsyncMock(side_effect=RuntimeError("cannot open pool"))
        monkeypatch.setattr(
            postgres_module,
            "AsyncConnectionPool",
            MagicMock(return_value=failing_pool),
        )

        with pytest.raises(RuntimeError, match="cannot open pool"):
            await PostgresClient().initialize(
                "host=db.example sslmode=verify-full",
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_redis_reinit_swaps_evidence(self, monkeypatch: pytest.MonkeyPatch) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        pool = MagicMock()
        pool.disconnect = AsyncMock()
        redis_client = MagicMock()
        redis_client.ping = AsyncMock()
        redis_client.aclose = AsyncMock()
        monkeypatch.setattr(redis_module.ConnectionPool, "from_url", MagicMock(return_value=pool))
        monkeypatch.setattr(redis_module, "Redis", MagicMock(return_value=redis_client))
        client = RedisClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                "rediss://cache.example/0",
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

    async def test_s3_reinit_and_failed_build_cover_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        monkeypatch.setattr(
            s3_module.aioboto3,
            "Session",
            lambda: _FakeAwsSession(),
        )
        client = S3Client()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                "https://s3.example",
                access_key_id="k",
                secret_access_key="s",
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

        monkeypatch.setattr(
            s3_module.aioboto3,
            "Session",
            lambda: _FakeAwsSession(client_error=RuntimeError("cannot build S3")),
        )

        with pytest.raises(RuntimeError, match="cannot build S3"):
            await S3Client().initialize(
                "https://s3.example",
                access_key_id="k",
                secret_access_key="s",
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_sqs_reinit_and_failed_build_cover_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        monkeypatch.setattr(
            sqs_module.aioboto3,
            "Session",
            lambda: _FakeAwsSession(),
        )
        client = SQSClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                "https://sqs.example",
                access_key_id="k",
                secret_access_key="s",
                region_name="us-east-1",
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

        monkeypatch.setattr(
            sqs_module.aioboto3,
            "Session",
            lambda: _FakeAwsSession(client_error=RuntimeError("cannot build SQS")),
        )

        with pytest.raises(RuntimeError, match="cannot build SQS"):
            await SQSClient().initialize(
                "https://sqs.example",
                access_key_id="k",
                secret_access_key="s",
                region_name="us-east-1",
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_temporal_reinit_swaps_evidence(self, monkeypatch: pytest.MonkeyPatch) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        monkeypatch.setattr(
            temporal_module.Client,
            "connect",
            AsyncMock(return_value=MagicMock()),
        )
        client = TemporalClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                "temporal.example:7233",
                config=TemporalConfig(tls=True),
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

    async def test_sagemaker_reinit_and_failed_build_cover_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        monkeypatch.setattr(
            sagemaker_module.aioboto3,
            "Session",
            lambda: _FakeAwsSession(),
        )
        client = SageMakerRuntimeClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                endpoint_url="https://runtime.example",
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

        monkeypatch.setattr(
            sagemaker_module.aioboto3,
            "Session",
            lambda: _FakeAwsSession(enter_error=RuntimeError("cannot enter runtime")),
        )

        with pytest.raises(RuntimeError, match="cannot enter runtime"):
            await SageMakerRuntimeClient().initialize(
                endpoint_url="https://runtime.example",
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_vault_reinit_swaps_evidence(self, monkeypatch: pytest.MonkeyPatch) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        monkeypatch.setattr(VaultClient, "_create_client", lambda self: MagicMock())
        client = VaultClient(config=VaultConfig(url="https://vault.example", token="token"))

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(transport_guard=guard, transport_target=TARGET)

        await _reinit_and_close(client, evidence, ledger, initialize)

    async def test_meilisearch_reinit_swaps_evidence(self, sdk: MagicMock) -> None:
        evidence, ledger = _evidence()
        client = MeilisearchClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                URL,
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

    async def test_neo4j_reinit_swaps_evidence(self, monkeypatch: pytest.MonkeyPatch) -> None:
        evidence, ledger = _evidence()
        driver = MagicMock()
        driver.close = AsyncMock()
        graph = MagicMock()
        graph.driver.return_value = driver
        monkeypatch.setattr(neo4j_module, "AsyncGraphDatabase", graph)
        client = Neo4jClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                "neo4j+s://graph.example",
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

    async def test_gcs_reinit_swaps_evidence(self, monkeypatch: pytest.MonkeyPatch) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)

        class _Storage:
            async def close(self) -> None:
                return None

        class _Session:
            async def close(self) -> None:
                return None

        monkeypatch.setattr(gcs_module, "Storage", lambda **kwargs: _Storage())
        monkeypatch.setattr(gcs_module.transport, "session", lambda *a, **kw: _Session())
        client = GCSClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                "p",
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize)

        monkeypatch.setattr(
            gcs_module,
            "Storage",
            MagicMock(side_effect=RuntimeError("cannot build gcs")),
        )

        with pytest.raises(RuntimeError, match="cannot build gcs"):
            await GCSClient().initialize(
                "p",
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_rabbitmq_reinit_keeps_token_evidence_until_close(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        connection = _BlockingConnection()
        connection.close = AsyncMock()

        async def connect(*args: Any, **kwargs: Any) -> _BlockingConnection:
            return connection

        monkeypatch.setattr(rabbitmq_module, "connect_robust", connect)
        client = RabbitMQClient()

        async def initialize(guard: TransportGuard) -> None:
            await client.initialize(
                "amqps://broker.example:5671",
                transport_guard=guard,
                transport_target=TARGET,
            )

        await _reinit_and_close(client, evidence, ledger, initialize, reuse_token=True)

        async def failing_connect(*args: Any, **kwargs: Any) -> _BlockingConnection:
            raise RuntimeError("cannot connect rabbit")

        monkeypatch.setattr(rabbitmq_module, "connect_robust", failing_connect)

        with pytest.raises(RuntimeError, match="cannot connect rabbit"):
            await RabbitMQClient().initialize(
                "amqps://broker.example:5671",
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_inference_http_failed_build_forgets_its_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for transport in (
            None,
            httpx.MockTransport(lambda request: httpx.Response(200, json={})),
        ):
            evidence, ledger = _evidence()
            monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
            monkeypatch.setattr(
                inference_module.httpx,
                "AsyncClient",
                MagicMock(side_effect=RuntimeError("cannot build client")),
            )
            client = InferenceHttpClient()

            with pytest.raises(RuntimeError, match="cannot build client"):
                await client.initialize(
                    "https://api.example",
                    transport=transport,
                    transport_guard=_guard(evidence),
                    transport_target=TARGET,
                )

            assert _admitted(evidence) == []
            assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
            monkeypatch.undo()

    async def test_inference_http_adopt_returns_when_leg_is_gone(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, _ = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        allowed = _guard(evidence)
        replacement = TransportGuard(
            policy=TransportPolicy(min_tls=TlsFloor.TLS1_2),
            evidence=evidence,
        )
        client = InferenceHttpClient()
        await client.initialize(
            "https://api.example",
            transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
            transport_guard=allowed,
            transport_target=TARGET,
        )
        before = _sources(evidence)
        client._InferenceHttpClient__leg = None

        await client.initialize(
            "https://api.example",
            transport_guard=replacement,
            transport_target=TARGET,
        )

        assert _sources(evidence) == before
        await client.close()

    async def test_sandbox_container_failed_build_forgets_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, _ = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        monkeypatch.setattr(
            sandbox_module.httpx,
            "AsyncClient",
            MagicMock(side_effect=RuntimeError("cannot build engine")),
        )

        with pytest.raises(RuntimeError, match="cannot build engine"):
            ContainerEngine(
                "https://daemon.example",
                timeout=1.0,
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

    async def test_gcs_close_reports_storage_session_and_credential_errors(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class _FailingStorage:
            async def close(self) -> None:
                raise RuntimeError("storage close failed")

        class _FailingSession:
            async def close(self) -> None:
                raise RuntimeError("session close failed")

        monkeypatch.setattr(gcs_module, "Storage", lambda **kwargs: _FailingStorage())
        monkeypatch.setattr(gcs_module.transport, "session", lambda *a, **kw: _FailingSession())
        client = GCSClient()
        await client.initialize("p")
        credential_path = MagicMock()
        credential_path.release.side_effect = RuntimeError("release failed")
        client._GCSClient__credential_path = credential_path

        with pytest.raises(ExceptionGroup) as caught:
            await client.close()

        messages = [str(error) for error in caught.value.exceptions]
        assert messages == ["storage close failed", "release failed"]

    async def test_legacy_evidence_double_and_connection_only_forget(self) -> None:
        class _LegacyEvidence:
            def __init__(self) -> None:
                self.forgotten: list[Any] = []

            def strict_groups(self, target: str) -> tuple[str, ...] | None:
                return None

            def admitted(self, *args: Any, **kwargs: Any) -> bool:
                return True

            def forget(self, owner: Any) -> None:
                self.forgotten.append(owner)

        legacy = _LegacyEvidence()
        legacy_guard = TransportGuard(evidence=legacy)  # type: ignore[arg-type]
        legacy_guard.admit(_leg(TARGET), owner="client")
        legacy_guard.forget_admitted("client")

        assert legacy.forgotten == ["client"]

        evidence, _ = _evidence()
        evidence.observe(
            TARGET,
            "client",
            ("db.internal.example", 5432),
            MagicMock(
                version=lambda: "TLSv1.3",
                session_reused=False,
                group=lambda: "X25519MLKEM768",
            ),
        )
        evidence.forget_admitted("client")

        assert _admitted(evidence) == []

        seeded, _ = _evidence()
        seeded.admitted(_leg(TARGET), TransportPolicy(), owner="other")
        seeded.admitted(_leg(TARGET), TransportPolicy(), owner="client")
        seeded.forget_admitted("client")
        seeded.forget_admitted("missing")

        assert _admitted(seeded) == [("other", "leg", ("db.internal.example", 5432))]

    async def test_rabbitmq_close_ignores_channel_and_connection_close_errors(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        connection = _BlockingConnection()
        connection.close = AsyncMock(side_effect=RuntimeError("connection close failed"))

        async def connect(*args: Any, **kwargs: Any) -> _BlockingConnection:
            return connection

        monkeypatch.setattr(rabbitmq_module, "connect_robust", connect)
        client = RabbitMQClient()
        await client.initialize(
            "amqps://broker.example:5671",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        channel = MagicMock(is_closed=False)
        channel.close = AsyncMock(side_effect=RuntimeError("channel close failed"))
        client._RabbitMQClient__pending_channel = channel

        await client.close()

        channel.close.assert_awaited_once()
        connection.close.assert_awaited_once()
        # A failed connection close leaves the release unconfirmed, so the client keeps
        # both the connection and its evidence for a retry instead of forgetting them.
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

        await client.close()

        assert connection.close.await_count == 2
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None

    async def test_redis_ping_failure_forgets_and_close_stops_the_hub(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, _ = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        pool = MagicMock()
        pool.disconnect = AsyncMock()
        redis_client = MagicMock()
        redis_client.ping = AsyncMock(side_effect=RuntimeError("cannot ping"))
        redis_client.aclose = AsyncMock()
        monkeypatch.setattr(redis_module.ConnectionPool, "from_url", MagicMock(return_value=pool))
        monkeypatch.setattr(redis_module, "Redis", MagicMock(return_value=redis_client))

        with pytest.raises(RuntimeError, match="cannot ping"):
            await RedisClient().initialize(
                "rediss://cache.example/0",
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )

        assert _admitted(evidence) == []

        redis_client.ping = AsyncMock()
        client = RedisClient()
        await client.initialize(
            "rediss://cache.example/0",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        hub = MagicMock()
        hub.stop = AsyncMock()
        client._RedisClient__invalidation_hub = hub

        await client.close()

        hub.stop.assert_awaited_once()
        assert _admitted(evidence) == []

    async def test_redis_cancelled_close_clears_readiness_for_reinit(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, _ = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        started = asyncio.Event()
        release = asyncio.Event()
        pool = MagicMock()
        pool.disconnect = AsyncMock()
        redis_client = MagicMock()
        redis_client.ping = AsyncMock()

        async def blocking_aclose() -> None:
            started.set()
            await release.wait()

        redis_client.aclose = blocking_aclose
        monkeypatch.setattr(redis_module.ConnectionPool, "from_url", MagicMock(return_value=pool))
        monkeypatch.setattr(redis_module, "Redis", MagicMock(return_value=redis_client))
        client = RedisClient()
        await client.initialize(
            "rediss://cache.example/0",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )

        closing = asyncio.create_task(client.close())
        await asyncio.wait_for(started.wait(), 1)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        assert client._RedisClient__client is None
        assert client._RedisClient__pool is None
        await client.initialize(
            "rediss://cache.example/0",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        assert _admitted(evidence) == [(id(client), "leg", ("cache.example", None))]
        release.set()
        await client.close()

    async def test_redis_cancelled_hub_stop_still_closes_client_and_pool(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A cancellation during the first teardown step must not skip the rest.

        The three steps run sequentially under one ``try`` with no ``except``: a
        cancellation while ``hub.stop()`` is awaited propagates straight to the
        ``finally`` and leaves ``client.aclose()`` and ``pool.disconnect()`` unreached,
        with the fields already cleared to ``None`` so nothing could retry them.
        """

        evidence, _ = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        pool = MagicMock()
        pool.disconnect = AsyncMock()
        redis_client = MagicMock()
        redis_client.ping = AsyncMock()
        redis_client.aclose = AsyncMock()
        monkeypatch.setattr(redis_module.ConnectionPool, "from_url", MagicMock(return_value=pool))
        monkeypatch.setattr(redis_module, "Redis", MagicMock(return_value=redis_client))
        client = RedisClient()
        await client.initialize(
            "rediss://cache.example/0",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )

        started = asyncio.Event()
        release = asyncio.Event()
        stopped = asyncio.Event()

        async def blocking_stop() -> None:
            started.set()
            try:
                await release.wait()
            finally:
                stopped.set()

        hub = MagicMock()
        hub.stop = blocking_stop
        client._RedisClient__invalidation_hub = hub

        closing = asyncio.create_task(client.close())
        await asyncio.wait_for(started.wait(), 1)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        redis_client.aclose.assert_awaited_once()
        pool.disconnect.assert_awaited_once_with(inuse_connections=True)
        assert client._RedisClient__client is None
        assert client._RedisClient__pool is None

        release.set()
        await asyncio.wait_for(stopped.wait(), 1)

    async def test_redis_aclose_failure_still_disconnects_the_pool(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A raising ``client.aclose()`` must not skip ``pool.disconnect()``.

        With the sequential ``try``, an exception from the second step jumps to the
        ``finally`` and the third step never runs; the pool is already cleared to ``None``,
        so its live connections can never be released.
        """

        evidence, _ = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        pool = MagicMock()
        pool.disconnect = AsyncMock()
        redis_client = MagicMock()
        redis_client.ping = AsyncMock()
        redis_client.aclose = AsyncMock(side_effect=RuntimeError("aclose failed"))
        monkeypatch.setattr(redis_module.ConnectionPool, "from_url", MagicMock(return_value=pool))
        monkeypatch.setattr(redis_module, "Redis", MagicMock(return_value=redis_client))
        client = RedisClient()
        await client.initialize(
            "rediss://cache.example/0",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        hub = MagicMock()
        hub.stop = AsyncMock()
        client._RedisClient__invalidation_hub = hub

        with pytest.raises(RuntimeError, match="aclose failed"):
            await client.close()

        hub.stop.assert_awaited_once()
        pool.disconnect.assert_awaited_once_with(inuse_connections=True)
        assert client._RedisClient__client is None
        assert client._RedisClient__pool is None
        assert _admitted(evidence) == []

    async def test_duckdb_cancelled_close_before_the_lock_keeps_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, _ = _evidence()
        monkeypatch.setattr(duckdb_module.duckdb, "connect", MagicMock())
        monkeypatch.setattr(duckdb_module, "ThreadPoolExecutor", MagicMock())
        original = duckdb_module.asyncio.to_thread
        started = asyncio.Event()
        release = asyncio.Event()

        async def block(*args: Any, **kwargs: Any) -> None:
            started.set()
            await release.wait()

        monkeypatch.setattr(duckdb_module.asyncio, "to_thread", block)
        client = DuckDbClient()
        initializing = asyncio.create_task(
            client.initialize(
                extensions=(),
                transport_legs=(_leg(TARGET),),
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )
        )
        await asyncio.wait_for(started.wait(), 1)
        closing = asyncio.create_task(client.close())
        await asyncio.sleep(0)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        assert _admitted(evidence) == [(id(client), "leg", ("db.internal.example", 5432))]
        release.set()
        await initializing
        monkeypatch.setattr(duckdb_module.asyncio, "to_thread", original)
        await client.close()
        assert _admitted(evidence) == []

    async def test_rabbitmq_cancelled_close_after_the_lock_keeps_evidence_until_release(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        gate = asyncio.Event()
        connection = _BlockingConnection(gate)

        async def connect(*args: Any, **kwargs: Any) -> _BlockingConnection:
            return connection

        monkeypatch.setattr(rabbitmq_module, "connect_robust", connect)
        client = RabbitMQClient()
        await client.initialize(
            "amqps://broker.example:5671",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        closing = asyncio.create_task(client.close())
        await asyncio.wait_for(connection.close_started.wait(), 1)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        assert _assert_token_owner(evidence, "_RMQGeneration", ("broker.example", 5671))
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        gate.set()
        await client.close()
        assert _admitted(evidence) == []
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
        await client.initialize(
            "amqps://broker.example:5671",
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        assert _assert_token_owner(evidence, "_RMQGeneration", ("broker.example", 5671))
        await client.close()

    async def test_kafka_cancelled_close_before_the_lock_keeps_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        release = asyncio.Event()
        producer = _BlockingKafkaResource(start_gate=release)

        monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: producer)
        monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _KafkaResource)
        client = KafkaClient()
        config = KafkaConfig(security_protocol="SSL")
        initializing = asyncio.create_task(
            client.initialize(
                "broker.example:9093",
                config=config,
                transport_guard=_guard(evidence),
                transport_target=TARGET,
            )
        )
        await asyncio.wait_for(producer.started.wait(), 1)
        closing = asyncio.create_task(client.close())
        await asyncio.sleep(0)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        assert _assert_token_owner(evidence, "_KafkaGeneration", ("broker.example", 9093))
        release.set()
        await initializing
        await client.close()
        assert _admitted(evidence) == []
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None

    async def test_kafka_cancelled_close_after_the_lock_keeps_evidence_until_release(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        evidence, ledger = _evidence()
        monkeypatch.setattr(evidence_module, "kex_capable", lambda: False)
        gate = asyncio.Event()
        producer = _BlockingKafkaResource(stop_gate=gate)

        monkeypatch.setattr(kafka_module, "AIOKafkaProducer", lambda *a, **k: producer)
        monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _KafkaResource)
        client = KafkaClient()
        await client.initialize(
            "broker.example:9093",
            config=KafkaConfig(security_protocol="SSL"),
            transport_guard=_guard(evidence),
            transport_target=TARGET,
        )
        closing = asyncio.create_task(client.close())
        await asyncio.wait_for(producer.stopping.wait(), 1)
        closing.cancel()

        with pytest.raises(asyncio.CancelledError):
            await closing

        assert _assert_token_owner(evidence, "_KafkaGeneration", ("broker.example", 9093))
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is not None
        gate.set()
        await client.close()
        assert _admitted(evidence) == []
        assert ledger.current(TARGET, CryptoPurpose.TRANSPORT) is None
