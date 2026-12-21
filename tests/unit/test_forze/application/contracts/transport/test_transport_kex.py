"""Key-exchange evidence per transport leg, in report mode: the group table, what a handshake
shows, and the one record per target every source folds into."""

from __future__ import annotations

import socket
import ssl
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import attrs
import pytest

from forze.application.contracts.crypto import (
    CryptoEvidence,
    CryptoPolicy,
    CryptoProperty,
    CryptoPurpose,
    CryptoRequirement,
    CryptoScope,
    EvidenceLevel,
    SuiteId,
    assess,
)
from forze.application.contracts.transport import (
    HYBRID_GROUPS,
    LocalLeg,
    TlsFloor,
    TransportEvidence,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
    kex_capable,
)
from forze.application.contracts.transport import evidence as evidence_module
from forze.application.contracts.transport import kex as kex_module
from forze.application.contracts.transport.evidence import (
    MAX_ORIGINS,
    _probe_within,
    probe_handshake,
)
from forze.application.contracts.transport.kex import (
    handshake_observation,
    held_groups,
    hold,
    openssl_groups,
    runtime_version,
)
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.crypto import SUITE_CATALOGUE
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import FrozenTimeSource, bind_time_source
from tests.support.tls_peer import Pki, TlsPeer, make_pki, wait_for_probes

# ----------------------- #

NOW = datetime(2027, 3, 1, 12, tzinfo=UTC)
TTL = timedelta(minutes=15)
HYBRID = SuiteId("x25519mlkem768")
_COUNTS = ("sources_failed", "sources_limited", "sources_clean")
KEX = CryptoRequirement(
    id="transport.kex", purpose=CryptoPurpose.TRANSPORT, permitted_suites=frozenset({HYBRID})
)
P384_ONLY = frozenset({SuiteId("secp384r1mlkem1024")})


@attrs.define
class _Tls:
    """A completed handshake as ``SSLObject`` reports it on Python 3.15."""

    negotiated: str | None = "X25519MLKEM768"
    tls: str = "TLSv1.3"
    session_reused: bool = False

    def version(self) -> str:
        return self.tls

    def group(self) -> str | None:
        return self.negotiated


@attrs.define
class _OlderTls:
    """A completed handshake on a runtime with no ``group()``."""

    session_reused: bool = False

    def version(self) -> str:
        return "TLSv1.3"


def _target() -> str:
    return f"test_pkg:{uuid4().hex[:8]}"


def _leg(target: str | None = None, **overrides: Any) -> TransportLeg:
    facts: dict[str, Any] = {
        "target": target or _target(),
        "kind": "database",
        "host": "db.internal.example",
        "port": 5432,
        "channel": "tcp",
        "encrypted": True,
        "verifies_chain": True,
        "verifies_hostname": True,
        "min_tls": TlsFloor.TLS1_2,
        "stack": "python-ssl",
        "policy_context": False,
        "accepts_context": True,
    }

    return TransportLeg(**{**facts, **overrides})


def _evidence(**kwargs: Any) -> tuple[TransportEvidence, InMemoryCryptoEvidenceLedger]:
    ledger = InMemoryCryptoEvidenceLedger(ttl=TTL)
    policy = CryptoPolicy(name="app/1", requirements=(KEX,), mode="report", evidence_ttl=TTL)

    return TransportEvidence(ledger=ledger, policy=policy, **kwargs), ledger


def _record(ledger: InMemoryCryptoEvidenceLedger, target: str) -> CryptoEvidence:
    record = ledger.current(target, CryptoPurpose.TRANSPORT)
    assert record is not None

    return record


@pytest.fixture
def clock() -> Iterator[None]:
    with bind_time_source(FrozenTimeSource(NOW)):
        yield


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


# ....................... #


class TestTheGroupTable:
    def test_it_is_exactly_the_catalogued_hybrid_groups(self) -> None:
        hybrid = {
            suite
            for suite, descriptor in SUITE_CATALOGUE.items()
            if descriptor.encoding == "tls13-group"
            and CryptoProperty.PQ_KEM in descriptor.properties
        }

        assert set(HYBRID_GROUPS) == hybrid

    def test_each_name_is_its_suite_id_as_openssl_spells_it(self) -> None:
        for suite, name in HYBRID_GROUPS.items():
            assert name.lower() == suite

    @pytest.mark.parametrize(
        "suites", [(), ("x25519",), ("secp256r1",), ("x25519mlkem768", "nope")]
    )
    def test_a_list_outside_it_is_refused_without_echo(self, suites: tuple[str, ...]) -> None:
        with pytest.raises(CoreException) as caught:
            openssl_groups(suites)

        assert caught.value.kind is ExceptionKind.CONFIGURATION
        assert "nope" not in str(caught.value)

    def test_the_names_keep_the_order_given(self) -> None:
        if not kex_capable():
            pytest.skip("restricting groups needs Python 3.15 with OpenSSL 3.5")

        assert openssl_groups(("secp384r1mlkem1024", "x25519mlkem768")) == (
            "SecP384r1MLKEM1024:X25519MLKEM768"
        )

    def test_a_runtime_that_cannot_restrict_groups_refuses_a_list(self) -> None:
        if kex_capable():
            pytest.skip("this runtime restricts groups")

        with pytest.raises(CoreException) as caught:
            TransportPolicy().client_context(groups=("x25519mlkem768",))

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    def test_a_runtime_that_cannot_restrict_groups_holds_no_context(self) -> None:
        if kex_capable():
            pytest.skip("this runtime restricts groups")

        context = ssl.create_default_context()

        with pytest.raises(CoreException):
            hold(context, ("x25519mlkem768",))

        assert held_groups(context) is None

    def test_a_runtime_that_reads_the_group_but_cannot_set_it_is_not_capable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # No set_groups before 3.15; on 3.15 an OpenSSL without the group refuses its name.
        monkeypatch.setattr(kex_module, "group_readable", lambda: True)
        monkeypatch.setattr(kex_module, "HYBRID_GROUPS", {"x25519mlkem768": "NoSuchGroup"})
        kex_capable.cache_clear()

        try:
            assert kex_capable() is False

        finally:
            kex_capable.cache_clear()

    def test_the_runtime_version_names_python_and_openssl(self) -> None:
        assert ssl.OPENSSL_VERSION in runtime_version()


class TestAHandshake:
    def test_a_hybrid_group_on_an_unheld_context_is_not_enforced(self) -> None:
        seen = handshake_observation(_Tls(), at=NOW)  # type: ignore[arg-type]

        assert (seen.verification, seen.negotiated) == ("passed", "x25519mlkem768")
        assert seen.limitations == {"not_enforced"}

    def test_a_classical_group_is_named_and_still_unenforced(self) -> None:
        seen = handshake_observation(_Tls(negotiated="x25519"), at=NOW)  # type: ignore[arg-type]

        assert (seen.verification, seen.negotiated, seen.limitations) == (
            "passed",
            "x25519",
            {"not_enforced"},
        )

    def test_tls12_fails(self) -> None:
        seen = handshake_observation(_Tls(tls="TLSv1.2", negotiated="secp256r1"), at=NOW)  # type: ignore[arg-type]

        assert seen.verification == "failed"

    def test_a_resumed_session_settles_nothing(self) -> None:
        seen = handshake_observation(_Tls(session_reused=True), at=NOW)  # type: ignore[arg-type]

        assert (seen.verification, seen.limitations) == ("not_run", {"not_verified"})

    def test_a_runtime_that_cannot_read_the_group_is_unobservable(self) -> None:
        seen = handshake_observation(_OlderTls(), at=NOW)  # type: ignore[arg-type]

        assert (seen.verification, seen.negotiated, seen.limitations) == (
            "passed",
            None,
            {"unobservable"},
        )


# ....................... #


@pytest.mark.usefixtures("clock")
class TestTheLegsForzeCannotObserve:
    @pytest.mark.parametrize(
        ("overrides", "provider"),
        [
            ({"stack": "libpq", "accepts_context": False}, False),
            ({"stack": "grpc-core", "accepts_context": False}, False),
            # pymongo, redis-py, hvac, aiobotocore: python-ssl, built by the driver.
            ({"accepts_context": False}, True),
            ({"proxied": True}, True),
        ],
    )
    def test_each_is_recorded_as_unobservable(
        self, overrides: dict[str, Any], provider: bool
    ) -> None:
        evidence, ledger = _evidence()
        leg = _leg(**overrides)

        evidence.admitted(leg, TransportPolicy())
        record = _record(ledger, leg.target)

        assert record.level is EvidenceLevel.CONFIGURED
        assert record.verification == "not_run"
        assert record.limitations == {"unobservable"}
        assert record.negotiated_suite is None
        assert (record.provider_version is not None) is provider
        assert record.expires_at == NOW + TTL

    def test_none_ever_passes(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(stack="libpq", accepts_context=False)

        evidence.admitted(leg, TransportPolicy())
        (finding,) = assess(evidence.policy, ledger.crypto_evidence(), now=NOW).findings

        assert finding.status == "unknown"

    def test_a_proxied_leg_names_its_route(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(proxied=True)

        evidence.admitted(leg, TransportPolicy())

        assert _record(ledger, leg.target).parameters["route"] == "proxied"

    def test_a_declared_local_gateway_names_its_route(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(channel="unix", host=None, port=None, encrypted=False)
        policy = TransportPolicy(
            local=(
                LocalLeg(
                    target=leg.target,
                    channel="unix",
                    reachable_by="the sidecar only",
                    attested_by="pod spec",
                ),
            )
        )

        evidence.admitted(leg, policy)
        record = _record(ledger, leg.target)

        assert record.parameters["route"] == "local_gateway"
        assert record.limitations == {"unobservable"}

    def test_a_plaintext_leg_has_no_key_exchange_to_record(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(encrypted=False)

        evidence.admitted(leg, TransportPolicy())

        assert ledger.crypto_evidence() == ()


@pytest.mark.usefixtures("clock")
class TestTheGuard:
    def test_it_reports_each_admitted_leg(self) -> None:
        evidence, ledger = _evidence()
        guard = TransportGuard(evidence=evidence)
        leg = _leg(stack="libpq", accepts_context=False)

        guard.admit(leg)

        assert _record(ledger, leg.target).limitations == {"unobservable"}

    def test_without_evidence_it_records_nothing_and_forgets_nothing(self) -> None:
        guard = TransportGuard()

        guard.admit(_leg())
        guard.forget("anything")

        assert guard.evidence is None

    def test_evidence_does_not_change_what_a_guard_equals(self) -> None:
        assert TransportGuard(evidence=_evidence()[0]) == TransportGuard()


# ....................... #


@pytest.mark.usefixtures("clock")
class TestTheFold:
    def _seeded(self) -> tuple[TransportEvidence, InMemoryCryptoEvidenceLedger, str]:
        evidence, ledger = _evidence()
        leg = _leg(accepts_context=False)
        evidence.admitted(leg, TransportPolicy())

        return evidence, ledger, leg.target

    def test_every_source_shares_one_record_and_its_counts(self) -> None:
        evidence, ledger, target = self._seeded()

        evidence.observe(target, "client", ("db.internal.example", 5432), _Tls())  # type: ignore[arg-type]
        evidence.observe(target, "client", ("db.internal.example", 6432), _Tls(negotiated="x25519"))  # type: ignore[arg-type]
        record = _record(ledger, target)

        assert record.negotiated_suite is None
        assert record.observed_suites == {HYBRID: 1, SuiteId("x25519"): 1}
        assert record.limitations == {"unobservable", "not_enforced"}
        assert record.level is EvidenceLevel.CONFIGURED
        assert {k: record.parameters[k] for k in _COUNTS} == {
            "sources_failed": 0,
            "sources_limited": 3,
            "sources_clean": 0,
        }

    def test_the_least_favourable_fact_wins_in_any_order(self) -> None:
        sightings = [_Tls(), _Tls(tls="TLSv1.2"), _Tls(session_reused=True)]
        records = []

        for order in (sightings, sightings[::-1]):
            evidence, ledger, target = self._seeded()

            for port, tls in enumerate(order):
                evidence.observe(target, "client", ("h", port), tls)  # type: ignore[arg-type]

            records.append(attrs.evolve(_record(ledger, target), component="x"))

        assert records[0] == records[1]
        assert records[0].verification == "failed"

    def test_an_observation_without_an_admitted_leg_is_dropped(self) -> None:
        evidence, ledger = _evidence()

        evidence.observe(_target(), "client", ("h", 443), _Tls())  # type: ignore[arg-type]

        assert ledger.crypto_evidence() == ()

    def test_one_source_alone_names_its_group(self) -> None:
        evidence, ledger, target = self._seeded()
        evidence.observe(target, "client", ("h", 443), _Tls())  # type: ignore[arg-type]

        evidence.forget(None)
        record = _record(ledger, target)

        assert record.negotiated_suite == HYBRID
        assert record.observed_suites == {}
        assert record.level is EvidenceLevel.NEGOTIATED
        assert (record.verification, record.limitations) == ("passed", {"not_enforced"})

    def test_an_unenforced_hybrid_handshake_never_passes(self) -> None:
        evidence, ledger, target = self._seeded()
        evidence.observe(target, "client", ("h", 443), _Tls())  # type: ignore[arg-type]
        evidence.forget(None)

        (finding,) = assess(evidence.policy, ledger.crypto_evidence(), now=NOW).findings

        assert finding.status == "unknown"

    def test_an_observed_classical_group_fails_a_hybrid_requirement(self) -> None:
        evidence, ledger, target = self._seeded()
        evidence.observe(target, "client", ("h", 443), _Tls(negotiated="x25519"))  # type: ignore[arg-type]
        evidence.forget(None)

        (finding,) = assess(evidence.policy, ledger.crypto_evidence(), now=NOW).findings

        assert (finding.status, finding.reason) == ("fail", "suite_not_permitted")

    def test_an_unenforced_handshake_passes_no_requirement_even_without_suites(self) -> None:
        evidence, ledger, target = self._seeded()
        evidence.observe(target, "client", ("h", 443), _Tls(negotiated="x25519"))  # type: ignore[arg-type]
        evidence.forget(None)
        bare = CryptoPolicy(
            name="app/1",
            requirements=(CryptoRequirement(id="transport", purpose=CryptoPurpose.TRANSPORT),),
        )

        (finding,) = assess(bare, ledger.crypto_evidence(), now=NOW).findings

        assert finding.status == "unknown"

    def test_an_expired_observation_stays_as_not_verified(self) -> None:
        evidence, ledger, target = self._seeded()
        evidence.observe(target, "client", ("h", 443), _Tls())  # type: ignore[arg-type]

        with bind_time_source(FrozenTimeSource(NOW + TTL + timedelta(seconds=1))):
            evidence.observe(target, "other", ("h", 443), _Tls())  # type: ignore[arg-type]
            record = _record(ledger, target)

        assert record.verification == "not_run"
        assert "not_verified" in record.limitations
        assert record.observed_suites == {HYBRID: 1}

    def test_the_record_lives_until_its_earliest_source_expires(self) -> None:
        evidence, ledger, target = self._seeded()

        with bind_time_source(FrozenTimeSource(NOW + timedelta(minutes=5))):
            evidence.observe(target, "client", ("h", 443), _Tls())  # type: ignore[arg-type]
            record = _record(ledger, target)

        assert record.expires_at == NOW + TTL

    def test_forgetting_a_client_drops_its_sources(self) -> None:
        evidence, ledger, target = self._seeded()
        evidence.observe(target, "client", ("h", 443), _Tls(tls="TLSv1.2"))  # type: ignore[arg-type]

        evidence.forget("client")

        assert _record(ledger, target).verification == "not_run"

    def test_forgetting_the_last_source_drops_the_record(self) -> None:
        evidence, ledger, target = self._seeded()

        evidence.forget(None)

        assert ledger.current(target, CryptoPurpose.TRANSPORT) is None

    def test_a_later_handshake_does_not_hide_a_weaker_one_within_the_ttl(self) -> None:
        evidence, ledger, target = self._seeded()

        evidence.observe(target, "client", ("h", 443), _Tls(negotiated="x25519"))  # type: ignore[arg-type]
        evidence.observe(target, "client", ("h", 443), _Tls())  # type: ignore[arg-type]
        record = _record(ledger, target)

        assert record.observed_suites == {SuiteId("x25519"): 1, HYBRID: 1}
        assert {f.status for f in assess(evidence.policy, (record,), now=NOW).findings} == {"fail"}

    def test_an_older_report_of_an_outcome_keeps_the_newer_observation(self) -> None:
        evidence, ledger, target = self._seeded()
        newer = NOW + timedelta(minutes=4)

        with bind_time_source(FrozenTimeSource(newer)):
            evidence.observe(target, "client", ("h", 443), _Tls())  # type: ignore[arg-type]

        with bind_time_source(FrozenTimeSource(NOW + timedelta(minutes=8))):
            # Renews the deployment leg, so the connection's expiry is the record's.
            evidence.reprobe_due()
            # A connection first seen at the start, reported to this target only now.
            evidence.observe(target, "client", ("h", 443), _Tls(), at=NOW)  # type: ignore[arg-type]
            record = _record(ledger, target)

        assert record.expires_at == newer + TTL

    def test_a_handshake_after_the_ttl_replaces_the_ones_its_connection_outlived(self) -> None:
        evidence, ledger, target = self._seeded()
        evidence.observe(target, "client", ("h", 443), _Tls(negotiated="x25519"))  # type: ignore[arg-type]

        with bind_time_source(FrozenTimeSource(NOW + TTL)):
            evidence.observe(target, "client", ("h", 443), _Tls())  # type: ignore[arg-type]
            record = _record(ledger, target)

        # The deployment leg's own source, now expired, and the new handshake.
        assert sum(int(record.parameters[k]) for k in _COUNTS) == 2

    def test_forgetting_a_client_leaves_the_targets_it_never_reached(self) -> None:
        evidence, ledger, reached = self._seeded()
        evidence.observe(reached, "client", ("h", 443), _Tls())  # type: ignore[arg-type]
        other = _leg(accepts_context=False)
        evidence.admitted(other, TransportPolicy())

        with bind_time_source(FrozenTimeSource(NOW + timedelta(minutes=1))):
            evidence.forget("client")

            assert _record(ledger, reached).observed_at == NOW + timedelta(minutes=1)
            assert _record(ledger, other.target).observed_at == NOW

    def test_a_leg_logs_only_its_own_findings(self, monkeypatch: pytest.MonkeyPatch) -> None:
        log = MagicMock()
        monkeypatch.setattr(evidence_module, "logger", log)
        storage = CryptoRequirement(id="storage.aead", purpose=CryptoPurpose.AEAD_STORAGE)
        policy = CryptoPolicy(
            name="app/1", requirements=(KEX, storage), mode="report", evidence_ttl=TTL
        )
        evidence = TransportEvidence(ledger=InMemoryCryptoEvidenceLedger(ttl=TTL), policy=policy)

        evidence.admitted(_leg(accepts_context=False), TransportPolicy())

        assert [call.kwargs["requirement"] for call in log.warning.call_args_list] == [
            "transport.kex"
        ]

    def test_origins_past_the_cap_are_dropped_and_say_so(self) -> None:
        evidence, ledger, target = self._seeded()

        for port in range(MAX_ORIGINS + 5):
            evidence.observe(target, "client", ("h", port), _Tls())  # type: ignore[arg-type]

        record = _record(ledger, target)

        assert "not_verified" in record.limitations
        assert sum(int(record.parameters[k]) for k in _COUNTS) == MAX_ORIGINS

    def test_retiring_sources_below_the_cap_returns_capacity(self) -> None:
        evidence, ledger, target = self._seeded()

        for port in range(MAX_ORIGINS + 1):
            evidence.observe(target, "client", ("h", port), _Tls())  # type: ignore[arg-type]

        assert "not_verified" in _record(ledger, target).limitations

        evidence.forget("client")
        record = _record(ledger, target)

        assert "not_verified" not in record.limitations
        assert record.parameters["sources_limited"] == 1

        evidence.admitted(
            _leg(target, host="new.internal.example", accepts_context=False),
            TransportPolicy(),
        )
        record = _record(ledger, target)

        assert "not_verified" not in record.limitations
        assert record.parameters["sources_limited"] == 2

    def test_the_cap_is_still_enforced_after_capacity_returns(self) -> None:
        evidence, ledger, target = self._seeded()

        for port in range(MAX_ORIGINS + 1):
            evidence.observe(target, "client", ("h", port), _Tls())  # type: ignore[arg-type]

        evidence.forget("client")

        for port in range(MAX_ORIGINS + 2):
            evidence.observe(target, "other", ("h", port), _Tls())  # type: ignore[arg-type]

        record = _record(ledger, target)

        assert "not_verified" in record.limitations
        assert sum(int(record.parameters[k]) for k in _COUNTS) == MAX_ORIGINS

    def test_a_known_origin_still_reports_past_the_cap(self) -> None:
        evidence, ledger, target = self._seeded()

        for port in range(MAX_ORIGINS + 1):
            evidence.observe(target, "client", ("h", port), _Tls())  # type: ignore[arg-type]

        evidence.observe(target, "client", ("h", 1), _Tls(tls="TLSv1.2"))  # type: ignore[arg-type]

        assert _record(ledger, target).verification == "failed"


@pytest.mark.usefixtures("clock")
class TestATenantPool:
    def test_tenant_hosts_past_the_cap_are_dropped_and_say_so(self) -> None:
        evidence, ledger = _evidence()
        target = _target()

        for n in range(MAX_ORIGINS + 1):
            leg = _leg(target, host=f"db{n}.internal.example", accepts_context=False)
            evidence.admitted(leg, TransportPolicy(), tenant=("pool", n))

        record = _record(ledger, target)

        assert "not_verified" in record.limitations
        assert sum(int(record.parameters[k]) for k in _COUNTS) == MAX_ORIGINS

    def test_its_tenants_share_one_record_with_no_tenant_in_it(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(accepts_context=False)
        tenants = [uuid4(), uuid4()]

        for tenant in tenants:
            evidence.admitted(leg, TransportPolicy(), tenant=("pool", tenant))

        record = _record(ledger, leg.target)

        assert record.scope is CryptoScope.TENANT_STORAGE
        assert record.parameters["sources_limited"] == 2
        assert not any(str(tenant) in repr(record) for tenant in tenants)

    def test_a_tenant_client_s_own_admission_is_not_another_source(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(accepts_context=False)
        evidence.admitted(leg, TransportPolicy(), tenant=("pool", uuid4()))

        evidence.admitted(leg, TransportPolicy())

        assert _record(ledger, leg.target).parameters["sources_limited"] == 1

    def test_an_evicted_tenant_leaves_the_others(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(accepts_context=False)
        first, second = ("pool", uuid4()), ("pool", uuid4())
        evidence.admitted(leg, TransportPolicy(), tenant=first)
        evidence.admitted(leg, TransportPolicy(), tenant=second)

        evidence.forget(first)

        assert _record(ledger, leg.target).parameters["sources_limited"] == 1

    def test_a_tenant_leg_is_not_renewed_and_reads_as_not_verified_once_expired(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(accepts_context=False)
        evidence.admitted(leg, TransportPolicy(), tenant=("pool", uuid4()))

        with bind_time_source(FrozenTimeSource(NOW + TTL)):
            evidence.reprobe_due()
            record = _record(ledger, leg.target)

        # Renewed, it would still read unobservable.
        assert (record.verification, record.limitations) == ("not_run", {"not_verified"})

    def test_a_record_that_lapses_with_a_source_still_held_is_folded_again(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(accepts_context=False)
        evidence.admitted(leg, TransportPolicy(), tenant=("pool", uuid4()))
        second = NOW + timedelta(minutes=14)

        with bind_time_source(FrozenTimeSource(second)):
            evidence.admitted(leg, TransportPolicy(), tenant=("pool", uuid4()))

        later = NOW + TTL + timedelta(minutes=1)

        with bind_time_source(FrozenTimeSource(later)):
            lapse = evidence.reprobe_due()
            record = _record(ledger, leg.target)

        assert "not_verified" in record.limitations
        assert record.expires_at == second + TTL
        assert lapse == second + TTL - later

    def test_with_nothing_held_nothing_lapses(self) -> None:
        evidence, _ = _evidence()

        assert evidence.reprobe_due() is None


@pytest.mark.usefixtures("clock")
class TestRenewal:
    def test_a_static_leg_is_recorded_again_after_half_the_ttl(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(accepts_context=False)
        evidence.admitted(leg, TransportPolicy())
        later = NOW + TTL / 2

        with bind_time_source(FrozenTimeSource(later)):
            evidence.reprobe_due()

        assert _record(ledger, leg.target).expires_at == later + TTL

    def test_a_fresh_leg_is_left_alone(self) -> None:
        evidence, ledger = _evidence()
        leg = _leg(accepts_context=False)
        evidence.admitted(leg, TransportPolicy())

        with bind_time_source(FrozenTimeSource(NOW + TTL / 4)):
            evidence.reprobe_due()

        assert _record(ledger, leg.target).observed_at == NOW


# ....................... #


def _probe_policy(pki: Pki) -> MagicMock:
    """A transport whose probe context trusts the test CA and, like the real one, holds TLS 1.3,
    on any runtime: the group list is held only where the runtime can hold one, which the group
    tests cover."""

    def context(**_: Any) -> ssl.SSLContext:
        built = ssl.create_default_context(cafile=pki.ca_file)
        built.minimum_version = ssl.TLSVersion.TLSv1_3
        return built

    transport = MagicMock()
    transport.local_leg.return_value = None
    transport.client_context.side_effect = context

    return transport


@pytest.fixture
def capable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(evidence_module, "kex_capable", lambda: True)


@pytest.mark.usefixtures("capable")
class TestTheProbe:
    def test_it_completes_a_handshake_and_writes_nothing(self, pki: Pki) -> None:
        evidence, ledger = _evidence()

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(host="localhost", port=peer.port)
            evidence.admitted(leg, _probe_policy(pki))
            wait_for_probes(evidence)

        record = _record(ledger, leg.target)

        assert record.level is EvidenceLevel.NEGOTIATED
        assert record.verification == "passed"
        assert peer.accepts == 1
        assert peer.received == b""

    @pytest.mark.parametrize(
        ("mode", "verification"),
        [("untrusted", "not_run"), ("wrong_hostname", "not_run"), ("tls12", "failed")],
    )
    def test_what_each_peer_settles(self, pki: Pki, mode: Any, verification: str) -> None:
        evidence, ledger = _evidence()

        with TlsPeer(mode=mode, pki=pki) as peer:
            leg = _leg(host="localhost", port=peer.port)
            evidence.admitted(leg, _probe_policy(pki))
            wait_for_probes(evidence)

        assert _record(ledger, leg.target).verification == verification
        assert peer.received == b""

    def test_a_context_that_cannot_be_built_settles_nothing_and_raises_nothing(self) -> None:
        evidence, ledger = _evidence()
        transport = MagicMock()
        transport.local_leg.return_value = None
        transport.client_context.side_effect = FileNotFoundError("ca.pem")
        leg = _leg()

        evidence.admitted(leg, transport)
        record = _record(ledger, leg.target)

        assert (record.verification, record.limitations) == ("not_run", {"not_verified"})

    def test_a_policy_ca_file_that_does_not_load_settles_nothing_and_raises_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The group list is built before the CA file is read, on any runtime.
        monkeypatch.setattr(kex_module, "kex_capable", lambda: True)
        evidence, ledger = _evidence()
        leg = _leg()

        evidence.admitted(leg, TransportPolicy(ca_file=str(tmp_path / "missing.pem")))
        record = _record(ledger, leg.target)

        assert (record.verification, record.limitations) == ("not_run", {"not_verified"})

    def test_a_context_that_could_not_be_built_is_built_again_on_renewal(self, pki: Pki) -> None:
        evidence, _ = _evidence()
        transport = _probe_policy(pki)
        built = transport.client_context.side_effect
        transport.client_context.side_effect = [FileNotFoundError("ca.pem"), built()]

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(host="localhost", port=peer.port)
            evidence.admitted(leg, transport)

            with bind_time_source(FrozenTimeSource(datetime.now(UTC) + TTL)):
                evidence.reprobe_due()
                wait_for_probes(evidence)

        assert peer.accepts == 1

    def test_a_probe_that_cannot_start_settles_nothing_and_is_tried_again(
        self, pki: Pki
    ) -> None:
        evidence, ledger = _evidence()

        def refused(self: threading.Thread) -> None:
            raise RuntimeError("can't start new thread")

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(host="localhost", port=peer.port)

            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(threading.Thread, "start", refused)
                evidence.admitted(leg, _probe_policy(pki))

            record = _record(ledger, leg.target)
            wait_for_probes(evidence)

            with bind_time_source(FrozenTimeSource(datetime.now(UTC) + TTL)):
                evidence.reprobe_due()
                wait_for_probes(evidence)

        assert (record.verification, record.limitations) == ("not_run", {"not_verified"})
        assert peer.accepts == 1

    def test_it_trusts_what_the_leg_s_driver_trusts(self, pki: Pki) -> None:
        evidence, ledger = _evidence()
        transport = MagicMock()
        transport.local_leg.return_value = None

        def context(
            *, driver_default: Any = ssl.create_default_context, groups: Any = None
        ) -> ssl.SSLContext:
            built = driver_default()
            built.minimum_version = ssl.TLSVersion.TLSv1_3
            return built

        transport.client_context.side_effect = context

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(
                host="localhost",
                port=peer.port,
                driver_default=lambda: ssl.create_default_context(cafile=pki.ca_file),
            )
            evidence.admitted(leg, transport)
            wait_for_probes(evidence)

        assert _record(ledger, leg.target).verification == "passed"

    def test_it_is_renewed_by_probing_again(self, pki: Pki) -> None:
        evidence, _ = _evidence()

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(host="localhost", port=peer.port)
            evidence.admitted(leg, _probe_policy(pki))
            wait_for_probes(evidence)

            with bind_time_source(FrozenTimeSource(datetime.now(UTC) + TTL)):
                evidence.reprobe_due()
                wait_for_probes(evidence)

        assert peer.accepts == 2

    def test_a_probe_finishing_after_its_source_went_away_records_nothing(self, pki: Pki) -> None:
        evidence, ledger = _evidence()
        release = threading.Event()
        original = evidence_module.probe_handshake

        def held(*args: Any, **kwargs: Any) -> Any:
            release.wait(5)
            return original(*args, **kwargs)

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(host="localhost", port=peer.port)

            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(evidence_module, "probe_handshake", held)
                evidence.admitted(leg, _probe_policy(pki))
                evidence.forget(None)
                release.set()
                wait_for_probes(evidence)

        assert ledger.current(leg.target, CryptoPurpose.TRANSPORT) is None

    def test_a_probe_whose_source_went_away_leaves_the_other_sources_record(
        self, pki: Pki
    ) -> None:
        evidence, ledger = _evidence()
        release = threading.Event()
        original = evidence_module.probe_handshake

        def held(*args: Any, **kwargs: Any) -> Any:
            release.wait(5)
            return original(*args, **kwargs)

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(host="localhost", port=peer.port)

            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(evidence_module, "probe_handshake", held)
                evidence.admitted(leg, _probe_policy(pki))
                evidence.observe(leg.target, "client", ("localhost", peer.port), _Tls())  # type: ignore[arg-type]
                evidence.forget(None)
                before = _record(ledger, leg.target)
                release.set()
                wait_for_probes(evidence)

        assert _record(ledger, leg.target) is before

    def test_a_fold_with_only_a_probe_pending_keeps_no_gone_source_s_result(
        self, pki: Pki
    ) -> None:
        evidence, ledger = _evidence()
        release = threading.Event()
        original = evidence_module.probe_handshake

        def held(*args: Any, **kwargs: Any) -> Any:
            release.wait(5)
            return original(*args, **kwargs)

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(host="localhost", port=peer.port)

            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(evidence_module, "probe_handshake", held)
                evidence.admitted(leg, _probe_policy(pki))
                evidence.observe(leg.target, "client", ("localhost", peer.port), _Tls(tls="TLSv1.2"))  # type: ignore[arg-type]
                before = _record(ledger, leg.target)
                # Only the probe is left, and it has not answered yet.
                evidence.forget("client")
                during = _record(ledger, leg.target)
                lapse = evidence.reprobe_due()
                release.set()
                wait_for_probes(evidence)

        assert before.verification == "failed"
        assert (during.verification, during.limitations) == ("not_run", {"not_verified"})
        # Renewal wakes as that record lapses, a TTL on, and does not spin.
        assert lapse is not None and lapse > TTL / 2

    def test_a_source_admitted_again_is_not_probed_again(self, pki: Pki) -> None:
        evidence, _ = _evidence()

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(host="localhost", port=peer.port)

            for _ in range(2):
                evidence.admitted(leg, _probe_policy(pki))

            wait_for_probes(evidence)

        assert peer.accepts == 1

    def test_a_leg_still_being_probed_is_not_probed_again(self, pki: Pki) -> None:
        evidence, _ = _evidence()
        release = threading.Event()
        calls: list[object] = []
        original = evidence_module.probe_handshake

        def counted(*args: Any, **kwargs: Any) -> Any:
            calls.append(args)

            if len(calls) > 1:
                release.wait(5)

            return original(*args, **kwargs)

        with TlsPeer(mode="good", pki=pki) as peer:
            leg = _leg(host="localhost", port=peer.port)

            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(evidence_module, "probe_handshake", counted)
                evidence.admitted(leg, _probe_policy(pki))
                wait_for_probes(evidence)

                with bind_time_source(FrozenTimeSource(datetime.now(UTC) + TTL)):
                    evidence.reprobe_due()
                    evidence.reprobe_due()
                    release.set()
                    wait_for_probes(evidence)

        assert len(calls) == 2

    def test_idle_waits_for_the_last_probe_in_flight(self, pki: Pki) -> None:
        evidence, _ = _evidence()
        gates: dict[str, threading.Event] = {}
        original = evidence_module.probe_handshake

        def gated(*args: Any, **kwargs: Any) -> Any:
            gates[threading.current_thread().name].wait(5)
            return original(*args, **kwargs)

        with TlsPeer(mode="good", pki=pki) as peer:
            legs = [_leg(host="localhost", port=peer.port) for _ in range(2)]
            names = [f"transport-probe:{leg.target}" for leg in legs]
            gates.update({name: threading.Event() for name in names})
            idle = threading.Event()

            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(evidence_module, "probe_handshake", gated)

                for leg in legs:
                    evidence.admitted(leg, _probe_policy(pki))

                evidence.when_idle(idle.set)
                first = next(t for t in threading.enumerate() if t.name == names[0])
                gates[names[0]].set()
                first.join(5)
                early = idle.is_set()
                gates[names[1]].set()
                ended = idle.wait(5)

        assert (early, ended) == (False, True)

    @pytest.mark.parametrize(
        ("other", "tenant"),
        [
            (
                CryptoRequirement(
                    id="other", purpose=CryptoPurpose.AEAD_STORAGE, permitted_suites=P384_ONLY
                ),
                None,
            ),
            (CryptoRequirement(id="other", purpose=CryptoPurpose.TRANSPORT), None),
            (
                CryptoRequirement(
                    id="other",
                    purpose=CryptoPurpose.TRANSPORT,
                    scope=CryptoScope.EXTERNAL_API,
                    permitted_suites=P384_ONLY,
                ),
                ("pool", 1),
            ),
            (
                CryptoRequirement(
                    id="other",
                    purpose=CryptoPurpose.TRANSPORT,
                    component_prefix="elsewhere:",
                    permitted_suites=P384_ONLY,
                ),
                None,
            ),
        ],
        ids=["another-purpose", "no-suites", "another-scope", "another-component"],
    )
    def test_a_requirement_that_does_not_cover_the_leg_leaves_its_groups(
        self, other: CryptoRequirement, tenant: Any
    ) -> None:
        covering = CryptoRequirement(
            id="transport.kex",
            purpose=CryptoPurpose.TRANSPORT,
            permitted_suites=frozenset({HYBRID, SuiteId("secp256r1mlkem768")}),
        )
        policy = CryptoPolicy(
            name="app/1", requirements=(covering, other), mode="report", evidence_ttl=TTL
        )
        evidence = TransportEvidence(ledger=InMemoryCryptoEvidenceLedger(ttl=TTL), policy=policy)
        transport = MagicMock()
        transport.local_leg.return_value = None
        # Fails after the call is recorded, so no probe starts.
        transport.client_context.side_effect = OSError("no probe")

        evidence.admitted(_leg(), transport, tenant=tenant)

        assert transport.client_context.call_args.kwargs["groups"] == (
            "x25519mlkem768",
            "secp256r1mlkem768",
        )


class TestTheProbeBound:
    def test_a_peer_that_never_answers_is_settled_within_the_timeout(self, tmp_path: Path) -> None:
        listener = socket.create_server(("127.0.0.1", 0))
        held: list[socket.socket] = []

        def accept() -> None:
            conn, _ = listener.accept()
            held.append(conn)

        threading.Thread(target=accept, daemon=True).start()
        started = time.monotonic()

        try:
            seen = probe_handshake(
                "127.0.0.1", listener.getsockname()[1], ssl.create_default_context(), 0.3
            )

        finally:
            listener.close()

            for conn in held:
                conn.close()

        assert time.monotonic() - started < 3
        assert (seen.verification, seen.limitations, seen.handshake) == (
            "not_run",
            {"not_verified"},
            False,
        )

    def test_a_peer_that_does_not_speak_tls_settles_nothing(self) -> None:
        listener = socket.create_server(("127.0.0.1", 0))

        def answer() -> None:
            conn, _ = listener.accept()

            with conn:
                conn.recv(4096)
                conn.sendall(b"HTTP/1.1 400 Bad Request\r\n\r\n")

        threading.Thread(target=answer, daemon=True).start()

        try:
            seen = probe_handshake(
                "127.0.0.1", listener.getsockname()[1], ssl.create_default_context(), 5
            )

        finally:
            listener.close()

        assert (seen.verification, seen.limitations) == ("not_run", {"not_verified"})

    def test_a_closed_port_is_settled_as_nothing(self) -> None:
        with socket.create_server(("127.0.0.1", 0)) as probe:
            port = probe.getsockname()[1]

        seen = probe_handshake("127.0.0.1", port, ssl.create_default_context(), 1)

        assert seen.verification == "not_run"

    def test_an_admission_waits_for_its_probe_no_longer_than_the_timeout(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        lookup = socket.getaddrinfo

        def slow(*args: Any, **kwargs: Any) -> Any:
            time.sleep(3)
            return lookup(*args, **kwargs)

        monkeypatch.setattr(socket, "getaddrinfo", slow)
        started = time.monotonic()

        seen = _probe_within("localhost", 1, ssl.create_default_context(), 0.3, enforced=True)

        # The name lookup is held to the timeout too: the probe is left to its daemon thread.
        assert time.monotonic() - started < 2
        assert (seen.verification, seen.limitations) == ("not_run", {"not_verified"})

    def test_an_admission_whose_probe_cannot_start_settles_nothing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def refused(self: threading.Thread) -> None:
            raise RuntimeError("can't start new thread")

        monkeypatch.setattr(threading.Thread, "start", refused)

        seen = _probe_within("localhost", 1, ssl.create_default_context(), 1, enforced=True)

        assert (seen.verification, seen.limitations) == ("not_run", {"not_verified"})

    def test_an_in_flight_probe_that_ends_at_the_deadline_starts_no_new_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        host = f"deadline-{uuid4().hex}.invalid"
        first_started = threading.Event()
        second_started = threading.Event()
        release_first = threading.Event()
        release_second = threading.Event()
        calls: list[int] = []

        def probing(*args: Any, **kwargs: Any) -> Any:
            calls.append(1)

            if len(calls) == 1:
                first_started.set()
                release_first.wait(5)

            else:
                second_started.set()
                release_second.wait(5)

            return evidence_module._unsettled()

        monkeypatch.setattr(evidence_module, "probe_handshake", probing)
        context = ssl.create_default_context()

        try:
            # A first admission leaves its probe in flight past its own bound.
            seen = _probe_within(host, 1, context, 0.05, enforced=True)
            assert seen.verification == "not_run"
            assert first_started.wait(1)

            clock = [0.0]
            monkeypatch.setattr(evidence_module, "monotonic", lambda: clock[0])

            # Waiting on the probe consumes the caller's whole bound, and the probe finishes
            # at that instant: no time is left to start another.
            def end_first_at_deadline() -> None:
                clock[0] = 5.0
                release_first.set()

            timer = threading.Timer(0.02, end_first_at_deadline)
            timer.start()

            try:
                seen = _probe_within(host, 1, context, 5.0, enforced=True)

            finally:
                timer.cancel()

            assert seen.verification == "not_run"
            assert not second_started.wait(0.2)

        finally:
            release_first.set()
            release_second.set()
            limit = time.monotonic() + 2
            origin = (host, 1)

            while origin in evidence_module._IN_FLIGHT and time.monotonic() < limit:
                time.sleep(0.01)
