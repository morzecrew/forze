"""The in-memory ledger of crypto evidence observed at runtime."""

from datetime import UTC, datetime, timedelta
from typing import final

import attrs

from forze.application.contracts.crypto import (
    CryptoEvidence,
    CryptoEvidenceLedgerPort,
    CryptoPurpose,
    EvidenceLevel,
    Limitation,
    SuiteId,
)
from forze.base.primitives import utcnow

from .maintenance import VerifyReport

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class InMemoryCryptoEvidenceLedger:
    """Keep the newest runtime observation per component and purpose, for at most :attr:`ttl`.

    Implements :class:`~forze.application.contracts.crypto.CryptoEvidenceLedgerPort`.
    Per process: each replica keeps what its own reporters observed.
    """

    ttl: timedelta = timedelta(minutes=15)
    """The longest a record counts after it was observed: the policy's evidence TTL."""

    _records: dict[tuple[str, CryptoPurpose], CryptoEvidence] = attrs.field(
        factory=dict[tuple[str, CryptoPurpose], CryptoEvidence],
        init=False,
    )
    _invalidated: dict[str, datetime] = attrs.field(factory=dict[str, datetime], init=False)
    _invalidated_all: datetime | None = attrs.field(default=None, init=False)

    # ....................... #

    def record(self, evidence: CryptoEvidence) -> None:
        """Keep *evidence* unless a newer observation is held or the component was invalidated
        after it was observed; its expiry is capped at its observation plus :attr:`ttl`."""

        # In UTC: adding to, or comparing, two datetimes that share a zone works on the wall
        # clock, which misplaces an instant inside a repeated hour. An observation dated ahead
        # of this clock counts from now, so it neither outlives the TTL nor outranks the next.
        observed = min(evidence.observed_at.astimezone(UTC), utcnow().astimezone(UTC))
        key = (evidence.component, evidence.purpose)
        held = self._records.get(key)
        floors = (self._invalidated_all, self._invalidated.get(evidence.component))

        # A late observation describes a past the ledger has already moved beyond.
        if any(floor is not None and observed < floor for floor in floors) or (
            held is not None and observed < held.observed_at
        ):
            return

        cap = observed + self.ttl
        expires_at = (
            cap if evidence.expires_at is None else min(cap, evidence.expires_at.astimezone(UTC))
        )
        self._records[key] = attrs.evolve(evidence, observed_at=observed, expires_at=expires_at)

    # ....................... #

    def current(self, component: str, purpose: CryptoPurpose) -> CryptoEvidence | None:
        """The live record for *component* and *purpose*, or ``None``."""

        evidence = self._records.get((component, purpose))

        if evidence is None or evidence.expires_at is None or evidence.expires_at <= utcnow():
            return None

        return evidence

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """Every live record, for the inventory to export. Empty until a reporter has observed
        something, as at a freeze before the runtime starts."""

        now = utcnow()

        return tuple(
            evidence
            # A copy: a reporter may record from another thread meanwhile.
            for evidence in self._records.copy().values()
            if evidence.expires_at is not None and evidence.expires_at > now
        )

    # ....................... #

    def invalidate(self, component: str | None = None) -> None:
        """Drop *component*'s records, or all of them, and any observation made before now that
        is recorded later."""

        now = utcnow().astimezone(UTC)

        if component is None:
            self._records.clear()
            self._invalidated.clear()
            self._invalidated_all = now
            return

        self._invalidated[component] = now

        for key in [key for key in self._records if key[0] == component]:
            del self._records[key]


def verify_evidence(
    surface: str,
    report: VerifyReport,
    *,
    target_suite: SuiteId | None = None,
    observed_at: datetime | None = None,
    expires_at: datetime | None = None,
    limitations: frozenset[Limitation] = frozenset(),
) -> CryptoEvidence:
    """Build one inventory-safe evidence record for a verify pass over *surface*.

    Only the suite histogram and counts leave the census; the key ids in
    :attr:`VerifyReport.envelopes` never do (row 12 / RFC 0099).
    """

    observed: dict[SuiteId, int] = {}

    for entry, count in report.envelopes.items():
        if entry.suite is not None:
            observed[entry.suite] = observed.get(entry.suite, 0) + count

    return CryptoEvidence(
        component=surface,
        purpose=CryptoPurpose.AEAD_STORAGE,
        implementation="forze.crypto_migration",
        level=EvidenceLevel.VERIFIED,
        configured_suite=target_suite,
        observed_suites=observed,
        verification="passed" if report.passed else "failed",
        observed_at=observed_at or utcnow(),
        expires_at=expires_at,
        limitations=frozenset(limitations),
        synthetic=report.synthetic,
    )


def record_verify_evidence(
    ledger: CryptoEvidenceLedgerPort | None,
    surface: str,
    report: VerifyReport,
    *,
    target_suite: SuiteId | None = None,
    observed_at: datetime | None = None,
) -> CryptoEvidence:
    """Build and, when *ledger* is wired, record a surface's verify evidence."""

    evidence = verify_evidence(surface, report, target_suite=target_suite, observed_at=observed_at)

    if ledger is not None:
        ledger.record(evidence)

    return evidence
