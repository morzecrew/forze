"""The in-memory ledger of crypto evidence observed at runtime."""

from datetime import UTC, timedelta
from typing import final

import attrs

from forze.application.contracts.crypto import CryptoEvidence, CryptoPurpose
from forze.base.primitives import utcnow

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class InMemoryCryptoEvidenceLedger:
    """Keep the latest runtime record per component and purpose, for at most :attr:`ttl`.

    Implements :class:`~forze.application.contracts.crypto.CryptoEvidenceLedgerPort`.
    Per process: each replica keeps what its own reporters observed.
    """

    ttl: timedelta = timedelta(minutes=15)
    """The longest a record counts after it was observed: the policy's evidence TTL."""

    _records: dict[tuple[str, CryptoPurpose], CryptoEvidence] = attrs.field(
        factory=dict[tuple[str, CryptoPurpose], CryptoEvidence],
        init=False,
    )

    # ....................... #

    def record(self, evidence: CryptoEvidence) -> None:
        """Keep *evidence*, its expiry capped at its observation plus :attr:`ttl`."""

        # In UTC: adding to, or comparing, two datetimes that share a zone works on the wall
        # clock, which misplaces an instant inside a repeated hour.
        cap = evidence.observed_at.astimezone(UTC) + self.ttl
        expires_at = (
            cap if evidence.expires_at is None else min(cap, evidence.expires_at.astimezone(UTC))
        )
        self._records[(evidence.component, evidence.purpose)] = attrs.evolve(
            evidence, expires_at=expires_at
        )

    # ....................... #

    def current(self, component: str, purpose: CryptoPurpose) -> CryptoEvidence | None:
        """The live record for *component* and *purpose*, or ``None``."""

        evidence = self._records.get((component, purpose))

        if evidence is None or evidence.expires_at is None or evidence.expires_at <= utcnow():
            return None

        return evidence

    # ....................... #

    def invalidate(self, component: str | None = None) -> None:
        """Drop *component*'s records, or all of them."""

        if component is None:
            self._records.clear()
            return

        for key in [key for key in self._records if key[0] == component]:
            del self._records[key]
