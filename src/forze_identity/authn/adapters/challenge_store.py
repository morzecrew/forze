"""Short-lived single-use server-side state: pending enrolments, login tickets, ceremonies."""

from datetime import timedelta
from typing import Any, final
from uuid import UUID

import attrs

from forze.application.contracts.document import DocumentCommandPort, DocumentQueryPort
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import utcnow
from forze_identity._secure_spec import forbid_cache_and_history

from ..domain.models.factors import (
    AuthnChallenge,
    ChallengeKind,
    CreateAuthnChallengeCmd,
    ReadAuthnChallenge,
    UpdateAuthnChallengeCmd,
)
from ..services import ChallengeTokenService
from ._utils import lost_write_race

# ----------------------- #

ChallengeCommands = DocumentCommandPort[
    ReadAuthnChallenge,
    AuthnChallenge,
    CreateAuthnChallengeCmd,
    UpdateAuthnChallengeCmd,
]


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnChallengeStore:
    """Challenges keyed by the peppered digest of a 256-bit token, used at most once.

    Every write is revision-checked, so of two concurrent writers holding one row exactly one
    wins, on any document store and without a transaction.
    """

    token_svc: ChallengeTokenService
    """Mints challenge tokens and computes their digests."""

    qry: DocumentQueryPort[ReadAuthnChallenge]
    """Challenge query port."""

    cmd: ChallengeCommands
    """Challenge command port."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        forbid_cache_and_history(self.qry.spec, self.cmd.spec, label="Authn challenge")

    # ....................... #

    async def issue(
        self,
        kind: ChallengeKind,
        *,
        principal_id: UUID | None,
        ttl: timedelta,
        payload: dict[str, Any] | None = None,
    ) -> tuple[str, ReadAuthnChallenge]:
        """Create a challenge and return its raw token, which is never stored, and its row."""

        token = self.token_svc.generate_token()
        row = await self.cmd.create(
            CreateAuthnChallengeCmd(
                kind=kind,
                token_digest=self.token_svc.calculate_token_digest(token),
                principal_id=principal_id,
                expires_at=utcnow() + ttl,
                payload=payload or {},
            )
        )

        return token, row

    # ....................... #

    async def find_live(self, kind: ChallengeKind, token: str) -> ReadAuthnChallenge | None:
        """The challenge *token* names, when it is of *kind*, unused and unexpired.

        Every other case, a malformed token included, is ``None``, so a caller raises one
        uniform error.
        """

        try:
            digest = self.token_svc.calculate_token_digest(token)

        except ValueError:
            return None

        row = await self.qry.find(filters={"$values": {"token_digest": digest}})

        if (
            row is None
            or row.kind != kind
            or row.used_at is not None
            or row.expires_at <= utcnow()
            or not self.token_svc.verify_token(token, row.token_digest)
        ):
            return None

        return row

    # ....................... #

    async def claim_attempt(
        self,
        row: ReadAuthnChallenge,
        *,
        budget: int,
    ) -> ReadAuthnChallenge | None:
        """Count one attempt against *row* and return the row as written.

        ``None`` when the budget is spent or a concurrent attempt moved the row first. A later
        write on the challenge must use the returned row: the one passed in is now stale.
        """

        if row.attempts >= budget:
            return None

        return await self._write(row, UpdateAuthnChallengeCmd(attempts=row.attempts + 1))

    # ....................... #

    async def consume(self, row: ReadAuthnChallenge) -> ReadAuthnChallenge | None:
        """Mark *row* used and return it as written; ``None`` when a concurrent write won.

        Pass the latest row held: after a claim, the one :meth:`claim_attempt` returned.
        """

        return await self._write(row, UpdateAuthnChallengeCmd(used_at=utcnow()))

    # ....................... #

    async def _write(
        self,
        row: ReadAuthnChallenge,
        dto: UpdateAuthnChallengeCmd,
    ) -> ReadAuthnChallenge | None:
        try:
            return await self.cmd.update(row.id, row.rev, dto, merge=False)

        except CoreException as error:
            if lost_write_race(error):
                return None

            raise


# ....................... #


async def purge_expired_challenges(
    qry: DocumentQueryPort[ReadAuthnChallenge],
    cmd: ChallengeCommands,
    *,
    limit: int,
) -> int:
    """Delete up to *limit* challenges past their expiry; how many were deleted.

    ``0`` when another purge deleted some of them first: they are left to it, so the tick ends.
    """

    page = await qry.find_many(
        filters={"$values": {"expires_at": {"$lte": utcnow()}}},
        pagination={"limit": limit},
        sorts={"expires_at": "asc"},
    )

    if page.hits:
        try:
            await cmd.kill_many([row.id for row in page.hits])

        except CoreException as error:
            # Another replica's purge deleted some of these first; the rest are left to it.
            if error.kind is not ExceptionKind.NOT_FOUND:
                raise

            return 0

    return len(page.hits)
