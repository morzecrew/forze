import hmac
from collections.abc import Sequence
from typing import final
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    RecoveryCodesPort,
)
from forze.application.contracts.document import DocumentCommandPort, DocumentQueryPort
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import utcnow
from forze_identity._secure_spec import forbid_cache_and_history

from ..domain.models.factors import (
    CreateRecoveryCodeSetCmd,
    ReadRecoveryCodeSet,
    RecoveryCodeEntry,
    RecoveryCodeSet,
    UpdateRecoveryCodeSetCmd,
)
from ..services import RecoveryCodeService
from ._utils import lost_write_race

# ----------------------- #


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class RecoveryCodesAdapter(RecoveryCodesPort):
    """Recovery codes as one document per principal holding the codes' keyed digests.

    Generating replaces the set, so the old codes stop working at once. Spending a code
    compares its digest with every entry in constant time, with no early exit, and marks the
    match used with a revision-checked write.
    """

    codes_svc: RecoveryCodeService
    """Mints codes and computes their digests."""

    qry: DocumentQueryPort[ReadRecoveryCodeSet]
    """Recovery code set query port."""

    cmd: DocumentCommandPort[
        ReadRecoveryCodeSet,
        RecoveryCodeSet,
        CreateRecoveryCodeSetCmd,
        UpdateRecoveryCodeSetCmd,
    ]
    """Recovery code set command port."""

    events: AuthnEventEmitter | None = None
    """Emits ``RECOVERY_CODES_GENERATED`` on a generation and ``RECOVERY_CODE_USED`` on a use;
    ``None`` disables emission."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        forbid_cache_and_history(self.qry.spec, self.cmd.spec, label="Recovery code set")

    # ....................... #

    async def _set(self, principal_id: UUID) -> ReadRecoveryCodeSet | None:
        return await self.qry.find(filters={"$values": {"principal_id": principal_id}})

    # ....................... #

    async def generate(self, identity: AuthnIdentity) -> Sequence[str]:
        codes = self.codes_svc.generate()
        entries = [RecoveryCodeEntry(digest=self._digest(code)) for code in codes]
        existing = await self._set(identity.principal_id)

        if existing is None:
            await self.cmd.create(
                CreateRecoveryCodeSetCmd(principal_id=identity.principal_id, codes=entries),
                return_new=False,
            )

        else:
            await self.cmd.update(
                existing.id,
                existing.rev,
                UpdateRecoveryCodeSetCmd(codes=entries),
                return_new=False,
                merge=False,
            )

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.RECOVERY_CODES_GENERATED,
                principal_id=identity.principal_id,
                details={"count": str(len(codes))},
            )

        return codes

    def _digest(self, code: str) -> str:
        digest = self.codes_svc.digest(code)

        if digest is None:  # pragma: no cover - the service mints only valid codes
            raise exc.internal("A minted recovery code has no digest")

        return digest

    # ....................... #

    async def consume(self, principal_id: UUID, code: str) -> None:
        digest = self.codes_svc.digest(code)

        # Read again once on a stale write: a concurrent use of another code is not a
        # failure of this one. A second stale write propagates as the conflict it is.
        for attempt in range(2):
            codes = await self._set(principal_id)
            index = self._match(codes, digest)

            if codes is None or index is None:
                raise exc.authentication("Invalid recovery code", code="invalid_credentials")

            entries = list(codes.codes)
            entries[index] = entries[index].model_copy(update={"used_at": utcnow()})

            try:
                await self.cmd.update(
                    codes.id,
                    codes.rev,
                    UpdateRecoveryCodeSetCmd(codes=entries),
                    return_new=False,
                    merge=False,
                )
                break

            except CoreException as error:
                if not lost_write_race(error) or attempt:
                    raise

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.RECOVERY_CODE_USED,
                principal_id=principal_id,
                details={"remaining": str(sum(e.used_at is None for e in entries))},
            )

    @staticmethod
    def _match(codes: ReadRecoveryCodeSet | None, digest: str | None) -> int | None:
        """The index of the unused entry *digest* matches, every entry compared."""

        if codes is None or digest is None:
            return None

        index: int | None = None

        for i, entry in enumerate(codes.codes):
            # compare_digest runs for every entry; only then is the entry's state read.
            if hmac.compare_digest(entry.digest, digest) and entry.used_at is None:
                index = i

        return index

    # ....................... #

    async def remaining(self, identity: AuthnIdentity) -> int:
        codes = await self._set(identity.principal_id)

        return 0 if codes is None else sum(entry.used_at is None for entry in codes.codes)
