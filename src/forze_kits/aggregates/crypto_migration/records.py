"""The kit-owned migration and retirement record, its spec, and its CAS store."""

from contextvars import ContextVar
from datetime import datetime, timedelta
from typing import Any, Final, Literal, final

import attrs
from pydantic import Field

from forze.application.contracts.crypto import (
    KeyRef,
    RetirementProof,
    RetirementRecord,
    retirement_gate_passes,
)
from forze.application.contracts.document import (
    DocumentIndex,
    DocumentSpec,
    DocumentWriteTypes,
)
from forze.application.contracts.durable.function import DurableRunStatus
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import current_entropy_source, utcnow
from forze.domain.models import BaseDTO, Document, ReadDocument

# ----------------------- #

DEFAULT_MIGRATION_COLLECTION: Final[str] = "crypto_migrations"
"""Default collection holding migration and retirement records."""

_CAS_ATTEMPTS: Final[int] = 8

_RETIREMENT_CLAIM_LEASE: Final[timedelta] = timedelta(minutes=5)
"""A claimed retirement proof is stale after this long, so a crash/yield cannot wedge it.

The claim timestamp is the record's ``updated_at``: claim, commit and release each stamp it,
and recording pending retirement preserves it while the row is claimed.
"""


# ....................... #


class UnreadableItemState(BaseDTO):
    """One unreadable or plaintext item, by id and error code; holds no value."""

    id: str | None = None
    code: str


class SurfaceState(BaseDTO):
    """One surface's checkpoint and counters inside a migration record."""

    name: str
    surface_class: Literal["rewrite", "expiry", "no_path"] = "rewrite"
    done: bool = False
    checkpoint: str | None = None
    rewritten: int = 0
    skipped_missing: int = 0
    contended: int = 0
    unchanged: int = 0
    superseded: int = 0
    unreadable_items: list[UnreadableItemState] = Field(default_factory=list)


class CryptoMigrationRecordDoc(Document):
    """Domain model of a migration or retirement record row."""

    kind: Literal["migration", "retirement"] = "migration"
    migration_id: str | None = None
    key_id: str | None = None
    status: str = "pending"
    reason: str | None = None
    target_suite: str | None = None
    target_key_id: str | None = None
    target_fingerprint: str | None = None
    compromised_key_id: str | None = None
    surfaces: list[SurfaceState] = Field(default_factory=list)
    report_text: str | None = None
    error: str | None = None
    redeploy_attested_at: datetime | None = None
    durable_run_id: str | None = None
    live_verified: bool = False
    restore_verified: bool = False
    retention_approved: bool = False
    retained_backups: list[str] = Field(default_factory=list)
    accounted_backups: list[str] = Field(default_factory=list)
    open_no_path_exceptions: list[str] = Field(default_factory=list)
    operator_action_at: datetime | None = None
    pending_retirement: bool = False
    consumed: bool = False
    claimed: bool = False
    claim_token: str | None = None
    operation_started: bool = False
    updated_at: datetime = Field(default_factory=utcnow)


class CryptoMigrationRecordCreate(BaseDTO):
    """Create payload for a record row."""

    kind: Literal["migration", "retirement"] = "migration"
    migration_id: str | None = None
    key_id: str | None = None
    status: str = "pending"
    reason: str | None = None
    target_suite: str | None = None
    target_key_id: str | None = None
    target_fingerprint: str | None = None
    compromised_key_id: str | None = None
    surfaces: list[SurfaceState] = Field(default_factory=list)
    report_text: str | None = None
    error: str | None = None
    redeploy_attested_at: datetime | None = None
    durable_run_id: str | None = None
    live_verified: bool = False
    restore_verified: bool = False
    retention_approved: bool = False
    retained_backups: list[str] = Field(default_factory=list)
    accounted_backups: list[str] = Field(default_factory=list)
    open_no_path_exceptions: list[str] = Field(default_factory=list)
    operator_action_at: datetime | None = None
    pending_retirement: bool = False
    consumed: bool = False
    claimed: bool = False
    claim_token: str | None = None
    operation_started: bool = False
    updated_at: datetime = Field(default_factory=utcnow)


class CryptoMigrationRecordUpdate(BaseDTO):
    """Partial update payload for a record row."""

    status: str | None = None
    reason: str | None = None
    target_suite: str | None = None
    target_key_id: str | None = None
    target_fingerprint: str | None = None
    compromised_key_id: str | None = None
    surfaces: list[SurfaceState] | None = None
    report_text: str | None = None
    error: str | None = None
    redeploy_attested_at: datetime | None = None
    durable_run_id: str | None = None
    live_verified: bool | None = None
    restore_verified: bool | None = None
    retention_approved: bool | None = None
    retained_backups: list[str] | None = None
    accounted_backups: list[str] | None = None
    open_no_path_exceptions: list[str] | None = None
    operator_action_at: datetime | None = None
    pending_retirement: bool | None = None
    consumed: bool | None = None
    claimed: bool | None = None
    claim_token: str | None = None
    operation_started: bool | None = None
    updated_at: datetime | None = None


class CryptoMigrationRecord(ReadDocument):
    """Read model of a migration or retirement record row."""

    kind: Literal["migration", "retirement"] = "migration"
    migration_id: str | None = None
    key_id: str | None = None
    status: str = "pending"
    reason: str | None = None
    target_suite: str | None = None
    target_key_id: str | None = None
    target_fingerprint: str | None = None
    compromised_key_id: str | None = None
    surfaces: list[SurfaceState] = Field(default_factory=list)
    report_text: str | None = None
    error: str | None = None
    redeploy_attested_at: datetime | None = None
    durable_run_id: str | None = None
    live_verified: bool = False
    restore_verified: bool = False
    retention_approved: bool = False
    retained_backups: list[str] = Field(default_factory=list)
    accounted_backups: list[str] = Field(default_factory=list)
    open_no_path_exceptions: list[str] = Field(default_factory=list)
    operator_action_at: datetime | None = None
    pending_retirement: bool = False
    consumed: bool = False
    claimed: bool = False
    claim_token: str | None = None
    operation_started: bool = False
    updated_at: datetime


MigrationRecordSpec = DocumentSpec[
    CryptoMigrationRecord,
    CryptoMigrationRecordDoc,
    CryptoMigrationRecordCreate,
    CryptoMigrationRecordUpdate,
]
"""The migration/retirement record collection's spec type."""


def crypto_migration_record_spec(
    name: str = DEFAULT_MIGRATION_COLLECTION,
) -> MigrationRecordSpec:
    """The kit-owned collection holding migration checkpoints and retirement records.

    Follows :func:`~forze_kits.integrations.progress.record.job_record_spec`: the
    framework owns the models and this spec, the application owns and migrates the table.
    """

    return DocumentSpec(
        name=name,
        read=CryptoMigrationRecord,
        write=DocumentWriteTypes(
            domain=CryptoMigrationRecordDoc,
            create_cmd=CryptoMigrationRecordCreate,
            update_cmd=CryptoMigrationRecordUpdate,
        ),
        required_indexes=(
            DocumentIndex(fields=("kind", "migration_id"), unique=True, skip_null=True),
            DocumentIndex(fields=("kind", "key_id"), unique=True, skip_null=True),
        ),
    )


# ....................... #


def _is_conflict(error: CoreException) -> bool:
    return error.code == "revision_mismatch" or error.kind in (
        ExceptionKind.CONCURRENCY,
        ExceptionKind.CONFLICT,
    )


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class DurableRunFence:
    """The durable-run attempt every kit-owned record write must still hold.

    The runner binds the claimed run's ``attempts`` count as the execution fence; record
    writes check it against the durable run store before landing, so a worker whose lease
    was reclaimed cannot write a checkpoint, counter or status after a newer attempt took
    over.
    """

    store: Any
    run_id: str
    attempt: int

    async def check(self) -> None:
        record = await self.store.load(self.run_id)

        if (
            record is None
            or record.status != DurableRunStatus.RUNNING
            or record.attempts != self.attempt
        ):
            raise exc.precondition(
                f"Durable run {self.run_id!r} attempt {self.attempt} no longer holds the lease",
                code="crypto_migration.durable_run_fence_lost",
            )


@final
@attrs.define(slots=True, kw_only=True)
class MigrationRecordStore:
    """CAS access to the migration/retirement record collection."""

    query: Any
    command: Any
    fence: DurableRunFence | None = None

    async def _check_fence(self) -> None:
        if self.fence is not None:
            await self.fence.check()

    # ....................... #

    async def find_migration(self, migration_id: str) -> CryptoMigrationRecord | None:
        row = await self.query.find(
            {"$values": {"kind": "migration", "migration_id": migration_id}}
        )
        return row

    async def find_retirement(self, key_id: str) -> CryptoMigrationRecord | None:
        row = await self.query.find({"$values": {"kind": "retirement", "key_id": key_id}})
        return row

    # ....................... #

    async def create_migration(
        self,
        payload: CryptoMigrationRecordCreate,
    ) -> CryptoMigrationRecord:
        await self._check_fence()
        return await self.command.create(payload)

    async def create_retirement(self, key_id: str, *, pending: bool) -> CryptoMigrationRecord:
        now = utcnow()
        payload = CryptoMigrationRecordCreate(
            kind="retirement",
            key_id=key_id,
            status="pending",
            pending_retirement=pending,
            updated_at=now,
        )

        try:
            await self._check_fence()
            return await self.command.create(payload)

        except CoreException as error:
            if not _is_conflict(error):
                raise

            existing = await self.find_retirement(key_id)

            if existing is None:
                raise

            return existing

    # ....................... #

    async def patch(
        self,
        row: CryptoMigrationRecord,
        patch: dict[str, Any],
        *,
        attempts: int = _CAS_ATTEMPTS,
    ) -> CryptoMigrationRecord:
        """Apply *patch* to *row* by CAS, re-reading and retrying a revision conflict."""

        current = row

        for _ in range(attempts):
            update = CryptoMigrationRecordUpdate(**patch)

            try:
                await self._check_fence()
                updated = await self.command.update(current.id, current.rev, update, merge=False)

            except CoreException as error:
                if not _is_conflict(error):
                    raise

                if attempts == 1:
                    # One-shot callers (mutate_migration) re-read and re-apply *mutate*
                    # themselves; keep the real conflict kind instead of wrapping it as
                    # an internal stall that they could not classify.
                    raise

                fresh = await self.query.get(current.id, skip_cache=True)

                if fresh is None:
                    raise

                current = fresh
                continue

            return updated

        raise exc.internal(
            f"Migration record {current.id} did not converge after {attempts} CAS attempts",
            code="crypto_migration.record_cas_stalled",
        )

    # ....................... #

    async def mutate_migration(
        self,
        migration_id: str,
        mutate: Any,
    ) -> CryptoMigrationRecord:
        """Read, apply *mutate*, and CAS-write the resulting patch; retries on conflict."""

        for _ in range(_CAS_ATTEMPTS):
            row = await self.find_migration(migration_id)

            if row is None:
                raise exc.not_found(
                    f"Migration {migration_id!r} not found",
                    code="crypto_migration.not_found",
                )

            patch = mutate(row)

            if patch is None:
                return row

            try:
                return await self.patch(row, patch, attempts=1)

            except CoreException as error:
                if not _is_conflict(error):
                    raise

        raise exc.internal(
            f"Migration record {migration_id!r} did not converge",
            code="crypto_migration.record_cas_stalled",
        )

    # ....................... #

    @staticmethod
    def retirement_record(row: CryptoMigrationRecord) -> RetirementRecord:
        return RetirementRecord(
            key_id=row.key_id or "",
            live_verified=row.live_verified,
            restore_verified=row.restore_verified,
            retention_approved=row.retention_approved,
            retained_backups=tuple(row.retained_backups),
            accounted_backups=tuple(row.accounted_backups),
            open_no_path_exceptions=tuple(row.open_no_path_exceptions),
            operator_action_at=row.operator_action_at,
        )

    async def record_pending_retirement(self, key_id: str) -> None:
        for _ in range(_CAS_ATTEMPTS):
            row = await self.find_retirement(key_id)

            if row is None:
                await self.create_retirement(key_id, pending=True)
                return

            if row.consumed or row.pending_retirement:
                return

            patch: dict[str, Any] = {"pending_retirement": True}
            # While a claim is live, updated_at is the claim timestamp; do not refresh it.
            if not row.claimed:
                patch["updated_at"] = utcnow()

            try:
                await self.patch(row, patch, attempts=1)
                return
            except CoreException as error:
                if not _is_conflict(error):
                    raise

        raise exc.internal(
            f"Pending retirement for {key_id!r} did not converge",
            code="crypto_migration.pending_retirement_stalled",
        )

    async def proof_for(
        self,
        key_id: str,
        claim_tokens: ContextVar[dict[str, str] | None] | None = None,
    ) -> bool:
        """Return whether a passing retirement record can authorize one deletion."""

        passed, token = await self._claim_retirement(key_id)
        if passed and token is not None and claim_tokens is not None:
            tokens = dict(claim_tokens.get() or {})
            tokens[key_id] = token
            claim_tokens.set(tokens)
        return passed

    async def _claim_retirement(self, key_id: str) -> tuple[bool, str | None]:
        """Claim a passing retirement record for one provider action.

        A passing record is claimed atomically with a fresh token; concurrent callers see
        the claim and get ``False``. A claim older than the lease is stale (crash/kill or a
        failed commit/release) and is reclaimable. Every non-consuming result except an
        already consumed record records a pending retirement, so a key left behind always
        has a normal retry path.
        """

        token = str(current_entropy_source().uuid4())

        for _ in range(_CAS_ATTEMPTS):
            now = utcnow()
            row = await self.find_retirement(key_id)

            if row is None:
                await self.record_pending_retirement(key_id)
                return False, None

            if row.consumed:
                return False, None

            # A started non-terminal provider op is fail-closed: only claim-only
            # claims (op never started) may auto-reclaim after the lease.
            if row.claimed and (
                row.operation_started or (now - row.updated_at) < _RETIREMENT_CLAIM_LEASE
            ):
                await self.record_pending_retirement(key_id)
                return False, None

            if not retirement_gate_passes(self.retirement_record(row)):
                await self.record_pending_retirement(key_id)
                return False, None

            try:
                await self._check_fence()
                updated = await self.command.update(
                    row.id,
                    row.rev,
                    CryptoMigrationRecordUpdate(
                        claimed=True,
                        claim_token=token,
                        operation_started=False,
                        updated_at=now,
                    ),
                    merge=False,
                )
            except CoreException as error:
                if not _is_conflict(error):
                    raise
                continue

            if updated.claim_token == token:
                return True, token

            await self.record_pending_retirement(key_id)
            return False, None

        raise exc.internal(
            f"Retirement claim for {key_id!r} did not converge",
            code="crypto_migration.proof_claim_stalled",
        )

    async def begin_retirement(self, key_id: str, claim_token: str | None = None) -> bool:
        """Persist that the claimed provider operation is about to start."""

        if not claim_token:
            return False

        for _ in range(_CAS_ATTEMPTS):
            row = await self.find_retirement(key_id)

            if row is None or row.consumed or not row.claimed:
                return False

            if row.claim_token != claim_token:
                return False

            if row.operation_started:
                return True

            try:
                await self._check_fence()
                await self.command.update(
                    row.id,
                    row.rev,
                    CryptoMigrationRecordUpdate(
                        operation_started=True,
                        updated_at=utcnow(),
                    ),
                    merge=False,
                )
                return True
            except CoreException as error:
                if not _is_conflict(error):
                    raise

        raise exc.internal(
            f"Retirement begin for {key_id!r} did not converge",
            code="crypto_migration.retirement_begin_stalled",
        )

    async def renew_retirement(self, key_id: str, claim_token: str | None = None) -> bool:
        """Refresh the caller's own claim lease while its provider action runs."""

        if not claim_token:
            return False

        for _ in range(_CAS_ATTEMPTS):
            row = await self.find_retirement(key_id)

            if row is None or row.consumed or not row.claimed:
                return False

            if row.claim_token != claim_token:
                return False

            try:
                await self._check_fence()
                await self.command.update(
                    row.id,
                    row.rev,
                    CryptoMigrationRecordUpdate(updated_at=utcnow()),
                    merge=False,
                )
                return True
            except CoreException as error:
                if not _is_conflict(error):
                    raise

        raise exc.internal(
            f"Retirement renewal for {key_id!r} did not converge",
            code="crypto_migration.retirement_renew_stalled",
        )

    async def commit_retirement(self, key_id: str, claim_token: str | None = None) -> bool:
        """Consume the caller's own claim after provider deletion succeeded."""

        if not claim_token:
            return False

        for _ in range(_CAS_ATTEMPTS):
            row = await self.find_retirement(key_id)

            if row is None or row.consumed or not row.claimed:
                return False

            if row.claim_token != claim_token:
                return False

            try:
                await self._check_fence()
                await self.command.update(
                    row.id,
                    row.rev,
                    CryptoMigrationRecordUpdate(
                        consumed=True,
                        claimed=False,
                        claim_token=None,
                        operation_started=False,
                        pending_retirement=False,
                        updated_at=utcnow(),
                    ),
                    merge=False,
                )
                return True
            except CoreException as error:
                if not _is_conflict(error):
                    raise

        raise exc.internal(
            f"Retirement commit for {key_id!r} did not converge",
            code="crypto_migration.retirement_commit_stalled",
        )

    async def release_retirement(self, key_id: str, claim_token: str | None = None) -> bool:
        """Release the caller's own claim after a provider failure."""

        if not claim_token:
            return False

        for _ in range(_CAS_ATTEMPTS):
            row = await self.find_retirement(key_id)

            if row is None or row.consumed or not row.claimed:
                return False

            if row.claim_token != claim_token:
                return False

            try:
                await self._check_fence()
                await self.command.update(
                    row.id,
                    row.rev,
                    CryptoMigrationRecordUpdate(
                        claimed=False,
                        claim_token=None,
                        operation_started=False,
                        pending_retirement=True,
                        updated_at=utcnow(),
                    ),
                    merge=False,
                )
                return True
            except CoreException as error:
                if not _is_conflict(error):
                    raise

        raise exc.internal(
            f"Retirement release for {key_id!r} did not converge",
            code="crypto_migration.retirement_release_stalled",
        )


@final
@attrs.define(slots=True, kw_only=True)
class _RecordRetirementProof:
    """Record-backed retirement proof with claim/commit/release lifecycle."""

    store: MigrationRecordStore
    _tokens: ContextVar[dict[str, str] | None] = attrs.field(
        factory=lambda: ContextVar("crypto_retirement_claim_tokens", default=None)
    )

    async def __call__(self, key_ref: KeyRef) -> bool:
        return await self.store.proof_for(key_ref.key_id, claim_tokens=self._tokens)

    @property
    def renew_interval(self) -> timedelta:
        return _RETIREMENT_CLAIM_LEASE / 3

    async def begin(self, key_ref: KeyRef) -> bool:
        token = (self._tokens.get() or {}).get(key_ref.key_id)
        return await self.store.begin_retirement(key_ref.key_id, claim_token=token)

    async def renew(self, key_ref: KeyRef) -> bool:
        token = (self._tokens.get() or {}).get(key_ref.key_id)
        return await self.store.renew_retirement(key_ref.key_id, claim_token=token)

    async def defer(self, key_ref: KeyRef) -> None:
        await self.store.record_pending_retirement(key_ref.key_id)

    async def commit(self, key_ref: KeyRef) -> None:
        token = (self._tokens.get() or {}).get(key_ref.key_id)
        await self.store.commit_retirement(key_ref.key_id, claim_token=token)
        self._forget(key_ref.key_id)

    async def release(self, key_ref: KeyRef) -> None:
        token = (self._tokens.get() or {}).get(key_ref.key_id)
        await self.store.release_retirement(key_ref.key_id, claim_token=token)
        self._forget(key_ref.key_id)

    def _forget(self, key_id: str) -> None:
        tokens = dict(self._tokens.get() or {})
        if tokens.pop(key_id, None) is not None:
            self._tokens.set(tokens)


def build_retirement_proof(store: MigrationRecordStore) -> RetirementProof:
    """Build the core callable a tenant provisioner consults over this record store."""

    return _RecordRetirementProof(store=store)  # type: ignore[return-value]
