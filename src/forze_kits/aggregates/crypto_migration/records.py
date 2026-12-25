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
    key_instance: str | None = None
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
    key_instance: str | None = None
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
    key_id: str | None = None
    key_instance: str | None = None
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
    key_instance: str | None = None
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
            DocumentIndex(fields=("kind", "key_id", "key_instance"), unique=True, skip_null=True),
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

    async def find_retirement(
        self, key_id: str, key_instance: str | None = None
    ) -> CryptoMigrationRecord | None:
        filters: dict[str, Any] = {"kind": "retirement", "key_id": key_id}

        if key_instance is not None:
            filters["key_instance"] = key_instance

        return await self.query.find({"$values": filters})

    async def find_retirement_rows(self, key_id: str) -> list[CryptoMigrationRecord]:
        """Every retirement row for *key_id*, across provider key instances."""

        rows: list[CryptoMigrationRecord] = []
        filters: dict[str, Any] = {"kind": "retirement", "key_id": key_id}
        after: Any | None = None

        while True:
            page = await self.query.find_many(
                {"$values": (filters if after is None else {**filters, "id": {"$gt": after}})},
                pagination={"limit": 1000},
                sorts={"id": "asc"},
            )
            rows.extend(page.hits)

            if len(page.hits) < 1000:
                return rows

            after = page.hits[-1].id

    async def find_all_retirement_rows(self) -> list[CryptoMigrationRecord]:
        """Every retirement row, across key ids and provider key instances."""

        rows: list[CryptoMigrationRecord] = []
        filters: dict[str, Any] = {"kind": "retirement"}
        after: Any | None = None

        while True:
            page = await self.query.find_many(
                {"$values": (filters if after is None else {**filters, "id": {"$gt": after}})},
                pagination={"limit": 1000},
                sorts={"id": "asc"},
            )
            rows.extend(page.hits)

            if len(page.hits) < 1000:
                return rows

            after = page.hits[-1].id

    # ....................... #

    async def create_migration(
        self,
        payload: CryptoMigrationRecordCreate,
    ) -> CryptoMigrationRecord:
        await self._check_fence()
        return await self.command.create(payload)

    async def create_retirement(
        self,
        key_id: str,
        *,
        pending: bool,
        key_instance: str | None = None,
    ) -> CryptoMigrationRecord:
        now = utcnow()
        payload = CryptoMigrationRecordCreate(
            kind="retirement",
            key_id=key_id,
            key_instance=key_instance,
            status="pending",
            pending_retirement=pending,
            updated_at=now,
        )

        try:
            rows = await self.find_retirement_rows(key_id)
            existing = next(
                (
                    row
                    for row in rows
                    if row.key_instance == key_instance
                    and (key_instance is not None or row.key_instance is None)
                ),
                None,
            )

            if existing is not None:
                return existing

            await self._check_fence()
            return await self.command.create(payload)

        except CoreException as error:
            if not _is_conflict(error):
                raise

            rows = await self.find_retirement_rows(key_id)
            existing = next(
                (row for row in rows if row.key_instance == key_instance),
                None,
            )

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

    async def rekey_retirement_row(
        self,
        row_id: Any,
        *,
        expected_key_id: str | None,
        new_key_id: str,
        attempts: int = _CAS_ATTEMPTS,
    ) -> CryptoMigrationRecord:
        """Re-key one retirement row by CAS, refusing a concurrent key change."""

        current = await self.query.get(row_id, skip_cache=True)

        if current is None or current.kind != "retirement":
            raise exc.not_found(
                f"Retirement record {row_id} not found",
                code="crypto_migration.not_found",
            )

        for _ in range(attempts):
            if current.key_id == new_key_id:
                return current

            if current.key_id != expected_key_id:
                raise exc.conflict(
                    f"Retirement record {row_id} key id changed concurrently",
                    code="crypto_migration.rekey_conflict",
                )

            try:
                await self._check_fence()
                return await self.command.update(
                    current.id,
                    current.rev,
                    CryptoMigrationRecordUpdate(key_id=new_key_id),
                    merge=False,
                )
            except CoreException as error:
                if (
                    error.code != "revision_mismatch"
                    and error.kind is not ExceptionKind.CONCURRENCY
                ):
                    raise

                fresh = await self.query.get(current.id, skip_cache=True)

                if fresh is None:
                    raise

                current = fresh

        raise exc.internal(
            f"Retirement record {row_id} did not converge after {attempts} CAS attempts",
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

    async def record_pending_retirement(self, key_id: str, key_instance: str | None = None) -> None:
        for _ in range(_CAS_ATTEMPTS):
            if key_instance is not None:
                row = await self.find_retirement(key_id, key_instance)
            else:
                rows = await self.find_retirement_rows(key_id)
                row = next(
                    (item for item in rows if item.key_instance is None),
                    None,
                )

            if row is None:
                await self.create_retirement(key_id, pending=True, key_instance=key_instance)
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
        *,
        key_instance: str | None = None,
        provider_created_at: datetime | None = None,
        present: bool = True,
    ) -> bool:
        """Return whether a passing retirement record can authorize one deletion."""

        passed, token = await self._claim_retirement(
            key_id,
            key_instance=key_instance,
            provider_created_at=provider_created_at,
            present=present,
        )
        if passed and token is not None and claim_tokens is not None:
            tokens = dict(claim_tokens.get() or {})
            tokens[key_id] = token
            claim_tokens.set(tokens)
        return passed

    async def _consume_row(
        self,
        row: CryptoMigrationRecord,
    ) -> bool:
        """Consume *row* unless terminal or started."""

        current = row

        for _ in range(_CAS_ATTEMPTS):
            if current.consumed:
                return True
            if current.operation_started:
                return False

            try:
                await self.patch(
                    current,
                    {
                        "consumed": True,
                        "claimed": False,
                        "claim_token": None,  # nosec B105 - clears a claim token, not a password
                        "operation_started": False,
                        "pending_retirement": False,
                        "updated_at": utcnow(),
                    },
                    attempts=1,
                )
                return True
            except CoreException as error:
                if not _is_conflict(error):
                    raise

                fresh = await self.query.get(current.id, skip_cache=True)

                if fresh is None:
                    raise

                current = fresh

        raise exc.internal(
            f"Retirement row {current.id} did not converge after {_CAS_ATTEMPTS} CAS attempts",
            code="crypto_migration.record_cas_stalled",
        )

    async def assert_provisionable(self, key_id: str) -> None:
        """Refuse a create under *key_id* while any retirement row is non-terminal."""

        rows = await self.find_retirement_rows(key_id)

        if any(not row.consumed for row in rows):
            raise exc.precondition(
                f"Retirement row for {key_id!r} is not terminal; refusing to provision "
                "a successor key instance under the same name",
                code="crypto_migration.provision_fenced",
            )

    async def _claim_retirement(
        self,
        key_id: str,
        *,
        key_instance: str | None = None,
        provider_created_at: datetime | None = None,
        present: bool = True,
    ) -> tuple[bool, str | None]:
        """Claim a passing retirement record for one provider action.

        A passing record is claimed atomically with a fresh token; concurrent callers see
        the claim and get ``False``. A claim older than the lease is stale (crash/kill or a
        failed commit/release) and is reclaimable. On the present=True path, every
        non-consuming result except an already consumed record records a pending retirement,
        so a key left behind always has a normal retry path.

        The claim reconciles provider instance evidence with the row identity. An absent
        key writes no row and mutates none: existing rows keep their state, with unconsumed
        and started rows fail-closed for an operator or a later present observation to
        reconcile. A present observation of an instance addresses its own row: a consumed
        target is terminal and leaves siblings untouched; an unconsumed target is claimed
        after consuming non-started unconsumed siblings; a newly observed instance consumes
        old non-started unconsumed rows and opens a pending row for itself; a legacy
        unbound row authorizes deletion only when the provider key and its versions predate
        the operator action. Started rows are always preserved and stay fail-closed.
        """

        token = str(current_entropy_source().uuid4())

        for _ in range(_CAS_ATTEMPTS):
            now = utcnow()

            if not present:
                return False, None

            rows = await self.find_retirement_rows(key_id)

            target: CryptoMigrationRecord | None

            if key_instance is None:
                legacy = next(
                    (row for row in rows if row.key_instance is None and not row.consumed),
                    None,
                )
                approved_at = legacy.operator_action_at if legacy is not None else None

                if (
                    legacy is None
                    or provider_created_at is None
                    or approved_at is None
                    or provider_created_at >= approved_at
                ):
                    await self.record_pending_retirement(key_id)
                    return False, None

                target = legacy
            else:
                target = next(
                    (row for row in rows if row.key_instance == key_instance),
                    None,
                )
                legacy = next(
                    (row for row in rows if row.key_instance is None and not row.consumed),
                    None,
                )

                if target is None and legacy is not None:
                    approved_at = legacy.operator_action_at

                    if (
                        provider_created_at is not None
                        and approved_at is not None
                        and provider_created_at < approved_at
                    ):
                        try:
                            await self._check_fence()
                            target = await self.command.update(
                                legacy.id,
                                legacy.rev,
                                CryptoMigrationRecordUpdate(key_instance=key_instance),
                                merge=False,
                            )
                        except CoreException as error:
                            if not _is_conflict(error):
                                raise
                            continue

                if target is None:
                    for row in rows:
                        if not row.consumed:
                            await self._consume_row(row)
                    await self.create_retirement(key_id, pending=True, key_instance=key_instance)
                    return False, None

            if target.consumed:
                return False, None

            if key_instance is not None:
                for row in rows:
                    if row.id != target.id and not row.consumed:
                        await self._consume_row(row)

            # A started non-terminal provider op is fail-closed: only claim-only
            # claims (op never started) may auto-reclaim after the lease.
            if target.claimed and (
                target.operation_started or (now - target.updated_at) < _RETIREMENT_CLAIM_LEASE
            ):
                await self.record_pending_retirement(key_id, key_instance=key_instance)
                return False, None

            if not retirement_gate_passes(self.retirement_record(target)):
                await self.record_pending_retirement(key_id, key_instance=key_instance)
                return False, None

            try:
                await self._check_fence()
                updated = await self.command.update(
                    target.id,
                    target.rev,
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

            await self.record_pending_retirement(key_id, key_instance=key_instance)
            return False, None

        raise exc.internal(
            f"Retirement claim for {key_id!r} did not converge",
            code="crypto_migration.proof_claim_stalled",
        )

    async def _find_claimed_row(
        self,
        key_id: str,
        claim_token: str,
        key_instance: str | None = None,
    ) -> CryptoMigrationRecord | None:
        rows = await self.find_retirement_rows(key_id)

        for row in rows:
            if row.claim_token != claim_token:
                continue
            if key_instance is not None and row.key_instance != key_instance:
                continue
            return row

        return None

    async def begin_retirement(
        self,
        key_id: str,
        claim_token: str | None = None,
        *,
        key_instance: str | None = None,
    ) -> bool:
        """Persist that the claimed provider operation is about to start."""

        if not claim_token:
            return False

        for _ in range(_CAS_ATTEMPTS):
            row = await self._find_claimed_row(key_id, claim_token, key_instance)

            if row is None or row.consumed or not row.claimed:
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

    async def renew_retirement(
        self,
        key_id: str,
        claim_token: str | None = None,
        *,
        key_instance: str | None = None,
    ) -> bool:
        """Refresh the caller's own claim lease while its provider action runs."""

        if not claim_token:
            return False

        for _ in range(_CAS_ATTEMPTS):
            row = await self._find_claimed_row(key_id, claim_token, key_instance)

            if row is None or row.consumed or not row.claimed:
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

    async def commit_retirement(
        self,
        key_id: str,
        claim_token: str | None = None,
        *,
        key_instance: str | None = None,
    ) -> bool:
        """Consume the caller's own claim after provider deletion succeeded."""

        if not claim_token:
            return False

        for _ in range(_CAS_ATTEMPTS):
            row = await self._find_claimed_row(key_id, claim_token, key_instance)

            if row is None or row.consumed or not row.claimed:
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

    async def release_retirement(
        self,
        key_id: str,
        claim_token: str | None = None,
        *,
        key_instance: str | None = None,
    ) -> bool:
        """Release the caller's own claim after a provider failure."""

        if not claim_token:
            return False

        for _ in range(_CAS_ATTEMPTS):
            row = await self._find_claimed_row(key_id, claim_token, key_instance)

            if row is None or row.consumed or not row.claimed:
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
    _instances: ContextVar[dict[str, str | None] | None] = attrs.field(
        factory=lambda: ContextVar("crypto_retirement_claim_instances", default=None)
    )

    async def __call__(
        self,
        key_ref: KeyRef,
        *,
        key_instance: str | None = None,
        provider_created_at: datetime | None = None,
        present: bool = True,
    ) -> bool:
        passed = await self.store.proof_for(
            key_ref.key_id,
            claim_tokens=self._tokens,
            key_instance=key_instance,
            provider_created_at=provider_created_at,
            present=present,
        )
        if passed:
            instances = dict(self._instances.get() or {})
            instances[key_ref.key_id] = key_instance
            self._instances.set(instances)
        return passed

    async def before_provision(self, key_ref: KeyRef) -> None:
        await self.store.assert_provisionable(key_ref.key_id)

    @property
    def renew_interval(self) -> timedelta:
        return _RETIREMENT_CLAIM_LEASE / 3

    async def begin(self, key_ref: KeyRef) -> bool:
        token = (self._tokens.get() or {}).get(key_ref.key_id)
        instance = (self._instances.get() or {}).get(key_ref.key_id)
        return await self.store.begin_retirement(
            key_ref.key_id, claim_token=token, key_instance=instance
        )

    async def renew(self, key_ref: KeyRef) -> bool:
        token = (self._tokens.get() or {}).get(key_ref.key_id)
        instance = (self._instances.get() or {}).get(key_ref.key_id)
        return await self.store.renew_retirement(
            key_ref.key_id, claim_token=token, key_instance=instance
        )

    async def defer(self, key_ref: KeyRef) -> None:
        instance = (self._instances.get() or {}).get(key_ref.key_id)
        await self.store.record_pending_retirement(key_ref.key_id, key_instance=instance)

    async def commit(self, key_ref: KeyRef) -> None:
        token = (self._tokens.get() or {}).get(key_ref.key_id)
        instance = (self._instances.get() or {}).get(key_ref.key_id)
        await self.store.commit_retirement(key_ref.key_id, claim_token=token, key_instance=instance)
        self._forget(key_ref.key_id)

    async def release(self, key_ref: KeyRef) -> None:
        token = (self._tokens.get() or {}).get(key_ref.key_id)
        instance = (self._instances.get() or {}).get(key_ref.key_id)
        await self.store.release_retirement(
            key_ref.key_id, claim_token=token, key_instance=instance
        )
        self._forget(key_ref.key_id)

    def _forget(self, key_id: str) -> None:
        tokens = dict(self._tokens.get() or {})
        if tokens.pop(key_id, None) is not None:
            self._tokens.set(tokens)
        instances = dict(self._instances.get() or {})
        instances.pop(key_id, None)
        self._instances.set(instances)


def build_retirement_proof(store: MigrationRecordStore) -> RetirementProof:
    """Build the core callable a tenant provisioner consults over this record store."""

    return _RecordRetirementProof(store=store)  # type: ignore[return-value]
