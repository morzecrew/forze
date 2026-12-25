"""Crypto migration kit: plan, durable execute, verify, compromise, retirement, ops."""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from forze.application.contracts.authz import AuthzSpec
from forze.application.contracts.crypto import (
    CryptoEvidenceDepKey,
    KeyRef,
    StaticKeyDirectory,
    commit_retirement_proof,
    release_retirement_proof,
)
from forze.application.contracts.durable.function import DurableRunStatus
from forze.application.contracts.execution import BeforeStep
from forze.application.contracts.resilience import BackoffStrategy, RetryStrategy
from forze.application.contracts.series import SeriesReencryptReport
from forze.application.contracts.storage.value_objects import UploadedObject
from forze.application.execution import CryptoDepsModule, Deps
from forze.application.execution.operations import run_operation
from forze.application.hooks.authn import AuthnRequired
from forze.application.hooks.authz import AuthzBeforeAuthorize
from forze.application.integrations.crypto import (
    READBACK_MISMATCH_CODE,
    InMemoryCryptoEvidenceLedger,
    record_verify_evidence,
    verify_documents,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import StrKeyNamespace
from forze.testing import context_from_deps
from forze_kits.aggregates.crypto_migration import (
    COMPROMISE_NOTICE,
    CryptoMigrationDriver,
    CryptoMigrationKernelOp,
    CryptoMigrationNoPathExceptionDTO,
    CryptoMigrationPlanRequestDTO,
    CryptoMigrationRecordCreate,
    CryptoMigrationRecordUpdate,
    CryptoMigrationStartRequestDTO,
    CryptoMigrationStatusRequestDTO,
    CryptoMigrationVerifyRequestDTO,
    DocumentSurface,
    ExpirySurface,
    MigrationRecordStore,
    NoPathSurface,
    ObjectSurface,
    SeriesSurface,
    SurfaceClass,
    build_crypto_migration_registry,
    build_retirement_proof,
    crypto_migration_record_spec,
)
from forze_kits.integrations.durable import (
    DurableFunctionRegistry,
    DurableFunctionRunner,
    DurableKitsDepsModule,
    DurableScheduler,
    resolve_durable_run_store,
)
from forze_mock import MockDepsModule, MockKeyManagement, MockState
from forze_mock.adapters import MockStorageAdapter
from tests.support.crypto_migration_conformance import (
    SPEC_NAME,
    WHOLE,
    PersonCreate,
    PersonUpdate,
    mock_documents,
    to_update,
)

# ----------------------- #

OLD = KeyRef(key_id="old")
NEW = KeyRef(key_id="new")
TENANT = None
NS = StrKeyNamespace(prefix="ops")
RECORD_SPEC = crypto_migration_record_spec()
_LEGACY_EVIDENCE = datetime(2025, 1, 1, tzinfo=UTC)


def _crypto(current: KeyRef, previous: KeyRef | None = None, kms: Any = None) -> Deps:
    return CryptoDepsModule(
        kms=kms or MockKeyManagement(),
        directory=StaticKeyDirectory(current, previous_key_ref=previous),
    )()


def _ctx(state: MockState, *, ledger: Any = None, durable: Any = None) -> Any:
    deps = [MockDepsModule(state=state)()]
    if ledger is not None:
        deps.append(Deps.plain({CryptoEvidenceDepKey: ledger}))
    if durable is not None:
        deps.append(durable)
    return context_from_deps(*deps)


def _driver(
    surfaces: list[Any],
    *,
    key: KeyRef = NEW,
    suites: set[Any] | None = None,
    **kw: Any,
) -> CryptoMigrationDriver:
    return CryptoMigrationDriver(
        surfaces=tuple(surfaces),
        suites=frozenset(suites or {WHOLE}),
        key=key,
        record_spec=RECORD_SPEC,
        max_concurrency=kw.pop("max_concurrency", 2),
        retry=kw.pop(
            "retry",
            RetryStrategy(
                max_attempts=5,
                backoff=BackoffStrategy(
                    base=timedelta(milliseconds=1),
                    max=timedelta(milliseconds=5),
                    jitter="none",
                ),
                retry_on=frozenset({ExceptionKind.THROTTLED}),
            ),
        ),
        **kw,
    )


async def _seed(people: Any, count: int) -> list[UUID]:
    return sorted(
        [(await people.create(PersonCreate(name=f"p{n}", secret=f"s{n}"))).id for n in range(count)]
    )


def _tamper(state: MockState, pk: UUID) -> None:
    row = state.documents[SPEC_NAME][pk]
    sealed = base64.b64decode(row["secret"])
    row["secret"] = base64.b64encode(sealed[:-1] + bytes([sealed[-1] ^ 1])).decode()


def _rows(state: MockState) -> dict[Any, dict[str, Any]]:
    return state.documents[SPEC_NAME]


def _store(ctx: Any) -> MigrationRecordStore:
    return MigrationRecordStore(
        query=ctx.document.query(RECORD_SPEC),
        command=ctx.document.command(RECORD_SPEC),
    )


def _guards(action: str = "crypto:migrate") -> tuple[BeforeStep, ...]:
    return (
        AuthnRequired().to_step(),
        AuthzBeforeAuthorize(spec=AuthzSpec(name="api"), action=action).to_step(),
    )


def _durable_stack() -> tuple[DurableFunctionRegistry, DurableFunctionRunner, Any]:
    registry = DurableFunctionRegistry()
    runner = DurableFunctionRunner(registry=registry)
    scheduler = DurableScheduler()
    return registry, runner, DurableKitsDepsModule(runner=runner, scheduler=scheduler)()


def _registry(
    surfaces: list[Any],
    *,
    durable_registry: DurableFunctionRegistry | None = None,
    key: KeyRef = NEW,
    guards: tuple[BeforeStep, ...] = (),
    trust_guards: bool = True,
    **kw: Any,
) -> Any:
    return build_crypto_migration_registry(
        NS,
        surfaces=surfaces,
        suites={WHOLE},
        key=key,
        guards=guards,
        trust_guards=trust_guards,
        durable_registry=durable_registry,
        max_concurrency=2,
        retry=_driver([]).retry,
        **kw,
    )


def _doc_surface(people: Any, name: str = "people", **kw: Any) -> DocumentSurface:
    return DocumentSurface(
        name=name,
        query=people,
        command=people,
        to_update=to_update,
        chunk_size=10,
        **kw,
    )


def _old_store(state: MockState) -> Any:
    return mock_documents(state, crypto=_crypto(OLD))


def _new_store(state: MockState) -> Any:
    return mock_documents(state, crypto=_crypto(NEW, OLD))


# ....................... #
# A1 plan


class TestPlan:
    async def test_plan_reads_no_item_and_classifies_every_surface(self) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 3)
        storage = MockStorageAdapter(state=state, bucket="bucket")
        for n in range(2):
            await storage.upload(UploadedObject(filename=f"{n}.txt", data=b"x"))

        calls = {"count": 0, "list": 0}

        class _DocSpy:
            def __getattr__(self, name: str) -> Any:
                if name in ("get", "find", "find_stream", "project_stream"):
                    raise AssertionError(f"plan read data through {name}")
                if name == "count":
                    return self._count
                return getattr(people, name)

            async def _count(self, *a: Any, **kw: Any) -> int:
                calls["count"] += 1
                return await people.count(*a, **kw)

        class _StorageSpy:
            def __getattr__(self, name: str) -> Any:
                if name in ("get", "download", "download_stream", "head"):
                    raise AssertionError(f"plan read object data through {name}")
                if name == "list":
                    return self._list
                return getattr(storage, name)

            async def _list(self, *a: Any, **kw: Any) -> Any:
                calls["list"] += 1
                return await storage.list(*a, **kw)

        last = datetime(2026, 1, 1, tzinfo=UTC)
        surfaces = [
            DocumentSurface(name="people", query=_DocSpy()),
            ObjectSurface(name="files", query=_StorageSpy()),
            ExpirySurface(
                name="outbox",
                owner="platform",
                retention=timedelta(days=7),
                last_value_at=last,
            ),
            ExpirySurface(name="broker", owner="platform", retention=None),
            NoPathSurface(name="backups", owner="ops"),
        ]
        driver = _driver(surfaces)
        plan = await driver.plan(_ctx(state), CryptoMigrationPlanRequestDTO())

        by_name = {surface.name: surface for surface in plan.surfaces}
        assert calls == {"count": 1, "list": 1}
        assert by_name["people"].surface_class == "rewrite"
        assert by_name["people"].count == 3
        assert by_name["files"].surface_class == "rewrite"
        assert by_name["files"].count == 2
        assert by_name["outbox"].surface_class == "expiry"
        assert by_name["outbox"].horizon == last + timedelta(days=7)
        assert by_name["broker"].surface_class == "no_path"
        assert by_name["broker"].owner == "platform"
        assert by_name["broker"].finding_status == "fail"
        assert by_name["backups"].surface_class == "no_path"
        assert by_name["backups"].owner == "ops"
        assert by_name["backups"].finding_status == "fail"


# ....................... #
# A2 execute


class _Killed(Exception):
    pass


class TestExecute:
    async def test_interrupt_then_resume_continues_from_the_migration_record(self) -> None:
        state = MockState()
        people = _old_store(state)
        ids = await _seed(people, 25)
        new_people = _new_store(state)
        store = _store(_ctx(state))
        driver = _driver([_doc_surface(new_people)])

        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="m1",
                status="running",
                reason="rotation",
                target_suite=WHOLE,
                target_key_id=NEW.key_id,
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )

        class _DiesAfterTen:
            def __init__(self) -> None:
                self.calls = 0

            def __getattr__(self, name: str) -> Any:
                return getattr(new_people, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                self.calls += 1
                if self.calls > 10:
                    raise _Killed("worker died")
                return await new_people.update(*a, **kw)

        broken = _doc_surface(new_people)
        broken = DocumentSurface(
            name="people",
            query=new_people,
            command=_DiesAfterTen(),
            to_update=to_update,
            chunk_size=10,
        )
        driver_broken = _driver([broken])

        with pytest.raises(_Killed):
            await driver_broken.execute(_ctx(state), "m1")

        mid = await store.find_migration("m1")
        assert mid is not None
        assert mid.status == "failed"
        assert mid.surfaces[0].checkpoint == str(ids[9])
        assert mid.surfaces[0].rewritten == 10

        await driver.execute(_ctx(state), "m1")
        final = await store.find_migration("m1")
        assert final is not None
        assert final.status == "completed"
        assert final.surfaces[0].done is True
        assert final.surfaces[0].rewritten == 25
        assert final.surfaces[0].checkpoint == str(ids[-1])
        report = await driver.verify(
            _ctx(state), CryptoMigrationVerifyRequestDTO(migration_id="m1")
        )
        assert report.passed

    async def test_cas_conflict_is_retried_on_the_record(self) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        row = await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration", migration_id="cas", status="running", updated_at=datetime.now(UTC)
            )
        )
        real_command = store.command

        class _ConflictOnce:
            def __init__(self) -> None:
                self.calls = 0

            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *args: Any, **kwargs: Any) -> Any:
                self.calls += 1
                if self.calls == 1:
                    raise exc.concurrency("bump", code="revision_mismatch")
                return await real_command.update(*args, **kwargs)

        conflicting = MigrationRecordStore(query=store.query, command=_ConflictOnce())
        updated = await conflicting.patch(
            row, {"status": "completed", "updated_at": datetime.now(UTC)}
        )
        assert updated.status == "completed"
        assert conflicting.command.calls == 2

    async def test_mutate_migration_retries_a_real_cas_conflict(self) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="real-cas",
                status="running",
                updated_at=datetime.now(UTC),
            )
        )
        real_command = store.command
        first_code: list[str] = []

        class _RacingCommand:
            def __init__(self) -> None:
                self.calls = 0

            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, pk: UUID, rev: int, dto: Any, **kwargs: Any) -> Any:
                self.calls += 1

                if self.calls == 1:
                    # A real concurrent write bumps the revision before our stale CAS lands.
                    await real_command.update(
                        pk,
                        rev,
                        CryptoMigrationRecordUpdate(status="running", updated_at=datetime.now(UTC)),
                    )

                    try:
                        return await real_command.update(pk, rev, dto, **kwargs)
                    except CoreException as error:
                        first_code.append(error.code)
                        raise

                return await real_command.update(pk, rev, dto, **kwargs)

        racing = MigrationRecordStore(query=store.query, command=_RacingCommand())
        updated = await racing.mutate_migration(
            "real-cas",
            lambda current: {"status": "completed", "updated_at": datetime.now(UTC)},
        )
        assert updated.status == "completed"
        assert racing.command.calls == 2
        assert first_code == ["revision_mismatch"]

    async def test_failed_sibling_is_cancelled_before_status_failed_is_final(self) -> None:
        state = MockState()
        old_a = _old_store(state)
        await _seed(old_a, 2)
        new_a = _new_store(state)
        new_b = _new_store(state)
        fail_a = [True]

        class _FlakyQuery:
            def __getattr__(self, name: str) -> Any:
                return getattr(new_a, name)

            async def find_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
                if fail_a[0]:
                    raise exc.infrastructure("first surface failed")
                async for batch in new_a.find_stream(*args, **kwargs):
                    yield batch

        class _SlowQuery:
            def __getattr__(self, name: str) -> Any:
                return getattr(new_b, name)

            async def find_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
                await asyncio.sleep(0.2)
                async for batch in new_b.find_stream(*args, **kwargs):
                    yield batch

        surface_a = DocumentSurface(
            name="a", query=_FlakyQuery(), command=new_a, to_update=to_update, chunk_size=10
        )
        surface_b = DocumentSurface(
            name="b", query=_SlowQuery(), command=new_b, to_update=to_update, chunk_size=10
        )
        driver = _driver([surface_a, surface_b], max_concurrency=2)
        ctx = _ctx(state)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="cancel",
                status="running",
                surfaces=[
                    {"name": "a", "surface_class": "rewrite"},
                    {"name": "b", "surface_class": "rewrite"},
                ],
                updated_at=datetime.now(UTC),
            )
        )

        with pytest.raises(CoreException):
            await driver.execute(ctx, "cancel")

        # The slow sibling must be cancelled before failure is recorded; it may not land
        # a checkpoint or counter after status=failed.
        await asyncio.sleep(0.35)
        failed = await store.find_migration("cancel")
        assert failed is not None and failed.status == "failed"
        slow = next(item for item in failed.surfaces if item.name == "b")
        assert (slow.done, slow.checkpoint, slow.rewritten) == (False, None, 0)

        # A restart proceeds cleanly once the failing cause is gone.
        fail_a[0] = False
        await driver.execute(ctx, "cancel")
        final = await store.find_migration("cancel")
        assert final is not None and final.status == "completed"
        slow_final = next(item for item in final.surfaces if item.name == "b")
        assert slow_final.done is True and slow_final.rewritten == 2

    async def test_execute_refuses_a_pending_surface_with_no_descriptor(self) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="ghost",
                status="running",
                surfaces=[{"name": "ghost", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        driver = _driver([])
        with pytest.raises(CoreException) as caught:
            await driver.execute(ctx, "ghost")
        assert caught.value.code == "crypto_migration.descriptor_missing"
        row = await store.find_migration("ghost")
        assert row is not None and row.status != "completed"

    async def test_execute_refuses_resume_when_recorded_target_mismatches(self) -> None:
        state = MockState()
        old_people = _old_store(state)
        await _seed(old_people, 1)
        new_people = _new_store(state)
        driver = _driver([_doc_surface(new_people)], key=NEW)
        ctx = _ctx(state)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="target-mismatch",
                status="failed",
                target_suite=WHOLE,
                target_key_id=OLD.key_id,
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        with pytest.raises(CoreException) as caught:
            await driver.execute(ctx, "target-mismatch")
        assert caught.value.code == "crypto_migration.resume_target_mismatch"
        row = await store.find_migration("target-mismatch")
        assert row is not None and row.status != "completed"
        with pytest.raises(CoreException) as start_caught:
            await driver.start(ctx, CryptoMigrationStartRequestDTO(migration_id="target-mismatch"))
        assert start_caught.value.code == "crypto_migration.resume_target_mismatch"

    async def test_start_enqueues_before_writing_running_so_interrupted_start_resumes(self) -> None:
        state = MockState()
        old_people = _old_store(state)
        await _seed(old_people, 1)
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)])
        driver.register(durable_registry)
        ctx_no_runner = _ctx(state)
        with pytest.raises(CoreException):
            await driver.start(
                ctx_no_runner, CryptoMigrationStartRequestDTO(migration_id="interrupted")
            )
        ctx = _ctx(state, durable=durable_deps)
        result = await driver.start(ctx, CryptoMigrationStartRequestDTO(migration_id="interrupted"))
        assert result.status == "completed"

    async def test_start_crash_between_enqueue_and_record_write_recovers(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        state = MockState()
        old_people = _old_store(state)
        await _seed(old_people, 1)
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)])
        driver.register(durable_registry)
        ctx = _ctx(state, durable=durable_deps)
        real_create = MigrationRecordStore.create_migration
        failed = False

        async def fail_once(self: MigrationRecordStore, payload: Any) -> Any:
            nonlocal failed
            if not failed:
                failed = True
                raise exc.infrastructure("crash before record write")
            return await real_create(self, payload)

        monkeypatch.setattr(MigrationRecordStore, "create_migration", fail_once)
        with pytest.raises(CoreException):
            await driver.start(ctx, CryptoMigrationStartRequestDTO(migration_id="crash-recover"))
        # The durable run was enqueued before the record write, so resume finds it.
        assert len(state.durable_runs) == 1
        result = await driver.start(
            ctx, CryptoMigrationStartRequestDTO(migration_id="crash-recover")
        )
        assert result.status == "completed"

    async def test_start_reports_failed_not_running_when_durable_run_failed(self) -> None:
        state = MockState()
        old_people = _old_store(state)
        await _seed(old_people, 1)
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)])
        driver.register(durable_registry)
        ctx = _ctx(state, durable=durable_deps)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="failed-run",
                status="failed",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        run_store = resolve_durable_run_store(ctx)
        existing = await run_store.enqueue(
            "wrong.function",
            input_json={"migration_id": "failed-run"},
            idempotency_key="crypto_migration:failed-run",
        )
        held = await run_store.begin(existing.run_id, lease_for=timedelta(minutes=1))
        assert held is not None
        await run_store.fail(existing.run_id, error="boom", fence=held.attempts)

        result = await driver.start(ctx, CryptoMigrationStartRequestDTO(migration_id="failed-run"))
        assert result.status == "failed"
        row = await store.find_migration("failed-run")
        assert row is not None and row.status == "failed"

    async def test_journal_and_record_hold_ids_and_counts_only(self) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 5)
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        surfaces = [_doc_surface(new_people)]
        registry = _registry(
            surfaces,
            durable_registry=durable_registry,
            guards=(),
            trust_guards=True,
        )
        ctx = _ctx(state, durable=durable_deps)

        result = await run_operation(
            registry.freeze(),
            NS.key(CryptoMigrationKernelOp.START),
            CryptoMigrationStartRequestDTO(migration_id="journal"),
            ctx,
        )
        assert result.status == "completed"

        runs = list(state.durable_runs.values())
        assert len(runs) == 1
        assert runs[0]["name"] == "crypto_migration.execute"
        assert runs[0]["input"] == {"migration_id": "journal"}
        serialized = json.dumps(list(state.durable_runs.values()), default=str)
        assert "s0" not in serialized
        assert "secret" not in serialized
        store = _store(ctx)
        row = await store.find_migration("journal")
        assert row is not None
        row_text = row.model_dump_json()
        assert "s0" not in row_text
        assert "secret" not in row_text

    async def test_second_start_is_refused_while_one_migration_runs(self) -> None:
        state = MockState()
        _old_store(state)
        driver = _driver([_doc_surface(_new_store(state))])
        ctx = _ctx(state)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="busy",
                status="running",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        with pytest.raises(CoreException) as caught:
            await driver.start(ctx, CryptoMigrationStartRequestDTO(migration_id="busy"))
        assert caught.value.code == "crypto_migration.already_running"

    @pytest.mark.parametrize(
        ("winner_status", "winner_reason", "winner_target", "expected_error"),
        [
            ("running", "rotation", "other", "crypto_migration.already_running"),
            ("completed", "rotation", "other", None),
            ("failed", "rotation", "other", "crypto_migration.resume_target_mismatch"),
            ("failed", "retirement", "same", "crypto_migration.reason_mismatch"),
        ],
    )
    async def test_competing_resume_revalidates_against_the_winner(
        self,
        monkeypatch: pytest.MonkeyPatch,
        winner_status: str,
        winner_reason: str,
        winner_target: str,
        expected_error: str | None,
    ) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 1)
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)], key=NEW)
        driver.register(durable_registry)
        ctx = _ctx(state, durable=durable_deps)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="race",
                status="failed",
                reason="rotation",
                target_suite=WHOLE,
                target_key_id=NEW.key_id,
                target_fingerprint=driver._target_fingerprint(),
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        other_fp = _driver([_doc_surface(new_people)], key=OLD)._target_fingerprint()
        winner_fp = other_fp if winner_target == "other" else driver._target_fingerprint()
        real_command = ctx.document.command(RECORD_SPEC)
        winner_update = CryptoMigrationRecordUpdate(
            status=winner_status,
            error=None,
            reason=winner_reason,
            target_fingerprint=winner_fp,
            updated_at=datetime.now(UTC),
        )

        class _RacingCommand:
            def __init__(self) -> None:
                self.calls = 0

            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, pk: UUID, rev: int, dto: Any, **kw: Any) -> Any:
                self.calls += 1

                if self.calls == 1:
                    # The winner's resume lands first on the same revision.
                    await real_command.update(pk, rev, winner_update, **kw)
                    raise exc.concurrency("race", code="revision_mismatch")

                return await real_command.update(pk, rev, dto, **kw)

        racing = _RacingCommand()

        def racing_store(self: CryptoMigrationDriver, ctx: Any, *, fence: Any = None) -> Any:
            return MigrationRecordStore(
                query=ctx.document.query(self.record_spec),
                command=racing,
                fence=fence,
            )

        monkeypatch.setattr(CryptoMigrationDriver, "_store", racing_store)

        if expected_error is not None:
            with pytest.raises(CoreException) as caught:
                await driver.start(ctx, CryptoMigrationStartRequestDTO(migration_id="race"))
            assert caught.value.code == expected_error
        else:
            result = await driver.start(ctx, CryptoMigrationStartRequestDTO(migration_id="race"))
            assert result.status == "completed"

        row = await store.find_migration("race")
        assert row is not None
        assert row.status == winner_status
        assert row.reason == winner_reason
        assert row.target_fingerprint == winner_fp

    async def test_a_durable_run_reclaimed_by_recovery_continues_from_the_record(
        self,
    ) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 3)
        new_people = _new_store(state)
        durable_registry, runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)])
        driver.register(durable_registry)
        ctx = _ctx(state, durable=durable_deps)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="recover",
                status="running",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        await runner.enqueue(ctx, "crypto_migration.execute", {"migration_id": "recover"})
        assert await runner.recover(ctx, limit=5) == 1
        row = await store.find_migration("recover")
        assert row is not None and row.status == "completed"
        assert row.surfaces[0].rewritten == 3

    async def test_read_back_detects_a_write_that_changed_a_field(self) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 2)
        new_people = _new_store(state)
        bad = DocumentSurface(
            name="people",
            query=new_people,
            command=new_people,
            to_update=lambda doc: PersonUpdate(secret="different"),
            chunk_size=10,
        )
        driver = _driver([bad])
        store = _store(_ctx(state))
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="readback",
                status="running",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        with pytest.raises(CoreException) as caught:
            await driver.execute(_ctx(state), "readback")
        assert caught.value.code == READBACK_MISMATCH_CODE

    async def test_unreadable_and_contended_items_are_isolated_and_listed(self) -> None:
        state = MockState()
        people = _old_store(state)
        ids = await _seed(people, 4)
        tampered = ids[0]
        contended = ids[1]
        _tamper(state, tampered)
        new_people = _new_store(state)

        class _Contended:
            def __getattr__(self, name: str) -> Any:
                return getattr(new_people, name)

            async def update(self, pk: UUID, rev: int, dto: Any, **kw: Any) -> Any:
                if pk == contended:
                    raise exc.concurrency("race", code="revision_mismatch")
                return await new_people.update(pk, rev, dto, **kw)

        surface = DocumentSurface(
            name="people",
            query=new_people,
            command=_Contended(),
            to_update=to_update,
            chunk_size=10,
        )
        driver = _driver([surface], max_conflict_retries=1)
        store = _store(_ctx(state))
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="isolate",
                status="running",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        await driver.execute(_ctx(state), "isolate")
        row = await store.find_migration("isolate")
        assert row is not None
        state_row = row.surfaces[0]
        assert state_row.contended == 1
        assert [(item.id, item.code) for item in state_row.unreadable_items] == [
            (str(tampered), "core.crypto.aead_auth_failed")
        ]
        assert state_row.rewritten == 2


# ....................... #
# A3 verify


class TestVerify:
    async def test_verify_lists_unreadable_and_plaintext_items_and_new_items_separately(
        self,
    ) -> None:
        state = MockState()
        people = _old_store(state)
        ids = await _seed(people, 4)
        _tamper(state, ids[0])
        _rows(state)[ids[1]]["secret"] = "legacy plaintext"
        new_people = _new_store(state)
        driver = _driver([_doc_surface(new_people)])

        report = await driver.verify(_ctx(state), CryptoMigrationVerifyRequestDTO())
        surface = report.surfaces[0]
        assert surface.verifier == "verify_documents"
        assert not report.passed
        assert "unreadable" in surface.failures
        assert "plaintext" in surface.failures
        assert surface.envelopes
        assert [(item.id, item.code) for item in surface.unreadable_items] == [
            (str(ids[0]), "core.crypto.aead_auth_failed")
        ]
        assert [(item.id, item.code) for item in surface.plaintext_items] == [
            (str(ids[1]), "core.crypto.plaintext_rejected")
        ]

    async def test_new_items_during_verify_are_counted_separately(self) -> None:
        state = MockState()
        new_people = _new_store(state)
        await _seed(new_people, 2)

        class _Busy:
            def __getattr__(self, name: str) -> Any:
                return getattr(new_people, name)

            async def find_stream(self, *a: Any, **kw: Any) -> AsyncIterator[Any]:
                await new_people.create(PersonCreate(name="late", secret="late"))
                async for batch in new_people.find_stream(*a, **kw):
                    yield batch

        driver = _driver([_doc_surface(_Busy())])
        report = await driver.verify(_ctx(state), CryptoMigrationVerifyRequestDTO())
        assert report.passed
        assert report.surfaces[0].new == 1

    async def test_infrastructure_error_stops_verify_and_records_nothing(self) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 2)
        new_people = _new_store(state)

        class _Broken:
            def __getattr__(self, name: str) -> Any:
                return getattr(new_people, name)

            async def find_stream(self, *a: Any, **kw: Any) -> AsyncIterator[Any]:
                raise exc.infrastructure("kms down")
                yield  # pragma: no cover

        ledger = InMemoryCryptoEvidenceLedger()
        driver = _driver([_doc_surface(_Broken())])
        with pytest.raises(CoreException) as caught:
            await driver.verify(_ctx(state, ledger=ledger), CryptoMigrationVerifyRequestDTO())
        assert caught.value.kind is ExceptionKind.INFRASTRUCTURE
        assert ledger.crypto_evidence() == ()

    async def test_verify_before_execute_is_the_survey_and_objects_name_their_verifier(
        self,
    ) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 2)
        old_new = _new_store(state)
        state.storage_buckets.add("bucket")
        storage = MockStorageAdapter(state=state, bucket="bucket")
        driver = _driver([_doc_surface(old_new), ObjectSurface(name="files", query=storage)])
        before = await driver.verify(_ctx(state), CryptoMigrationVerifyRequestDTO())
        assert before.surfaces[0].verifier == "verify_documents"
        assert before.surfaces[1].verifier == "verify_objects"
        assert not before.passed
        assert before.surfaces[0].off_target == 2

    async def test_waiver_backed_evidence_caps_expiry_and_is_not_verified(self) -> None:
        state = MockState()
        ledger = InMemoryCryptoEvidenceLedger()
        allowed = datetime.now(UTC) + timedelta(minutes=10)
        driver = _driver(
            [
                ExpirySurface(name="broker", owner="ops", retention=None),
                NoPathSurface(name="backups", owner="ops"),
            ],
            evidence_ttl=timedelta(hours=1),
        )
        report = await driver.verify(
            _ctx(state, ledger=ledger),
            CryptoMigrationVerifyRequestDTO(
                no_path_exceptions=[
                    CryptoMigrationNoPathExceptionDTO(
                        surface="broker", owner="ops", allowed_until=allowed
                    ),
                    CryptoMigrationNoPathExceptionDTO(
                        surface="backups", owner="ops", allowed_until=allowed
                    ),
                ],
            ),
        )
        assert report.passed
        evidence = {record.component: record for record in ledger.crypto_evidence()}
        for name in ("broker", "backups"):
            record = evidence[name]
            assert record.expires_at is not None and record.expires_at <= allowed
            assert record.level.value != "verified"
            assert "not_verified" in record.limitations

    async def test_verify_missing_migration_record_fails_closed(self) -> None:
        state = MockState()
        new_people = _new_store(state)
        await _seed(new_people, 1)
        driver = _driver([_doc_surface(new_people)])
        with pytest.raises(CoreException) as caught:
            await driver.verify(
                _ctx(state), CryptoMigrationVerifyRequestDTO(migration_id="missing")
            )
        assert caught.value.code == "crypto_migration.not_found"

    async def test_verify_empty_surface_selection_fails_closed(self) -> None:
        state = MockState()
        new_people = _new_store(state)
        await _seed(new_people, 1)
        driver = _driver([_doc_surface(new_people)])
        with pytest.raises(CoreException) as caught:
            await driver.verify(_ctx(state), CryptoMigrationVerifyRequestDTO(surfaces=[]))
        assert caught.value.code == "crypto_migration.no_surfaces"
        empty_driver = _driver([])
        with pytest.raises(CoreException) as caught_empty:
            await empty_driver.verify(_ctx(state), CryptoMigrationVerifyRequestDTO())
        assert caught_empty.value.code == "crypto_migration.no_surfaces"


# ....................... #
# A4 compromise


class TestCompromise:
    async def test_same_key_target_and_missing_redeploy_are_refused(self) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 2)
        new_people = _new_store(state)

        same = _driver([_doc_surface(new_people)], key=OLD, compromised_key=OLD)
        with pytest.raises(CoreException) as caught:
            await same.start(
                _ctx(state),
                CryptoMigrationStartRequestDTO(
                    migration_id="c-same",
                    reason="compromise",
                    redeploy_attested_at=datetime.now(UTC),
                ),
            )
        assert caught.value.code == "crypto_migration.compromised_key_target"

        driver = _driver([_doc_surface(new_people)], compromised_key=OLD)
        with pytest.raises(CoreException) as caught:
            await driver.start(
                _ctx(state),
                CryptoMigrationStartRequestDTO(migration_id="c-cache", reason="compromise"),
            )
        assert caught.value.code == "crypto_migration.cache_not_emptied"

    async def test_compromise_restart_checks_refusals_and_records_compromised_key(self) -> None:
        state = MockState()
        old_people = _old_store(state)
        await _seed(old_people, 2)
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)], compromised_key=OLD)
        driver.register(durable_registry)
        ctx = _ctx(state, durable=durable_deps)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="comp-restart",
                status="failed",
                reason="compromise",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )

        # Refusals still hold when restarting an existing record.
        with pytest.raises(CoreException) as no_attestation:
            await driver.start(
                ctx,
                CryptoMigrationStartRequestDTO(migration_id="comp-restart", reason="compromise"),
            )
        assert no_attestation.value.code == "crypto_migration.cache_not_emptied"

        same_key_driver = _driver([_doc_surface(new_people)], key=OLD, compromised_key=OLD)
        with pytest.raises(CoreException) as same_key:
            await same_key_driver.start(
                ctx,
                CryptoMigrationStartRequestDTO(
                    migration_id="comp-restart",
                    reason="compromise",
                    redeploy_attested_at=datetime.now(UTC),
                ),
            )
        assert same_key.value.code == "crypto_migration.compromised_key_target"

        result = await driver.start(
            ctx,
            CryptoMigrationStartRequestDTO(
                migration_id="comp-restart",
                reason="compromise",
                redeploy_attested_at=datetime.now(UTC),
            ),
        )
        assert result.status == "completed"
        assert result.compromised_key_id == OLD.key_id

    async def test_compromise_reencrypts_and_reports_earlier_captures_exposed(self) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 3)
        before = {pk: row["secret"] for pk, row in _rows(state).items()}
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)], compromised_key=OLD)
        driver.register(durable_registry)
        ctx = _ctx(state, durable=durable_deps)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="comp",
                status="pending",
                updated_at=datetime.now(UTC),
            )
        )
        # Start through the driver after wiring the durable registry handler.
        result = await driver.start(
            ctx,
            CryptoMigrationStartRequestDTO(
                migration_id="comp2",
                reason="compromise",
                redeploy_attested_at=datetime.now(UTC),
            ),
        )
        assert result.status == "completed"
        assert result.notice == COMPROMISE_NOTICE
        assert result.report_text is not None
        assert "fresh keys" in result.report_text
        assert "remain exposed" in result.report_text
        assert "rewrap" not in result.report_text.lower()
        assert {pk: row["secret"] for pk, row in _rows(state).items()} != before
        report = await driver.verify(_ctx(state), CryptoMigrationVerifyRequestDTO())
        assert report.passed


# ....................... #
# A6/A7 KMS throttle + evidence


class _ThrottlingKms:
    def __init__(self, inner: Any, fail_first: int = 1) -> None:
        self.inner = inner
        self.fail_left = fail_first
        self.calls = 0

    def _maybe(self) -> None:
        self.calls += 1
        if self.fail_left > 0:
            self.fail_left -= 1
            raise exc.throttled("rate limited", code="rate_limited")

    async def generate_data_key(self, key_ref: KeyRef) -> Any:
        self._maybe()
        return await self.inner.generate_data_key(key_ref)

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        self._maybe()
        return await self.inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)

    def generate_data_key_sync(self, key_ref: KeyRef) -> Any:
        self._maybe()
        return self.inner.generate_data_key_sync(key_ref)

    def unwrap_data_key_sync(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        self._maybe()
        return self.inner.unwrap_data_key_sync(wrapped=wrapped, key_ref=key_ref)


class TestThrottleAndEvidence:
    async def test_a_throttled_kms_waits_and_retries_never_falls_back(self) -> None:
        state = MockState()
        kms = _ThrottlingKms(MockKeyManagement(), fail_first=2)
        old_people = mock_documents(state, crypto=_crypto(OLD))
        await _seed(old_people, 2)
        new_people = mock_documents(state, crypto=_crypto(NEW, OLD, kms=kms))
        driver = _driver([_doc_surface(new_people)])
        store = _store(_ctx(state))
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="throttle",
                status="running",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        await driver.execute(_ctx(state), "throttle")
        row = await store.find_migration("throttle")
        assert row is not None and row.status == "completed"
        assert kms.calls > 2
        report = await driver.verify(_ctx(state), CryptoMigrationVerifyRequestDTO())
        assert report.passed

    async def test_verify_emits_evidence_per_surface_without_key_ids(self) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 2)
        new_people = _new_store(state)
        ledger = InMemoryCryptoEvidenceLedger()
        driver = _driver([_doc_surface(new_people, name="people_surface")])
        report = await driver.verify(_ctx(state, ledger=ledger), CryptoMigrationVerifyRequestDTO())
        assert report.synthetic
        evidence = ledger.crypto_evidence()
        assert [record.component for record in evidence] == ["people_surface"]
        assert evidence[0].synthetic is True
        assert evidence[0].observed_suites
        rendered = repr(evidence[0]) + str(dict(evidence[0].observed_suites))
        assert OLD.key_id not in rendered
        assert NEW.key_id not in rendered


# ....................... #
# A5 retirement record and proof


class TestRetirementRecord:
    async def test_missing_record_records_pending_and_gate_needs_every_conjunct(self) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        proof = build_retirement_proof(store)

        assert await proof(KeyRef(key_id="k1"), provider_created_at=_LEGACY_EVIDENCE) is False
        pending = await store.find_retirement("k1")
        assert pending is not None and pending.pending_retirement is True

        all_pass = {
            "live_verified": True,
            "restore_verified": True,
            "retention_approved": True,
            "retained_backups": ["b1"],
            "accounted_backups": ["b1"],
            "open_no_path_exceptions": [],
            "operator_action_at": datetime(2026, 1, 1, tzinfo=UTC),
            "updated_at": datetime.now(UTC),
        }
        for missing_key in (
            "live_verified",
            "restore_verified",
            "retention_approved",
            "accounted_backups",
            "open_no_path_exceptions",
            "operator_action_at",
        ):
            row = await store.find_retirement("k1")
            assert row is not None
            bad = dict(all_pass)
            if missing_key == "accounted_backups":
                bad[missing_key] = []
            elif missing_key == "open_no_path_exceptions":
                bad[missing_key] = ["backup_copy"]
            elif missing_key == "operator_action_at":
                bad[missing_key] = None
            else:
                bad[missing_key] = False
            await store.patch(row, bad)
            assert await proof(KeyRef(key_id="k1"), provider_created_at=_LEGACY_EVIDENCE) is False

        row = await store.find_retirement("k1")
        assert row is not None
        await store.patch(row, all_pass)
        assert await proof(KeyRef(key_id="k1"), provider_created_at=_LEGACY_EVIDENCE) is True

    async def test_a_passing_retirement_proof_is_consumed_once(self) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        proof = build_retirement_proof(store)
        await proof(KeyRef(key_id="k1"), provider_created_at=_LEGACY_EVIDENCE)
        row = await store.find_retirement("k1")
        assert row is not None
        await store.patch(
            row,
            {
                "live_verified": True,
                "restore_verified": True,
                "retention_approved": True,
                "retained_backups": ["b1"],
                "accounted_backups": ["b1"],
                "open_no_path_exceptions": [],
                "operator_action_at": datetime(2026, 1, 1, tzinfo=UTC),
                "updated_at": datetime.now(UTC),
            },
        )
        assert await proof(KeyRef(key_id="k1"), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement("k1")
        assert row is not None and row.claimed is True and row.consumed is False
        await commit_retirement_proof(proof, KeyRef(key_id="k1"))
        row = await store.find_retirement("k1")
        assert row is not None and row.consumed is True
        assert await proof(KeyRef(key_id="k1"), provider_created_at=_LEGACY_EVIDENCE) is False

    def test_migration_and_retirement_code_calls_no_destroy_api(self) -> None:
        from pathlib import Path

        root = Path("src/forze_kits/aggregates/crypto_migration")
        text = "\n".join(path.read_text() for path in root.glob("*.py"))
        for destructive in (
            "schedule_key_deletion",
            "destroy_crypto_key_versions",
            "transit_delete_key",
            ".delete_key(",
        ):
            assert destructive not in text


# ....................... #
# A8 operations


class TestOperations:
    async def test_record_spec_declares_partial_unique_indexes(self) -> None:
        from forze.application.contracts.document import DocumentIndex

        spec = crypto_migration_record_spec()
        assert (
            DocumentIndex(fields=("kind", "migration_id"), unique=True, skip_null=True)
            in spec.required_indexes
        )
        assert (
            DocumentIndex(
                fields=("kind", "key_id", "key_instance"), unique=True, skip_null=True
            )
            in spec.required_indexes
        )

        state = MockState()
        ctx = _ctx(state)
        command = ctx.document.command(spec)
        payload = CryptoMigrationRecordCreate(
            kind="retirement",
            key_id="same-key",
            key_instance="same-instance",
            status="pending",
            updated_at=datetime.now(UTC),
        )
        await command.create(payload)
        with pytest.raises(CoreException):
            await command.create(payload)

    def test_default_max_concurrency_is_pinned(self) -> None:
        from forze_kits.aggregates.crypto_migration import DEFAULT_MAX_CONCURRENCY

        assert DEFAULT_MAX_CONCURRENCY == 4

    def test_registry_ops_are_guarded_and_named(self) -> None:
        state = MockState()
        _old_store(state)
        registry = _registry(
            [_doc_surface(_new_store(state))],
            guards=_guards(),
            trust_guards=False,
        )
        catalog = registry.freeze().catalog()
        assert set(catalog) == {
            NS.key(CryptoMigrationKernelOp.PLAN),
            NS.key(CryptoMigrationKernelOp.START),
            NS.key(CryptoMigrationKernelOp.STATUS),
            NS.key(CryptoMigrationKernelOp.VERIFY),
        }
        for op in CryptoMigrationKernelOp:
            assert catalog[NS.key(op)].required_permissions == ("crypto:migrate",)

    def test_guards_declaring_no_authorization_refuse_the_build(self) -> None:
        with pytest.raises(CoreException) as caught:
            _registry([], guards=(), trust_guards=False)
        assert caught.value.code == "crypto_migration_guards_unauthorized"

    async def test_an_unauthorized_call_is_refused(self) -> None:
        state = MockState()
        _old_store(state)
        registry = _registry(
            [_doc_surface(_new_store(state))],
            guards=_guards(),
            trust_guards=False,
        ).freeze()
        ctx = _ctx(state)
        with pytest.raises(CoreException):
            await run_operation(
                registry,
                NS.key(CryptoMigrationKernelOp.PLAN),
                CryptoMigrationPlanRequestDTO(),
                ctx,
            )

    async def test_plan_and_status_are_queries(self) -> None:
        state = MockState()
        people = _old_store(state)
        await _seed(people, 2)
        registry = _registry([_doc_surface(_new_store(state))]).freeze()
        ctx = _ctx(state)
        plan = await run_operation(
            registry, NS.key(CryptoMigrationKernelOp.PLAN), CryptoMigrationPlanRequestDTO(), ctx
        )
        assert plan.surfaces[0].count == 2


# ....................... #
# Coverage-focused branches


class TestBranchCoverage:
    def test_surface_classes(self) -> None:
        assert DocumentSurface(name="d", query=object()).surface_class is SurfaceClass.REWRITE
        assert ObjectSurface(name="o", query=object()).surface_class is SurfaceClass.REWRITE
        assert SeriesSurface(name="s", admin=object()).surface_class is SurfaceClass.REWRITE
        assert (
            ExpirySurface(name="e1", owner="ops", retention=None).surface_class
            is SurfaceClass.NO_PATH
        )
        assert (
            ExpirySurface(name="e2", owner="ops", retention=timedelta(days=1)).surface_class
            is SurfaceClass.EXPIRY
        )
        assert NoPathSurface(name="n", owner="ops").surface_class is SurfaceClass.NO_PATH

    async def test_record_verify_evidence_with_and_without_ledger(self) -> None:
        state = MockState()
        people = _new_store(state)
        await _seed(people, 1)
        report = await verify_documents(people, suites={WHOLE}, key=NEW)
        ledger = InMemoryCryptoEvidenceLedger()
        recorded = record_verify_evidence(ledger, "people", report, target_suite=WHOLE)
        assert [entry.component for entry in ledger.crypto_evidence()] == ["people"]
        assert recorded.component == "people"
        unrecorded = record_verify_evidence(None, "people", report)
        assert unrecorded.component == "people"

    async def test_patient_retry_honors_retry_hint(self) -> None:
        from forze_kits.aggregates.crypto_migration.driver import _patient_retry

        attempts = 0

        async def call() -> str:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise exc.throttled("slow down", details={"retry_after": 0.0})
            return "ok"

        retry = _patient_retry(
            RetryStrategy(
                max_attempts=3,
                backoff=BackoffStrategy(
                    base=timedelta(milliseconds=1),
                    max=timedelta(milliseconds=1),
                    jitter="none",
                ),
                retry_on=frozenset({ExceptionKind.THROTTLED}),
            )
        )
        assert await retry(call) == "ok"

    async def test_plan_branches_unknown_series_empty_owner_and_target(self) -> None:
        state = MockState()
        driver = _driver(
            [
                SeriesSurface(name="series", admin=object()),
                NoPathSurface(name="noowner", owner=""),
            ]
        )
        with pytest.raises(CoreException) as unknown:
            await driver.plan(_ctx(state), CryptoMigrationPlanRequestDTO(surfaces=["ghost"]))
        assert unknown.value.code == "crypto_migration.surface_unknown"
        with pytest.raises(CoreException) as no_owner:
            await driver.plan(_ctx(state), CryptoMigrationPlanRequestDTO())
        assert no_owner.value.code == "crypto_migration.no_path_owner_missing"

        series_driver = _driver([SeriesSurface(name="series", admin=object())])
        plan = await series_driver.plan(_ctx(state), CryptoMigrationPlanRequestDTO())
        assert plan.surfaces[0].surface_class == "rewrite"

        weird = _driver([object()])  # type: ignore[list-item]
        with pytest.raises(CoreException) as invalid:
            await weird.plan(_ctx(state), CryptoMigrationPlanRequestDTO())
        assert invalid.value.code == "crypto_migration.surface_invalid"

        empty_suites = CryptoMigrationDriver(
            surfaces=(),
            suites=frozenset(),
            key=NEW,
            record_spec=RECORD_SPEC,
            max_concurrency=1,
        )
        with pytest.raises(CoreException) as no_target:
            await empty_suites.plan(_ctx(state), CryptoMigrationPlanRequestDTO())
        assert no_target.value.code == "crypto_migration.target_suite_missing"

        compromise_driver = _driver([NoPathSurface(name="backups", owner="ops")])
        plan = await compromise_driver.plan(
            _ctx(state), CryptoMigrationPlanRequestDTO(reason="compromise")
        )
        assert any(p.status == "fail" for p in plan.preconditions)

    async def test_plan_object_surface_pages_until_empty(self) -> None:
        state = MockState()
        state.storage_buckets.add("bucket")
        storage = MockStorageAdapter(state=state, bucket="bucket")
        for n in range(2):
            await storage.upload(UploadedObject(filename=f"{n}.txt", data=b"x"))
        driver = _driver([ObjectSurface(name="files", query=storage, page_size=1)])
        plan = await driver.plan(_ctx(state), CryptoMigrationPlanRequestDTO())
        assert plan.surfaces[0].count == 2
        empty = _driver([ObjectSurface(name="files", query=storage, page_size=10, prefix="none/")])
        plan_empty = await empty.plan(_ctx(state), CryptoMigrationPlanRequestDTO())
        assert plan_empty.surfaces[0].count == 0

    async def test_verify_expiry_nopath_series_and_unknown_branches(self) -> None:
        state = MockState()
        now = datetime.now(UTC)
        driver = _driver(
            [
                SeriesSurface(name="series", admin=object()),
                ExpirySurface(
                    name="past",
                    owner="ops",
                    retention=timedelta(days=1),
                    last_value_at=now - timedelta(days=2),
                ),
                ExpirySurface(
                    name="future",
                    owner="ops",
                    retention=timedelta(days=1),
                    last_value_at=now,
                ),
                ExpirySurface(
                    name="unbounded_unused",
                    owner="ops",
                    retention=None,
                    old_suite_used=False,
                ),
                NoPathSurface(name="unused", owner="ops", old_suite_used=False),
                NoPathSurface(name="blocked", owner="ops", old_suite_used=True),
            ]
        )
        report = await driver.verify(_ctx(state), CryptoMigrationVerifyRequestDTO())
        by_name = {s.name: s for s in report.surfaces}
        assert by_name["series"].verifier == "none"
        assert by_name["past"].passed is True
        assert by_name["future"].passed is False
        assert by_name["unbounded_unused"].passed is True
        assert by_name["unused"].passed is True
        assert by_name["blocked"].passed is False
        assert not report.passed

        weird = _driver([object()])  # type: ignore[list-item]
        with pytest.raises(CoreException) as invalid:
            await weird.verify(_ctx(state), CryptoMigrationVerifyRequestDTO())
        assert invalid.value.code == "crypto_migration.surface_invalid"

    async def test_start_completed_conflict_and_compromise_branches(self) -> None:
        state = MockState()
        _new_store(state)
        driver = _driver([_doc_surface(_new_store(state))])
        ctx = _ctx(state)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="done",
                status="completed",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        result = await driver.start(ctx, CryptoMigrationStartRequestDTO(migration_id="done"))
        assert result.status == "completed"

        no_key = _driver([_doc_surface(_new_store(state))])
        with pytest.raises(CoreException) as missing:
            await no_key.start(
                ctx,
                CryptoMigrationStartRequestDTO(
                    migration_id="comp-missing",
                    reason="compromise",
                    redeploy_attested_at=datetime.now(UTC),
                ),
            )
        assert missing.value.code == "crypto_migration.compromised_key_missing"

        future = datetime.now(UTC) + timedelta(minutes=5)
        late = _driver(
            [_doc_surface(_new_store(state))],
            compromised_key=OLD,
            compromised_at=future,
        )
        with pytest.raises(CoreException) as early:
            await late.start(
                ctx,
                CryptoMigrationStartRequestDTO(
                    migration_id="comp-early",
                    reason="compromise",
                    redeploy_attested_at=datetime.now(UTC),
                ),
            )
        assert early.value.code == "crypto_migration.cache_not_emptied"

        durable_registry, _runner, durable_deps = _durable_stack()
        conflicting = _driver([_doc_surface(_new_store(state))])
        conflicting.register(durable_registry)
        real_create = MigrationRecordStore.create_migration

        async def conflict_create(self: MigrationRecordStore, payload: Any) -> Any:
            raise exc.conflict("raced", code="core.conflict")

        dctx = _ctx(state, durable=durable_deps)
        import forze_kits.aggregates.crypto_migration.records as records_mod

        records_mod.MigrationRecordStore.create_migration = conflict_create  # type: ignore[method-assign]
        try:
            with pytest.raises(CoreException) as raced:
                await conflicting.start(
                    dctx, CryptoMigrationStartRequestDTO(migration_id="raced-start")
                )
            assert raced.value.code == "crypto_migration.already_running"
        finally:
            records_mod.MigrationRecordStore.create_migration = real_create  # type: ignore[method-assign]

    async def test_status_execute_and_handler_missing_branches(self) -> None:
        state = MockState()
        driver = _driver([_doc_surface(_new_store(state))])
        ctx = _ctx(state)
        store = _store(ctx)
        row = await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="status",
                status="completed",
                surfaces=[],
                updated_at=datetime.now(UTC),
            )
        )
        status = await driver.status(ctx, CryptoMigrationStatusRequestDTO(migration_id="status"))
        assert status.migration_id == "status"
        with pytest.raises(CoreException) as missing_status:
            await driver.status(ctx, CryptoMigrationStatusRequestDTO(migration_id="none"))
        assert missing_status.value.kind is ExceptionKind.NOT_FOUND
        with pytest.raises(CoreException) as bad_input:
            await driver.handler(ctx, {})
        assert bad_input.value.code == "crypto_migration.migration_id_missing"
        with pytest.raises(CoreException) as missing_exec:
            await driver.execute(ctx, "none")
        assert missing_exec.value.kind is ExceptionKind.NOT_FOUND
        await driver.execute(ctx, "status")
        assert row.status == "completed"

    async def test_execute_series_object_incomplete_and_progress_fallbacks(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)

        class _SeriesAdmin:
            async def reencrypt(self, *, chunk_size: int = 500) -> Any:
                return SeriesReencryptReport(rewritten=2, skipped_missing=1, quarantined=1)

        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="series-ok",
                status="running",
                surfaces=[{"name": "series", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        series_driver = _driver([SeriesSurface(name="series", admin=_SeriesAdmin(), chunk_size=5)])
        await series_driver.execute(ctx, "series-ok")
        row = await store.find_migration("series-ok")
        assert row is not None and row.surfaces[0].rewritten == 2
        assert len(row.surfaces[0].unreadable_items) == 1

        class _NoneAdmin:
            async def reencrypt(self, *, chunk_size: int = 500) -> Any:
                return None

        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="series-none",
                status="running",
                surfaces=[{"name": "series", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        with pytest.raises(CoreException) as no_report:
            await _driver([SeriesSurface(name="series", admin=_NoneAdmin())]).execute(
                ctx, "series-none"
            )
        assert no_report.value.code == "crypto_migration.series_report_missing"

        state.storage_buckets.add("bucket")
        storage = MockStorageAdapter(state=state, bucket="bucket")
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="objects",
                status="running",
                surfaces=[{"name": "files", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        await _driver([ObjectSurface(name="files", query=storage, command=storage)]).execute(
            ctx, "objects"
        )
        row = await store.find_migration("objects")
        assert row is not None and row.status == "completed"

        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="obj-incomplete",
                status="running",
                surfaces=[{"name": "files", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        with pytest.raises(CoreException) as obj_incomplete:
            await _driver([ObjectSurface(name="files", query=storage, command=None)]).execute(
                ctx, "obj-incomplete"
            )
        assert obj_incomplete.value.code == "crypto_migration.surface_incomplete"

        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="doc-incomplete",
                status="running",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        with pytest.raises(CoreException) as doc_incomplete:
            await _driver(
                [DocumentSurface(name="people", query=storage, command=None, to_update=None)]
            ).execute(ctx, "doc-incomplete")
        assert doc_incomplete.value.code == "crypto_migration.surface_incomplete"

        class _UnknownSurface:
            name = "weird"
            owner = "ops"

            @property
            def surface_class(self) -> SurfaceClass:
                return SurfaceClass.REWRITE

        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="unfinished",
                status="running",
                surfaces=[{"name": "weird", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        with pytest.raises(CoreException) as unfinished:
            await _driver([_UnknownSurface()]).execute(ctx, "unfinished")
        assert unfinished.value.code == "crypto_migration.surfaces_unfinished"

        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="missing-surface-state",
                status="running",
                surfaces=[],
                updated_at=datetime.now(UTC),
            )
        )
        with pytest.raises(CoreException) as missing_state:
            await series_driver._execute_surface(
                store,
                "missing-surface-state",
                "ghost",
                SeriesSurface(name="ghost", admin=_SeriesAdmin()),
                None,
            )
        assert missing_state.value.code == "crypto_migration.surface_missing"
        with pytest.raises(CoreException) as missing_row:
            await series_driver._execute_surface(
                store,
                "missing-row",
                "ghost",
                SeriesSurface(name="ghost", admin=_SeriesAdmin()),
                None,
            )
        assert missing_row.value.kind is ExceptionKind.NOT_FOUND

        # Progress projector unavailable: execute still completes.
        people_state = MockState()
        old_people = _old_store(people_state)
        await _seed(old_people, 1)
        new_people = _new_store(people_state)
        pctx = _ctx(people_state)
        pstore = _store(pctx)
        await pstore.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="no-progress",
                status="running",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )

        def broken_projector(ctx: Any) -> Any:
            raise exc.precondition("no job record")

        import forze_kits.aggregates.crypto_migration.driver as driver_mod

        monkeypatch.setattr(driver_mod, "build_job_progress_projector", broken_projector)
        await _driver([_doc_surface(new_people)]).execute(pctx, "no-progress")
        row = await pstore.find_migration("no-progress")
        assert row is not None and row.status == "completed"

        class _BrokenReporter:
            async def report(self, *a: Any, **kw: Any) -> None:
                raise exc.precondition("report failed")

            async def finish(self, *a: Any, **kw: Any) -> None:
                raise exc.precondition("finish failed")

            async def fail(self, *a: Any, **kw: Any) -> None:
                raise exc.precondition("fail failed")

        await CryptoMigrationDriver._safe_report(_BrokenReporter(), 0.5, "s")
        await CryptoMigrationDriver._safe_finish(_BrokenReporter())
        await CryptoMigrationDriver._safe_fail(_BrokenReporter(), "boom")

    async def test_record_store_branches(self) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        row = await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="recs",
                status="running",
                updated_at=datetime.now(UTC),
            )
        )
        # create_retirement conflict path through the real unique index.
        first = await store.create_retirement("dup", pending=True)
        again = await store.create_retirement("dup", pending=True)
        assert again.id == first.id

        real_command = store.command
        real_query = store.query

        class _AlwaysConflict:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.concurrency("race", code="revision_mismatch")

            async def create(self, payload: Any) -> Any:
                raise exc.concurrency("race", code="revision_mismatch")

        class _AlwaysInfra:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.infrastructure("down")

            async def create(self, payload: Any) -> Any:
                raise exc.infrastructure("down")

        class _NoRowQuery:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_query, name)

            async def find(self, *a: Any, **kw: Any) -> Any:
                return None

            async def get(self, *a: Any, **kw: Any) -> Any:
                return None

        conflict_store = MigrationRecordStore(query=real_query, command=_AlwaysConflict())
        with pytest.raises(CoreException):
            await conflict_store.create_retirement("new-key", pending=True)
        infra_store = MigrationRecordStore(query=real_query, command=_AlwaysInfra())
        with pytest.raises(CoreException) as infra_create:
            await infra_store.create_retirement("newer-key", pending=True)
        assert infra_create.value.kind is ExceptionKind.INFRASTRUCTURE
        with pytest.raises(CoreException):
            await infra_store.patch(row, {"status": "completed", "updated_at": datetime.now(UTC)})
        with pytest.raises(CoreException):
            await conflict_store.patch(
                row, {"status": "completed", "updated_at": datetime.now(UTC)}, attempts=2
            )
        no_row = MigrationRecordStore(query=_NoRowQuery(), command=_AlwaysConflict())
        with pytest.raises(CoreException):
            await no_row.patch(
                row,
                {"status": "completed", "updated_at": datetime.now(UTC)},
                attempts=2,
            )
        with pytest.raises(CoreException):
            await no_row.create_retirement("another-key", pending=True)
        with pytest.raises(CoreException) as missing_mut:
            await store.mutate_migration("missing-id", lambda r: {"status": "completed"})
        assert missing_mut.value.kind is ExceptionKind.NOT_FOUND
        unchanged = await store.mutate_migration("recs", lambda r: None)
        assert unchanged.migration_id == "recs"
        infra_mut = MigrationRecordStore(query=real_query, command=_AlwaysInfra())
        with pytest.raises(CoreException):
            await infra_mut.mutate_migration(
                "recs", lambda r: {"status": "completed", "updated_at": datetime.now(UTC)}
            )
        with pytest.raises(CoreException):
            await conflict_store.mutate_migration(
                "recs", lambda r: {"status": "completed", "updated_at": datetime.now(UTC)}
            )

        pending = await store.create_retirement("pending-again", pending=False)
        await store.record_pending_retirement("pending-again")
        refreshed = await store.find_retirement("pending-again")
        assert refreshed is not None and refreshed.pending_retirement is True
        assert pending.pending_retirement is False

    async def test_factories_branches_and_ops_handlers(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import forze_kits.aggregates.crypto_migration.factories as factories_mod

        state = MockState()
        key = NEW
        surfaces: list[Any] = []
        # Default max_concurrency path (no argument).
        reg = factories_mod.build_crypto_migration_registry(
            NS,
            surfaces=surfaces,
            suites={WHOLE},
            key=key,
            guards=(),
            trust_guards=True,
        )
        assert NS.key(CryptoMigrationKernelOp.STATUS) in reg.freeze().catalog()
        with pytest.raises(CoreException) as bad_conc:
            factories_mod.build_crypto_migration_registry(
                NS,
                surfaces=surfaces,
                suites={WHOLE},
                key=key,
                guards=(),
                trust_guards=True,
                max_concurrency=0,
            )
        assert bad_conc.value.kind is ExceptionKind.CONFIGURATION
        monkeypatch.setattr(factories_mod, "DEFAULT_MAX_CONCURRENCY", None)
        with pytest.raises(CoreException) as unpinned:
            factories_mod.build_crypto_migration_registry(
                NS,
                surfaces=surfaces,
                suites={WHOLE},
                key=key,
                guards=(),
                trust_guards=True,
            )
        assert unpinned.value.code == "crypto_migration.max_concurrency_unpinned"
        monkeypatch.setattr(factories_mod, "DEFAULT_MAX_CONCURRENCY", 4)

        old_people = _old_store(state)
        await _seed(old_people, 1)
        op_registry = _registry(
            [_doc_surface(_new_store(state))], guards=(), trust_guards=True
        ).freeze()
        ctx = _ctx(state)
        from forze.application.execution.operations import run_operation

        with pytest.raises(CoreException) as missing_status:
            await run_operation(
                op_registry,
                NS.key(CryptoMigrationKernelOp.STATUS),
                CryptoMigrationStatusRequestDTO(migration_id="none"),
                ctx,
            )
        assert missing_status.value.kind is ExceptionKind.NOT_FOUND
        with pytest.raises(CoreException) as empty_verify:
            await run_operation(
                op_registry,
                NS.key(CryptoMigrationKernelOp.VERIFY),
                CryptoMigrationVerifyRequestDTO(surfaces=[]),
                ctx,
            )
        assert empty_verify.value.code == "crypto_migration.no_surfaces"

    @pytest.mark.parametrize(
        ("module_name", "cls_name", "required"),
        [
            (
                "forze_kms.aws.adapters.tenant_provisioner",
                "AwsKmsTenantProvisioner",
                {"client": MagicMock(), "directory": MagicMock()},
            ),
            (
                "forze_kms.gcp.adapters.tenant_provisioner",
                "GcpKmsTenantProvisioner",
                {"client": MagicMock(), "directory": MagicMock()},
            ),
            (
                "forze_kms.yc.adapters.tenant_provisioner",
                "YcKmsTenantProvisioner",
                {"client": MagicMock(), "directory": MagicMock()},
            ),
        ],
    )
    def test_kms_provisioners_reject_a_non_callable_proof(
        self, module_name: str, cls_name: str, required: dict[str, Any]
    ) -> None:
        import importlib

        module = importlib.import_module(module_name)
        cls = getattr(module, cls_name)
        with pytest.raises(CoreException) as caught:
            cls(**required, retirement_proof="not-callable")
        assert caught.value.code == "core.crypto.retirement_proof_invalid"

    def test_vault_provisioner_rejects_a_non_callable_proof(self) -> None:
        from unittest.mock import MagicMock as _MM

        from forze_vault.adapters.tenant_provisioner import (
            VaultTransitTenantProvisioner,
        )

        with pytest.raises(CoreException) as caught:
            VaultTransitTenantProvisioner(
                client=_MM(), directory=_MM(), retirement_proof="not-callable"
            )
        assert caught.value.code == "core.crypto.retirement_proof_invalid"


# ....................... #
# Round 8: active run status, conditional failure patch, proof claim


class TestRound8Branches:
    @pytest.mark.parametrize("status", [DurableRunStatus.PENDING, DurableRunStatus.RUNNING])
    async def test_start_keeps_active_run_status_without_failing_record(
        self, monkeypatch: pytest.MonkeyPatch, status: DurableRunStatus
    ) -> None:
        state = MockState()
        old_people = _old_store(state)
        await _seed(old_people, 1)
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)])
        driver.register(durable_registry)
        ctx = _ctx(state, durable=durable_deps)

        async def active_run(self: Any, *a: Any, **kw: Any) -> Any:
            return SimpleNamespace(status=status, run_id="active-run", error=None)

        monkeypatch.setattr(DurableFunctionRunner, "run_now", active_run)
        result = await driver.start(
            ctx, CryptoMigrationStartRequestDTO(migration_id=f"active-{status.value}")
        )
        assert result.status == "running"
        row = await _store(ctx).find_migration(f"active-{status.value}")
        assert row is not None and row.status == "running"

    async def test_failure_patch_cannot_overwrite_concurrent_completion(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        state = MockState()
        old_people = _old_store(state)
        await _seed(old_people, 1)
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)])
        driver.register(durable_registry)
        ctx = _ctx(state, durable=durable_deps)
        store = _store(ctx)

        async def failing_run(self: Any, *a: Any, **kw: Any) -> Any:
            raise exc.infrastructure("durable run failed")

        injected = False
        real_patch = MigrationRecordStore.patch

        async def racing_patch(
            self: MigrationRecordStore, row: Any, patch: dict[str, Any], **kw: Any
        ) -> Any:
            nonlocal injected
            if not injected and patch.get("status") == "failed":
                injected = True
                fresh = await self.find_migration(row.migration_id)
                assert fresh is not None
                await real_patch(
                    self,
                    fresh,
                    {"status": "completed", "updated_at": datetime.now(UTC)},
                    attempts=1,
                )
            return await real_patch(self, row, patch, **kw)

        monkeypatch.setattr(DurableFunctionRunner, "run_now", failing_run)
        monkeypatch.setattr(MigrationRecordStore, "patch", racing_patch)
        result = await driver.start(
            ctx, CryptoMigrationStartRequestDTO(migration_id="race-complete")
        )
        assert result.status == "completed"
        row = await store.find_migration("race-complete")
        assert row is not None and row.status == "completed"

    async def test_two_concurrent_proof_callers_claim_only_once(self) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        proof = build_retirement_proof(store)
        await proof(KeyRef(key_id="race-key"), provider_created_at=_LEGACY_EVIDENCE)
        row = await store.find_retirement("race-key")
        assert row is not None
        await store.patch(
            row,
            {
                "live_verified": True,
                "restore_verified": True,
                "retention_approved": True,
                "retained_backups": ["b1"],
                "accounted_backups": ["b1"],
                "open_no_path_exceptions": [],
                "operator_action_at": datetime(2026, 1, 1, tzinfo=UTC),
                "updated_at": datetime.now(UTC),
            },
        )
        results = await asyncio.gather(
            proof(KeyRef(key_id="race-key"), provider_created_at=_LEGACY_EVIDENCE),
            proof(KeyRef(key_id="race-key"), provider_created_at=_LEGACY_EVIDENCE),
        )
        assert sorted(results) == [False, True]
        after = await store.find_retirement("race-key")
        assert after is not None
        assert after.claimed is True
        assert after.consumed is False

    async def test_compromise_restart_cannot_downgrade_to_rotation(self) -> None:
        state = MockState()
        old_people = _old_store(state)
        await _seed(old_people, 1)
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)], compromised_key=OLD)
        driver.register(durable_registry)
        ctx = _ctx(state, durable=durable_deps)
        store = _store(ctx)
        await store.create_migration(
            CryptoMigrationRecordCreate(
                kind="migration",
                migration_id="comp-failed",
                status="failed",
                reason="compromise",
                surfaces=[{"name": "people", "surface_class": "rewrite"}],
                updated_at=datetime.now(UTC),
            )
        )
        with pytest.raises(CoreException) as caught:
            await driver.start(ctx, CryptoMigrationStartRequestDTO(migration_id="comp-failed"))
        assert caught.value.code == "crypto_migration.reason_mismatch"


# ....................... #
# Round 9: stale retirement claim recovery and pending recording


class TestRound9ClaimRecovery:
    @staticmethod
    async def _approved_store() -> tuple[MigrationRecordStore, Any, str]:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        proof = build_retirement_proof(store)
        key_id = "recover-key"
        await store.create_retirement(key_id, pending=False)
        row = await store.find_retirement(key_id)
        assert row is not None
        await store.patch(
            row,
            {
                "live_verified": True,
                "restore_verified": True,
                "retention_approved": True,
                "retained_backups": ["b1"],
                "accounted_backups": ["b1"],
                "open_no_path_exceptions": [],
                "operator_action_at": datetime(2026, 1, 1, tzinfo=UTC),
                "updated_at": datetime.now(UTC),
            },
        )
        return store, proof, key_id

    async def test_stale_claim_is_reclaimed_after_crash(self) -> None:
        store, proof, key_id = await self._approved_store()
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement(key_id)
        assert row is not None and row.claimed is True and row.consumed is False
        stale = datetime.now(UTC) - timedelta(hours=1)
        await store.patch(row, {"updated_at": stale})
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        await commit_retirement_proof(proof, KeyRef(key_id=key_id))
        consumed = await store.find_retirement(key_id)
        assert consumed is not None and consumed.consumed is True

    async def test_stale_claim_that_cannot_consume_records_pending(self) -> None:
        store, proof, key_id = await self._approved_store()
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement(key_id)
        assert row is not None
        await store.patch(
            row,
            {
                "restore_verified": False,
                "updated_at": datetime.now(UTC) - timedelta(hours=1),
            },
        )
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is False
        failed = await store.find_retirement(key_id)
        assert failed is not None
        assert failed.pending_retirement is True
        assert failed.consumed is False

    async def test_fresh_non_consuming_proof_records_pending(self) -> None:
        store, proof, key_id = await self._approved_store()
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is False
        row = await store.find_retirement(key_id)
        assert row is not None
        assert row.claimed is True and row.consumed is False
        assert row.pending_retirement is True
        await commit_retirement_proof(proof, KeyRef(key_id=key_id))
        consumed = await store.find_retirement(key_id)
        assert consumed is not None and consumed.consumed is True

    @pytest.mark.parametrize("operation", ["commit", "release"])
    async def test_failed_commit_or_release_claim_is_recoverable(self, operation: str) -> None:
        store, proof, key_id = await self._approved_store()
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        real_command = store.command

        class _FailingUpdate:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.infrastructure("update failed")

        failing = MigrationRecordStore(query=store.query, command=_FailingUpdate())
        token = (await store.find_retirement(key_id)).claim_token
        assert token is not None
        with pytest.raises(CoreException):
            if operation == "commit":
                await failing.commit_retirement(key_id, claim_token=token)
            else:
                await failing.release_retirement(key_id, claim_token=token)
        row = await store.find_retirement(key_id)
        assert row is not None and row.claimed is True and row.consumed is False
        await store.patch(row, {"updated_at": datetime.now(UTC) - timedelta(hours=1)})
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        await commit_retirement_proof(proof, KeyRef(key_id=key_id))
        consumed = await store.find_retirement(key_id)
        assert consumed is not None and consumed.consumed is True


# ....................... #
# Round 10: token-verified claim commit/release and consumed pending semantics


class TestRound10ClaimFencing:
    @staticmethod
    async def _stale_reclaimed() -> tuple[MigrationRecordStore, Any, Any, str]:
        store, _proof, key_id = await TestRound9ClaimRecovery._approved_store()
        proof_a = build_retirement_proof(store)
        proof_b = build_retirement_proof(store)
        assert await proof_a(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement(key_id)
        assert row is not None
        await store.patch(row, {"updated_at": datetime.now(UTC) - timedelta(hours=1)})
        assert await proof_b(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        return store, proof_a, proof_b, key_id

    async def test_stale_release_cannot_clear_the_current_claim(self) -> None:
        store, proof_a, _proof_b, key_id = await self._stale_reclaimed()
        await release_retirement_proof(proof_a, KeyRef(key_id=key_id))
        row = await store.find_retirement(key_id)
        assert row is not None
        assert row.claimed is True
        assert row.claim_token is not None
        assert row.consumed is False
        assert await build_retirement_proof(store)(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is False

    async def test_stale_commit_cannot_consume_the_current_claim(self) -> None:
        store, proof_a, proof_b, key_id = await self._stale_reclaimed()
        await commit_retirement_proof(proof_a, KeyRef(key_id=key_id))
        row = await store.find_retirement(key_id)
        assert row is not None
        assert row.claimed is True
        assert row.consumed is False
        await commit_retirement_proof(proof_b, KeyRef(key_id=key_id))
        consumed = await store.find_retirement(key_id)
        assert consumed is not None and consumed.consumed is True

    async def test_reclaim_during_commit_keeps_the_new_claim(self) -> None:
        store, _proof, key_id = await TestRound9ClaimRecovery._approved_store()
        proof_a = build_retirement_proof(store)
        assert await proof_a(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement(key_id)
        assert row is not None
        await store.patch(row, {"updated_at": datetime.now(UTC) - timedelta(hours=1)})

        real_command = store.command
        injected = False

        class _ReclaimDuringCommit:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, row_id: Any, rev: int, payload: Any, **kw: Any) -> Any:
                nonlocal injected
                if (
                    not injected
                    and getattr(payload, "consumed", None) is True
                    and getattr(payload, "claimed", None) is False
                ):
                    injected = True
                    fresh = await store.find_retirement(key_id)
                    assert fresh is not None
                    await real_command.update(
                        fresh.id,
                        fresh.rev,
                        CryptoMigrationRecordUpdate(
                            claimed=True,
                            claim_token="token-b",
                            updated_at=datetime.now(UTC),
                        ),
                        merge=False,
                    )
                return await real_command.update(row_id, rev, payload, **kw)

        store.command = _ReclaimDuringCommit()
        try:
            await commit_retirement_proof(proof_a, KeyRef(key_id=key_id))
        finally:
            store.command = real_command
        row = await store.find_retirement(key_id)
        assert row is not None
        assert row.claimed is True
        assert row.claim_token == "token-b"
        assert row.consumed is False
        assert injected is True

    async def test_consumed_record_proof_does_not_record_pending(self) -> None:
        store, _proof, key_id = await TestRound9ClaimRecovery._approved_store()
        proof = build_retirement_proof(store)
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        await commit_retirement_proof(proof, KeyRef(key_id=key_id))
        consumed = await store.find_retirement(key_id)
        assert consumed is not None and consumed.consumed is True
        assert consumed.pending_retirement is False
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is False
        row = await store.find_retirement(key_id)
        assert row is not None
        assert row.consumed is True
        assert row.pending_retirement is False


# ....................... #
# Round 11: record claim/commit/release error paths


class TestRound11RecordErrors:
    async def test_pending_retirement_non_conflict_and_cas_exhaustion(self) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        await store.create_retirement("pending-err", pending=False)
        real_command = store.command

        class _InfraUpdate:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.infrastructure("down")

        failing = MigrationRecordStore(query=store.query, command=_InfraUpdate())
        with pytest.raises(CoreException) as infra:
            await failing.record_pending_retirement("pending-err")
        assert infra.value.kind is ExceptionKind.INFRASTRUCTURE

        class _ConflictUpdate:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.concurrency("race", code="revision_mismatch")

        racing = MigrationRecordStore(query=store.query, command=_ConflictUpdate())
        with pytest.raises(CoreException) as stalled:
            await racing.record_pending_retirement("pending-err")
        assert stalled.value.code == "crypto_migration.pending_retirement_stalled"

    async def test_claim_conflict_retry_non_conflict_lost_and_exhaustion(self) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        await store.create_retirement("claim-err", pending=False)
        row = await store.find_retirement("claim-err")
        assert row is not None
        await store.patch(
            row,
            {
                "live_verified": True,
                "restore_verified": True,
                "retention_approved": True,
                "retained_backups": ["b1"],
                "accounted_backups": ["b1"],
                "open_no_path_exceptions": [],
                "operator_action_at": datetime(2026, 1, 1, tzinfo=UTC),
                "updated_at": datetime.now(UTC),
            },
        )
        real_command = store.command

        class _ConflictOnce:
            def __init__(self) -> None:
                self.failed = False

            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                if not self.failed:
                    self.failed = True
                    raise exc.concurrency("race", code="revision_mismatch")
                return await real_command.update(*a, **kw)

        retried = MigrationRecordStore(query=store.query, command=_ConflictOnce())
        assert await build_retirement_proof(retried)(KeyRef(key_id="claim-err"), provider_created_at=_LEGACY_EVIDENCE) is True

        # Reset claim state to a fresh approved row for the remaining cases.
        state2 = MockState()
        ctx2 = _ctx(state2)
        store2 = _store(ctx2)
        await store2.create_retirement("claim-err2", pending=False)
        row2 = await store2.find_retirement("claim-err2")
        assert row2 is not None
        await store2.patch(
            row2,
            {
                "live_verified": True,
                "restore_verified": True,
                "retention_approved": True,
                "retained_backups": ["b1"],
                "accounted_backups": ["b1"],
                "open_no_path_exceptions": [],
                "operator_action_at": datetime(2026, 1, 1, tzinfo=UTC),
                "updated_at": datetime.now(UTC),
            },
        )
        real2 = store2.command

        class _InfraUpdate:
            def __getattr__(self, name: str) -> Any:
                return getattr(real2, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.infrastructure("down")

        failing = MigrationRecordStore(query=store2.query, command=_InfraUpdate())
        with pytest.raises(CoreException) as non_conflict:
            await build_retirement_proof(failing)(KeyRef(key_id="claim-err2"), provider_created_at=_LEGACY_EVIDENCE)
        assert non_conflict.value.kind is ExceptionKind.INFRASTRUCTURE

        class _LostClaim:
            def __getattr__(self, name: str) -> Any:
                return getattr(real2, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                return SimpleNamespace(claim_token="other-token")

        lost = MigrationRecordStore(query=store2.query, command=_LostClaim())
        assert await build_retirement_proof(lost)(KeyRef(key_id="claim-err2"), provider_created_at=_LEGACY_EVIDENCE) is False

        class _AlwaysConflict:
            def __getattr__(self, name: str) -> Any:
                return getattr(real2, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.concurrency("race", code="revision_mismatch")

        stalled = MigrationRecordStore(query=store2.query, command=_AlwaysConflict())
        with pytest.raises(CoreException) as exhausted:
            await build_retirement_proof(stalled)(KeyRef(key_id="claim-err2"), provider_created_at=_LEGACY_EVIDENCE)
        assert exhausted.value.code == "crypto_migration.proof_claim_stalled"

    async def test_renew_commit_release_error_paths(self) -> None:
        state = MockState()
        ctx = _ctx(state)
        store = _store(ctx)
        key_id = "lifecycle-err"
        await store.create_retirement(key_id, pending=False)
        row = await store.find_retirement(key_id)
        assert row is not None
        await store.patch(
            row,
            {
                "live_verified": True,
                "restore_verified": True,
                "retention_approved": True,
                "retained_backups": ["b1"],
                "accounted_backups": ["b1"],
                "open_no_path_exceptions": [],
                "operator_action_at": datetime(2026, 1, 1, tzinfo=UTC),
                "updated_at": datetime.now(UTC),
            },
        )
        proof = build_retirement_proof(store)
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        claimed = await store.find_retirement(key_id)
        assert claimed is not None and claimed.claim_token is not None
        token = claimed.claim_token

        assert await store.renew_retirement(key_id) is False
        assert await store.renew_retirement("missing", claim_token=token) is False
        assert await store.renew_retirement(key_id, claim_token="wrong") is False
        assert await store.commit_retirement(key_id) is False
        assert await store.commit_retirement("missing", claim_token=token) is False
        assert await store.release_retirement(key_id) is False
        assert await store.release_retirement("missing", claim_token=token) is False

        real_command = store.command

        class _ConflictOnce:
            def __init__(self) -> None:
                self.failed = False

            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                if not self.failed:
                    self.failed = True
                    raise exc.concurrency("race", code="revision_mismatch")
                return await real_command.update(*a, **kw)

        retried = MigrationRecordStore(query=store.query, command=_ConflictOnce())
        assert await retried.renew_retirement(key_id, claim_token=token) is True

        class _InfraUpdate:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.infrastructure("down")

        failing = MigrationRecordStore(query=store.query, command=_InfraUpdate())
        with pytest.raises(CoreException):
            await failing.renew_retirement(key_id, claim_token=token)

        class _AlwaysConflict:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.concurrency("race", code="revision_mismatch")

        stalled = MigrationRecordStore(query=store.query, command=_AlwaysConflict())
        with pytest.raises(CoreException) as renew_stalled:
            await stalled.renew_retirement(key_id, claim_token=token)
        assert renew_stalled.value.code == "crypto_migration.retirement_renew_stalled"
        with pytest.raises(CoreException) as commit_stalled:
            await stalled.commit_retirement(key_id, claim_token=token)
        assert commit_stalled.value.code == "crypto_migration.retirement_commit_stalled"
        with pytest.raises(CoreException) as release_stalled:
            await stalled.release_retirement(key_id, claim_token=token)
        assert release_stalled.value.code == "crypto_migration.retirement_release_stalled"


# ....................... #
# Round 13: started-operation fence and claim-only crash recovery


class TestRound13StartedFence:
    async def test_started_stale_claim_refuses_reclaim_and_records_pending(self) -> None:
        store, proof, key_id = await TestRound9ClaimRecovery._approved_store()
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement(key_id)
        assert row is not None and row.claim_token is not None
        assert await store.begin_retirement(key_id, row.claim_token) is True
        started = await store.find_retirement(key_id)
        assert started is not None and started.operation_started is True
        await store.patch(started, {"updated_at": datetime.now(UTC) - timedelta(hours=1)})
        assert await build_retirement_proof(store)(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is False
        refused = await store.find_retirement(key_id)
        assert refused is not None
        assert refused.claimed is True
        assert refused.consumed is False
        assert refused.pending_retirement is True

    async def test_claim_only_crash_still_auto_reclaims_after_lease(self) -> None:
        store, proof, key_id = await TestRound9ClaimRecovery._approved_store()
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement(key_id)
        assert row is not None
        assert row.operation_started is False
        await store.patch(row, {"updated_at": datetime.now(UTC) - timedelta(hours=1)})
        assert await build_retirement_proof(store)(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        reclaimed = await store.find_retirement(key_id)
        assert reclaimed is not None and reclaimed.claimed is True
        assert reclaimed.pending_retirement is False

    async def test_release_and_commit_clear_the_started_marker(self) -> None:
        store, proof, key_id = await TestRound9ClaimRecovery._approved_store()
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement(key_id)
        assert row is not None and row.claim_token is not None
        assert await store.begin_retirement(key_id, row.claim_token) is True
        await release_retirement_proof(proof, KeyRef(key_id=key_id))
        released = await store.find_retirement(key_id)
        assert released is not None
        assert released.claimed is False
        assert released.operation_started is False
        assert released.pending_retirement is True
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement(key_id)
        assert row is not None and row.claim_token is not None
        assert await store.begin_retirement(key_id, row.claim_token) is True
        await commit_retirement_proof(proof, KeyRef(key_id=key_id))
        consumed = await store.find_retirement(key_id)
        assert consumed is not None
        assert consumed.consumed is True
        assert consumed.operation_started is False


# ....................... #
# Round 14: retirement operation begin failures


class TestRound14OperationBegin:
    @pytest.mark.parametrize("mode", ["raises", "inactive"])
    async def test_begin_failure_does_not_run_the_provider_operation(self, mode: str) -> None:
        from forze.application.contracts.crypto import run_retirement_operation

        class _Proof:
            def __init__(self) -> None:
                self.released = 0

            async def begin(self, key_ref: KeyRef) -> bool:
                if mode == "raises":
                    raise RuntimeError("store down")
                return False

            async def release(self, key_ref: KeyRef) -> None:
                self.released += 1

        proof = _Proof()
        ran = False

        async def operation() -> None:
            nonlocal ran
            ran = True

        with pytest.raises(RuntimeError):
            await run_retirement_operation(proof, KeyRef(key_id="k"), operation)
        assert ran is False
        assert proof.released == 1


# ....................... #
# Round 15: begin_retirement branches, heartbeat branches, driver guards


class TestRound15Branches:
    async def test_begin_retirement_token_and_state_branches(self) -> None:
        store, proof, key_id = await TestRound9ClaimRecovery._approved_store()
        assert await store.begin_retirement(key_id) is False
        assert await store.begin_retirement("missing-begin", claim_token="tok") is False
        assert await store.begin_retirement(key_id, claim_token="tok") is False
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement(key_id)
        assert row is not None and row.claim_token is not None
        token = row.claim_token
        assert await store.begin_retirement(key_id, claim_token="wrong") is False
        assert await store.begin_retirement(key_id, claim_token=token) is True
        assert await store.begin_retirement(key_id, claim_token=token) is True

    async def test_begin_retirement_error_paths(self) -> None:
        store, proof, key_id = await TestRound9ClaimRecovery._approved_store()
        assert await proof(KeyRef(key_id=key_id), provider_created_at=_LEGACY_EVIDENCE) is True
        row = await store.find_retirement(key_id)
        assert row is not None and row.claim_token is not None
        token = row.claim_token
        real_command = store.command

        class _Infra:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.infrastructure("down")

        failing = MigrationRecordStore(query=store.query, command=_Infra())
        with pytest.raises(CoreException) as infra:
            await failing.begin_retirement(key_id, claim_token=token)
        assert infra.value.kind is ExceptionKind.INFRASTRUCTURE

        class _Conflict:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_command, name)

            async def update(self, *a: Any, **kw: Any) -> Any:
                raise exc.concurrency("race", code="revision_mismatch")

        racing = MigrationRecordStore(query=store.query, command=_Conflict())
        with pytest.raises(CoreException) as stalled:
            await racing.begin_retirement(key_id, claim_token=token)
        assert stalled.value.code == "crypto_migration.retirement_begin_stalled"

    async def test_forget_without_a_token_hits_the_empty_branch(self) -> None:
        _store, proof, key_id = await TestRound9ClaimRecovery._approved_store()
        await commit_retirement_proof(proof, KeyRef(key_id=key_id))

    async def test_cancelled_task_with_a_bare_proof_records_nothing(self) -> None:
        from forze.application.contracts.crypto import run_retirement_operation

        class _BareProof:
            pass

        async def operation() -> None:
            raise asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_retirement_operation(
                _BareProof(),  # type: ignore[arg-type]
                KeyRef(key_id="k"),
                operation,
            )

    async def test_heartbeat_stops_when_renew_reports_the_claim_is_gone(self) -> None:
        from forze.application.contracts.crypto import run_retirement_operation

        class _Proof:
            def __init__(self) -> None:
                self.renew_calls = 0
                self.defer_calls = 0
                self.commit_calls = 0
                self.release_calls = 0

            async def begin(self, key_ref: KeyRef) -> bool:
                return True

            @property
            def renew_interval(self) -> timedelta:
                return timedelta(seconds=0.005)

            async def renew(self, key_ref: KeyRef) -> bool:
                self.renew_calls += 1
                return False

            async def defer(self, key_ref: KeyRef) -> None:
                self.defer_calls += 1

            async def commit(self, key_ref: KeyRef) -> None:
                self.commit_calls += 1

            async def release(self, key_ref: KeyRef) -> None:
                self.release_calls += 1

        proof = _Proof()
        gate = asyncio.Event()

        async def operation() -> None:
            await gate.wait()

        task = asyncio.create_task(
            run_retirement_operation(proof, KeyRef(key_id="k"), operation)  # type: ignore[arg-type]
        )
        await asyncio.sleep(0.03)
        gate.set()
        await task
        assert proof.renew_calls >= 1
        assert proof.commit_calls == 1

    async def test_stubborn_heartbeat_is_detached_after_bounded_shutdown(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from contextlib import suppress

        import forze.application.contracts.crypto.retirement as retirement_mod
        from forze.application.contracts.crypto import run_retirement_operation

        monkeypatch.setattr(retirement_mod, "_OPERATION_CANCEL_GRACE", 0.05)
        monkeypatch.setattr(retirement_mod, "_HEARTBEAT_SHUTDOWN_GRACE", 0.05)

        class _Proof:
            def __init__(self) -> None:
                self.defer_calls = 0
                self.first = True

            async def begin(self, key_ref: KeyRef) -> bool:
                return True

            @property
            def renew_interval(self) -> timedelta:
                return timedelta(seconds=0.005)

            async def renew(self, key_ref: KeyRef) -> bool:
                if self.first:
                    self.first = False
                    try:
                        await asyncio.sleep(10)
                    except asyncio.CancelledError:
                        await asyncio.sleep(0.15)
                return True

            async def defer(self, key_ref: KeyRef) -> None:
                self.defer_calls += 1

            async def commit(self, key_ref: KeyRef) -> None:
                pass

            async def release(self, key_ref: KeyRef) -> None:
                pass

        proof = _Proof()
        started = asyncio.Event()
        gate = asyncio.Event()

        async def operation() -> None:
            started.set()
            await gate.wait()

        task = asyncio.create_task(
            run_retirement_operation(proof, KeyRef(key_id="k"), operation)  # type: ignore[arg-type]
        )
        await started.wait()
        await asyncio.sleep(0.02)
        task.cancel()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1.0)
        gate.set()
        await asyncio.sleep(0.25)
        assert proof.defer_calls >= 1

    async def test_start_reports_a_cancelled_durable_run_without_an_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        state = MockState()
        old_people = _old_store(state)
        await _seed(old_people, 1)
        new_people = _new_store(state)
        durable_registry, _runner, durable_deps = _durable_stack()
        driver = _driver([_doc_surface(new_people)])
        driver.register(durable_registry)
        ctx = _ctx(state, durable=durable_deps)

        async def cancelled_run(self: Any, *a: Any, **kw: Any) -> Any:
            from forze.application.contracts.durable.function import DurableRunStatus

            return SimpleNamespace(
                status=DurableRunStatus.CANCELLED, run_id="cancelled-run", error=None
            )

        monkeypatch.setattr(DurableFunctionRunner, "run_now", cancelled_run)
        result = await driver.start(
            ctx, CryptoMigrationStartRequestDTO(migration_id="cancelled-start")
        )
        assert result.status == "failed"
        assert result.error == "Durable migration run cancelled"

    async def test_safe_fail_accepts_no_reporter(self) -> None:
        await CryptoMigrationDriver._safe_fail(None, "boom")
