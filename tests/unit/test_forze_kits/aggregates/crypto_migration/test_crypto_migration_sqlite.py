"""Crypto migration kit over a real sealed SQLite store."""

from __future__ import annotations

import sqlite3
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import attrs
import pytest

from forze.application.contracts.counter import CounterSpec
from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.crypto.deps import KeyringDepKey
from forze.application.contracts.document import DocumentSpec, DocumentWriteTypes
from forze.application.contracts.resilience import BackoffStrategy, RetryStrategy
from forze.application.execution import CryptoDepsModule
from forze.base.exceptions import CoreException, ExceptionKind
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from forze.testing import context_from_deps
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationDriver,
    CryptoMigrationPlanDTO,
    CryptoMigrationPlanRequestDTO,
    CryptoMigrationRecordCreate,
    CryptoMigrationStartRequestDTO,
    CryptoMigrationVerifyRequestDTO,
    MigrationRecordStore,
    SqliteSurface,
    SurfaceClass,
    crypto_migration_record_spec,
)
from forze_kms.local import LockableKeyManagement
from forze_mock import MockDepsModule, MockState
from forze_sqlite import (
    SqliteClient,
    SqliteDepsModule,
    SqliteStoreAdmin,
    reseal_sqlite_store,
)
from forze_sqlite.execution.deps.module import counters_file, documents_file
from forze_sqlite.kernel.sealed import id_ref
from tests.support.crypto_migration_conformance import WHOLE

# ----------------------- #

K1 = bytes(range(32))
K2 = bytes(range(2, 34))
OLD = KeyRef(key_id="k1")
NEW = KeyRef(key_id="k2")
RECORD_SPEC = crypto_migration_record_spec()
SQLITE_STORE_FINGERPRINT_PIN = (
    "sha256-c1:14c0ded4e76bb36fd7d8edcb115f348b4978cd15230f64726053a03868452974"
)


@attrs.define(slots=True)
class _AdminWithNestedAttrs:
    value: Any


@attrs.define(slots=True)
class _NestedAttrsA:
    x: int = 1


@attrs.define(slots=True)
class _NestedAttrsB:
    x: int = 1


class _DictAdmin(dict):
    pass


class _BaseSlotsAdmin:
    __slots__ = ("store",)

    def __init__(self, store: str) -> None:
        self.store = store


class _InheritedSlotsAdmin(_BaseSlotsAdmin):
    __slots__ = ()


class _LockHandleAdmin:
    __slots__ = ("lock", "store")

    def __init__(self, store: str) -> None:
        self.lock = threading.Lock()
        self.store = store


class _HookedLockHandleAdmin(_LockHandleAdmin):
    @property
    def crypto_migration_target_identity(self) -> dict[str, str]:
        return {"store": self.store}


def _admin_fingerprint(admin: Any, *, name: str = "store") -> str:
    return _driver([SqliteSurface(name=name, admin=admin)])._target_fingerprint()


class ThingCreate(CreateDocumentCmd):
    login: str
    note: str | None = None


class Thing(Document):
    login: str
    note: str | None = None


class ThingRead(ReadDocument):
    login: str
    note: str | None = None


class ThingUpdate(BaseDTO):
    login: str | None = None
    note: str | None = None


DOC_SPEC = DocumentSpec(
    name="things",
    read=ThingRead,
    write=DocumentWriteTypes(domain=Thing, create_cmd=ThingCreate, update_cmd=ThingUpdate),
)
COUNTER_SPEC = CounterSpec(name="lockout")


class _Harness:
    def __init__(
        self, directory: Path, *, master: dict[str, bytes], key_id: str, previous: str | None
    ) -> None:
        self.client = SqliteClient(directory=directory)
        self.kms = LockableKeyManagement()
        self.kms.unlock(dict(master))
        self.state = MockState()
        self.ctx = context_from_deps(
            CryptoDepsModule(
                kms=self.kms,
                directory=StaticKeyDirectory(
                    key_ref=KeyRef(key_id=key_id),
                    previous_key_ref=None if previous is None else KeyRef(key_id=previous),
                ),
            )(),
            SqliteDepsModule(
                client=self.client,
                store="state",
                documents=frozenset({"things"}),
                counters=frozenset({"lockout"}),
                tx=frozenset({"sqlite"}),
            )(),
            MockDepsModule(state=self.state)(),
        )

    async def close(self) -> None:
        await self.client.close()


def _harness(
    directory: Path, *, master: dict[str, bytes], key_id: str, previous: str | None = None
) -> _Harness:
    return _Harness(directory, master=master, key_id=key_id, previous=previous)


def _driver(surfaces: list[Any]) -> CryptoMigrationDriver:
    return CryptoMigrationDriver(
        surfaces=tuple(surfaces),
        suites=frozenset({WHOLE}),
        key=NEW,
        record_spec=RECORD_SPEC,
        max_concurrency=1,
        retry=RetryStrategy(
            max_attempts=2,
            backoff=BackoffStrategy(
                base=timedelta(milliseconds=1),
                max=timedelta(milliseconds=2),
                jitter="none",
            ),
            retry_on=frozenset({ExceptionKind.THROTTLED}),
        ),
    )


def _store(ctx: Any) -> MigrationRecordStore:
    return MigrationRecordStore(
        query=ctx.document.query(RECORD_SPEC),
        command=ctx.document.command(RECORD_SPEC),
    )


async def _populate(harness: _Harness) -> list[Any]:
    command = harness.ctx.document.command(DOC_SPEC)
    created = [
        await command.create(ThingCreate(login=login, note=f"note-{login}"))
        for login in ("alice", "bob")
    ]
    await harness.ctx.counter(COUNTER_SPEC).incr(by=3, suffix="login")
    return created


async def _create_record(ctx: Any, migration_id: str, *, fingerprint: str | None = None) -> None:
    await _store(ctx).create_migration(
        CryptoMigrationRecordCreate(
            kind="migration",
            migration_id=migration_id,
            status="running",
            reason="rotation",
            target_suite=WHOLE,
            target_key_id=NEW.key_id,
            target_fingerprint=fingerprint,
            surfaces=[{"name": "store", "surface_class": "rewrite"}],
            updated_at=datetime.now(UTC),
        )
    )


# ....................... #


class _BoomAdmin:
    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"plan touched the SQLite admin through {name}")


async def test_plan_classifies_a_registered_sqlite_surface_without_touching_its_admin(
    tmp_path: Path,
) -> None:
    harness = _harness(tmp_path, master={"k2": K2}, key_id="k2")
    driver = _driver([SqliteSurface(name="store", admin=_BoomAdmin(), owner="platform")])

    plan: CryptoMigrationPlanDTO = await driver.plan(harness.ctx, CryptoMigrationPlanRequestDTO())

    surface = plan.surfaces[0]
    assert surface.surface_class == SurfaceClass.REWRITE.value
    assert surface.owner == "platform"
    assert surface.count is None
    assert SqliteSurface(name="store", admin=object()).surface_class is SurfaceClass.REWRITE
    await harness.close()


async def test_sqlite_surface_config_is_part_of_the_target_fingerprint(tmp_path: Path) -> None:
    base = _admin_fingerprint(SqliteStoreAdmin(store="state"))
    renamed = _admin_fingerprint(SqliteStoreAdmin(store="state"), name="other")
    owned = _driver(
        [
            SqliteSurface(
                name="store",
                admin=SqliteStoreAdmin(store="state"),
                owner="sre",
            )
        ]
    )._target_fingerprint()

    assert base != renamed
    assert base != owned
    assert base != _driver([])._target_fingerprint()


async def test_sqlite_store_identity_is_part_of_the_target_fingerprint(tmp_path: Path) -> None:
    harness = _harness(tmp_path, master={"k2": K2}, key_id="k2")
    store_a = _driver([SqliteSurface(name="store", admin=SqliteStoreAdmin(store="state"))])
    store_b = _driver([SqliteSurface(name="store", admin=SqliteStoreAdmin(store="other"))])

    assert store_a._target_fingerprint() != store_b._target_fingerprint()

    await _create_record(harness.ctx, "approved-a", fingerprint=store_a._target_fingerprint())

    with pytest.raises(CoreException) as execute_refused:
        await store_b.execute(harness.ctx, "approved-a")
    assert execute_refused.value.code == "crypto_migration.resume_target_mismatch"

    await _store(harness.ctx).mutate_migration(
        "approved-a", lambda row: {"status": "failed", "error": "boom"}
    )
    with pytest.raises(CoreException) as start_refused:
        await store_b.start(harness.ctx, CryptoMigrationStartRequestDTO(migration_id="approved-a"))
    assert start_refused.value.code == "crypto_migration.resume_target_mismatch"
    await harness.close()


async def test_sqlite_store_admin_fingerprint_stays_byte_identical() -> None:
    driver = _driver([SqliteSurface(name="store", admin=SqliteStoreAdmin(store="state"))])

    assert driver._target_fingerprint() == SQLITE_STORE_FINGERPRINT_PIN


async def test_sqlite_admin_identity_covers_declared_nested_state() -> None:
    assert _admin_fingerprint(_DictAdmin(store="state")) != _admin_fingerprint(
        _DictAdmin(store="other")
    )
    assert _admin_fingerprint(_InheritedSlotsAdmin("state")) != _admin_fingerprint(
        _InheritedSlotsAdmin("other")
    )
    assert _admin_fingerprint(_AdminWithNestedAttrs(value=_NestedAttrsA())) != _admin_fingerprint(
        _AdminWithNestedAttrs(value=_NestedAttrsB())
    )
    assert _admin_fingerprint({1: "a"}) != _admin_fingerprint({"1": "a"})


async def test_sqlite_admin_identity_refuses_unstable_or_ambiguous_state() -> None:
    with pytest.raises(CoreException) as duplicate:
        _admin_fingerprint({1: "a", "1": "b"})
    assert duplicate.value.code == "crypto_migration.admin_identity_unrenderable"

    for admin in (
        lambda: "state",
        None,
        object(),
        threading.Lock(),
        _LockHandleAdmin("state"),
    ):
        with pytest.raises(CoreException) as refused:
            _admin_fingerprint(admin)
        assert refused.value.code == "crypto_migration.admin_identity_unrenderable"
        assert "admin" in str(refused.value)
        assert "0x" not in str(refused.value)

    assert _admin_fingerprint(_HookedLockHandleAdmin("state")) != _admin_fingerprint(
        _HookedLockHandleAdmin("other")
    )
    assert _admin_fingerprint(_HookedLockHandleAdmin("state")) == _admin_fingerprint(
        _HookedLockHandleAdmin("state")
    )


# ....................... #


async def test_verify_proves_all_three_under_target_and_fails_under_the_old_key(
    tmp_path: Path,
) -> None:
    first = _harness(tmp_path, master={"k1": K1}, key_id="k1")
    await _populate(first)
    await first.close()

    overlap = _harness(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    driver = _driver([SqliteSurface(name="store", admin=SqliteStoreAdmin(store="state"))])
    before = await driver.verify(overlap.ctx, CryptoMigrationVerifyRequestDTO())

    assert not before.passed
    surface = before.surfaces[0]
    assert surface.verifier == "verify_sqlite"
    assert surface.passed is False
    # 2 document rows + 1 counter row + the 2 files' token keys.
    assert surface.off_target == 5

    assert (await reseal_sqlite_store(overlap.ctx, store="state")).unreadable == ()
    after = await driver.verify(overlap.ctx, CryptoMigrationVerifyRequestDTO())

    assert after.passed
    surface = after.surfaces[0]
    assert surface.verifier == "verify_sqlite"
    assert surface.failures == []
    assert surface.envelopes
    assert surface.off_target == 0
    await overlap.close()

    only_new = _harness(tmp_path, master={"k2": K2}, key_id="k2")
    reopened = await driver.verify(only_new.ctx, CryptoMigrationVerifyRequestDTO())
    assert reopened.passed
    await only_new.close()


# ....................... #


async def test_execute_reseals_both_files_and_honest_unreadable_rows(tmp_path: Path) -> None:
    first = _harness(tmp_path, master={"k1": K1}, key_id="k1")
    alice, _bob = await _populate(first)
    docs = documents_file(first.client, "state")
    token_key = await docs.ready(first.ctx.deps.provide(KeyringDepKey), first.kms)
    bad_ref = id_ref(token_key, "things", alice.id)
    await first.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        (blob,) = conn.execute("SELECT blob FROM documents WHERE ref = ?", (bad_ref,)).fetchone()
        conn.execute(
            "UPDATE documents SET blob = ? WHERE ref = ?",
            (blob[:-1] + bytes([blob[-1] ^ 1]), bad_ref),
        )

    overlap = _harness(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    driver = _driver([SqliteSurface(name="store", admin=SqliteStoreAdmin(store="state"))])
    await _create_record(overlap.ctx, "hostile", fingerprint=driver._target_fingerprint())
    await driver.execute(overlap.ctx, "hostile")

    row = await _store(overlap.ctx).find_migration("hostile")
    assert row is not None and row.status == "completed"
    state = row.surfaces[0]
    assert state.done is True
    assert state.rewritten == 2  # one good document + one counter row
    assert [(item.id, item.code) for item in state.unreadable_items] == [
        (bad_ref.hex(), state.unreadable_items[0].code)
    ]
    assert state.unreadable_items[0].code
    assert str(alice.id) not in row.model_dump_json()

    verdict = await driver.verify(overlap.ctx, CryptoMigrationVerifyRequestDTO())
    assert not verdict.passed
    surface = verdict.surfaces[0]
    assert surface.verifier == "verify_sqlite"
    assert "unreadable" in surface.failures
    assert [(item.id, item.code) for item in surface.unreadable_items] == [
        (bad_ref.hex(), state.unreadable_items[0].code)
    ]

    # Idempotent rerun: a completed migration does nothing and keeps its record.
    await driver.execute(overlap.ctx, "hostile")
    again = await _store(overlap.ctx).find_migration("hostile")
    assert again is not None and again.model_dump() == row.model_dump()
    await overlap.close()


async def test_partial_failure_between_the_two_files_leaves_the_surface_open_for_rerun(
    tmp_path: Path,
) -> None:
    first = _harness(tmp_path, master={"k1": K1}, key_id="k1")
    await _populate(first)
    await first.close()

    overlap = _harness(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    driver = _driver([SqliteSurface(name="store", admin=SqliteStoreAdmin(store="state"))])
    await _create_record(overlap.ctx, "partial", fingerprint=driver._target_fingerprint())

    lock_client = SqliteClient(directory=tmp_path)
    async with counters_file(lock_client, "state").transaction():
        with pytest.raises(CoreException) as failed:
            await driver.execute(overlap.ctx, "partial")

    assert failed.value.code == "sqlite_store_busy"
    await lock_client.close()
    row = await _store(overlap.ctx).find_migration("partial")
    assert row is not None and row.status == "failed"
    assert row.surfaces[0].done is False

    await driver.execute(overlap.ctx, "partial")
    row = await _store(overlap.ctx).find_migration("partial")
    assert row is not None and row.status == "completed"
    assert row.surfaces[0].done is True
    assert row.surfaces[0].rewritten == 3
    await overlap.close()

    only_new = _harness(tmp_path, master={"k2": K2}, key_id="k2")
    verdict = await driver.verify(only_new.ctx, CryptoMigrationVerifyRequestDTO())
    assert verdict.passed
    await only_new.close()


@attrs.define(slots=True)
class _NoneAdmin:
    store: str = "state"

    async def reseal(self, ctx: Any) -> Any:
        return None


async def test_execute_refuses_a_sqlite_admin_that_returns_no_report(tmp_path: Path) -> None:
    harness = _harness(tmp_path, master={"k2": K2}, key_id="k2")
    await _create_record(harness.ctx, "no-report")
    with pytest.raises(CoreException) as missing:
        await _driver([SqliteSurface(name="store", admin=_NoneAdmin())]).execute(
            harness.ctx, "no-report"
        )
    assert missing.value.code == "crypto_migration.sqlite_report_missing"
    await harness.close()
