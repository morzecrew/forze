"""Tests for the retirement-row rekey helper (#1257)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from forze.base.exceptions import CoreException, exc
from forze.testing import context_from_deps
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationRecord,
    CryptoMigrationRecordCreate,
    MigrationRecordStore,
    RekeyReport,
    crypto_migration_record_spec,
    rekey_retirement_rows,
)
from forze_mock import MockDepsModule, MockState


def _store() -> tuple[MigrationRecordStore, MockState]:
    state = MockState()
    ctx = context_from_deps(MockDepsModule(state=state)())
    spec = crypto_migration_record_spec()
    return (
        MigrationRecordStore(
            query=ctx.document.query(spec), command=ctx.document.command(spec)
        ),
        state,
    )


def _payload(key_id: str, key_instance: str | None, **overrides: Any) -> Any:
    base: dict[str, Any] = {
        "kind": "retirement",
        "key_id": key_id,
        "key_instance": key_instance,
        "status": "pending",
        "pending_retirement": False,
        "consumed": False,
        "claimed": False,
        "operation_started": False,
        "live_verified": False,
        "restore_verified": False,
        "retention_approved": False,
        "updated_at": datetime(2026, 1, 1, tzinfo=UTC),
    }
    base.update(overrides)
    return CryptoMigrationRecordCreate(**base)


async def _create(store: MigrationRecordStore, **kwargs: Any) -> CryptoMigrationRecord:
    return await store.command.create(_payload(**kwargs))


def _preserved(rows: list[CryptoMigrationRecord]) -> dict[str, dict[str, Any]]:
    return {
        str(row.id): row.model_dump(
            mode="json", exclude={"key_id", "rev", "last_update_at"}
        )
        for row in rows
    }


async def _all(store: MigrationRecordStore) -> list[CryptoMigrationRecord]:
    return await store.find_all_retirement_rows()


A = "fldr-1"
TARGET_A = f"yc:{A}:nameA"
TARGET_B = f"yc:{A}:nameB"
MAPPING = {"nameA": TARGET_A, "nameB": TARGET_B}


async def _full_fixture(store: MigrationRecordStore) -> None:
    approved = {
        "live_verified": True,
        "restore_verified": True,
        "retention_approved": True,
        "retained_backups": ["b1"],
        "accounted_backups": ["b1"],
        "operator_action_at": datetime(2026, 1, 1, tzinfo=UTC),
    }
    await _create(store, key_id="nameA", key_instance="yc:aa1", **approved)
    await _create(
        store,
        key_id="nameA",
        key_instance="yc:aa2",
        status="completed",
        consumed=True,
        **{**approved, "pending_retirement": False},
    )
    await _create(
        store,
        key_id="nameA",
        key_instance="yc:aa3",
        status="claimed",
        claimed=True,
        claim_token="tok-3",
        pending_retirement=True,
        **approved,
    )
    await _create(
        store,
        key_id="nameA",
        key_instance="yc:aa4",
        status="started",
        claimed=True,
        claim_token="tok-4",
        operation_started=True,
        pending_retirement=True,
        **approved,
    )
    await _create(
        store,
        key_id="nameB",
        key_instance="yc:bb1",
        pending_retirement=True,
        **approved,
    )
    await _create(
        store,
        key_id="nameB",
        key_instance=None,
        status="unbound",
        pending_retirement=True,
        **{**approved, "operator_action_at": datetime(2026, 1, 2, tzinfo=UTC)},
    )
    await _create(store, key_id="vault-only", key_instance="vault:abc")


async def test_rekey_dry_run_is_write_free_and_matches_apply() -> None:
    store, _ = _store()
    await _full_fixture(store)
    before = await _all(store)
    before_dump = {str(row.id): row.model_dump(mode="json") for row in before}
    before_preserved = _preserved(before)

    planned = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        allow_unbound=True,
        expected={"nameA": 4, "nameB": 2},
    )
    after_dry = await _all(store)
    assert {str(row.id): row.model_dump(mode="json") for row in after_dry} == before_dump
    assert planned.conflicts == ()
    assert planned.scanned == 7
    assert planned.matched == 6
    assert planned.rekeyed == 6
    assert planned.skipped == 0
    assert planned.per_source_key_id == {"nameA": 4, "nameB": 2}
    assert planned.per_target_key_id == {TARGET_A: 4, TARGET_B: 2}
    assert planned.checksum_before != planned.checksum_after
    assert planned.preserved_checksum_before == planned.preserved_checksum_after
    summary = planned.as_dict()
    assert summary["rekeyed"] == 6
    assert summary["conflicts"] == []
    assert "rekeyed" in str(planned)

    applied = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        dry_run=False,
        allow_unbound=True,
        expected={"nameA": 4, "nameB": 2},
    )
    assert applied == planned
    after = await _all(store)
    assert len(after) == len(before)
    assert {str(row.id) for row in after} == {str(row.id) for row in before}
    assert _preserved(after) == before_preserved
    by_id = {str(row.id): row for row in before}
    assert {str(row.id): row.key_id for row in after} == {
        row_id: MAPPING.get(row.key_id, row.key_id)
        for row_id, row in by_id.items()
    }

    assert {str(row.id) for row in await store.find_retirement_rows(TARGET_A)} == {
        str(row.id) for row in before if row.key_id == "nameA"
    }
    assert {str(row.id) for row in await store.find_retirement_rows(TARGET_B)} == {
        str(row.id) for row in before if row.key_id == "nameB"
    }
    assert await store.find_retirement_rows("nameA") == []
    assert await store.find_retirement_rows("nameB") == []
    untouched_vault = await store.find_retirement("vault-only", "vault:abc")
    assert untouched_vault is not None and untouched_vault.key_instance == "vault:abc"


async def test_rekey_conflicts_refuse_before_any_write() -> None:
    store, _ = _store()
    await _create(store, key_id="nameA", key_instance="yc:aa1")
    before = await _all(store)
    before_dump = {str(row.id): row.model_dump(mode="json") for row in before}

    async def assert_refused(**kwargs: Any) -> RekeyReport:
        report = await rekey_retirement_rows(store, dry_run=False, **kwargs)
        assert report.conflicts
        assert report.rekeyed == 0
        after = await _all(store)
        assert {str(row.id): row.model_dump(mode="json") for row in after} == before_dump
        return report

    report = await assert_refused(
        assignments=MAPPING, expected={"nameA": 2, "nameB": 0}
    )
    assert {item.reason for item in report.conflicts} == {"count_mismatch"}
    assert report.as_dict()["conflicts"][0]["reason"] == "count_mismatch"  # type: ignore[index]

    report = await assert_refused(
        assignments={"nameA": TARGET_A, "nameB": TARGET_A}
    )
    assert {item.reason for item in report.conflicts} == {"duplicate_mapping"}

    report = await assert_refused(assignments={"nameA": "nameA"})
    assert {item.reason for item in report.conflicts} == {"identity_mapping"}

    report = await assert_refused(assignments={"": TARGET_A})
    assert "invalid_assignment" in {item.reason for item in report.conflicts}

    report = await assert_refused(
        assignments=MAPPING, row_assignments={str(uuid4()): TARGET_A}
    )
    assert "unknown_row" in {item.reason for item in report.conflicts}

    report = await assert_refused(
        assignments=MAPPING, row_assignments={str(before[0].id): before[0].key_id}
    )
    assert "identity_mapping" in {item.reason for item in report.conflicts}


async def test_rekey_conflicts_on_target_collision_provider_instance_and_other_folder() -> None:
    store, _ = _store()
    await _create(store, key_id="nameA", key_instance="yc:aa1", pending_retirement=True)
    await _create(store, key_id=TARGET_A, key_instance="yc:aa1")
    report = await rekey_retirement_rows(
        store, assignments={"nameA": TARGET_A}, dry_run=False
    )
    assert {item.reason for item in report.conflicts} == {"target_row_exists"}
    rows = await _all(store)
    assert len(rows) == 2

    store, _ = _store()
    await _create(store, key_id="nameA", key_instance="aws:arn:key")
    report = await rekey_retirement_rows(
        store, assignments={"nameA": TARGET_A}, dry_run=False
    )
    assert {item.reason for item in report.conflicts} == {
        "ambiguous_provider_instance"
    }
    row = (await _all(store))[0]
    assert row.key_id == "nameA" and row.key_instance == "aws:arn:key"

    store, _ = _store()
    await _create(store, key_id="nameA", key_instance="yc:")
    report = await rekey_retirement_rows(
        store, assignments={"nameA": TARGET_A}, dry_run=False
    )
    assert {item.reason for item in report.conflicts} == {
        "ambiguous_provider_instance"
    }

    store, _ = _store()
    await _create(store, key_id="nameA", key_instance=None)
    report = await rekey_retirement_rows(
        store, assignments={"nameA": TARGET_A}, dry_run=False
    )
    assert {item.reason for item in report.conflicts} == {
        "unbound_row_not_allowed"
    }

    store, _ = _store()
    await _create(store, key_id="nameA", key_instance="yc:aa1")
    await _create(
        store, key_id="yc:fldr-2:nameA", key_instance="yc:aa2"
    )
    await _create(
        store, key_id="yc:fldr-3:nameA", key_instance="yc:aa3"
    )
    report = await rekey_retirement_rows(
        store, assignments={"nameA": TARGET_A}, dry_run=False
    )
    assert {item.reason for item in report.conflicts} == {"other_folder_scope"}
    rows = await _all(store)
    assert {row.key_id for row in rows} == {
        "nameA",
        "yc:fldr-2:nameA",
        "yc:fldr-3:nameA",
    }

    store, _ = _store()
    await _create(store, key_id="unmapped", key_instance="yc:u1")
    report = await rekey_retirement_rows(
        store, assignments={"nameA": TARGET_A}, dry_run=False
    )
    assert {item.reason for item in report.conflicts} == {"unmapped_yc_row"}

    store, _ = _store()
    await _create(store, key_id="yc:bad", key_instance="yc:u1")
    report = await rekey_retirement_rows(
        store, assignments={"nameA": TARGET_A}, dry_run=False
    )
    assert {item.reason for item in report.conflicts} == {"unmapped_yc_row"}


async def test_rekey_row_assignments_override_and_unbound_per_row() -> None:
    store, _ = _store()
    first = await _create(store, key_id="nameA", key_instance="yc:aa1")
    second = await _create(store, key_id="nameA", key_instance="yc:aa2")
    target_other = f"yc:{A}:nameA-other"
    report = await rekey_retirement_rows(
        store,
        assignments={},
        row_assignments={
            str(first.id): TARGET_A,
            str(second.id): target_other,
        },
        dry_run=False,
    )
    assert report.conflicts == ()
    assert report.rekeyed == 2
    assert report.per_source_key_id == {"nameA": 2}
    rows = {str(row.id): row for row in await _all(store)}
    assert rows[str(first.id)].key_id == TARGET_A
    assert rows[str(second.id)].key_id == target_other

    store, _ = _store()
    unbound = await _create(store, key_id="nameC", key_instance=None)
    report = await rekey_retirement_rows(
        store,
        assignments={},
        row_assignments={str(unbound.id): f"yc:{A}:nameC"},
        allow_unbound=True,
        dry_run=False,
    )
    assert report.conflicts == () and report.rekeyed == 1


async def test_rekey_handles_missing_source_key_and_row_override_edge_cases() -> None:
    store, _ = _store()
    await _create(store, key_id=None, key_instance=None)
    await _create(store, key_id="nameA", key_instance="yc:aa1")
    report = await rekey_retirement_rows(
        store, assignments={"nameA": TARGET_A}, dry_run=False
    )
    assert report.conflicts == () and report.rekeyed == 1

    store, _ = _store()
    row = await _create(store, key_id=None, key_instance=None)
    report = await rekey_retirement_rows(
        store,
        assignments={},
        row_assignments={str(row.id): TARGET_A},
        allow_unbound=True,
        dry_run=False,
    )
    assert report.conflicts == () and report.rekeyed == 1
    assert (await _all(store))[0].key_id == TARGET_A


async def test_rekey_refuses_two_selected_rows_colliding_on_target() -> None:
    store, _ = _store()
    await _create(store, key_id="nameA", key_instance="yc:same")
    await _create(store, key_id="nameB", key_instance="yc:same")
    first, second = await _all(store)
    report = await rekey_retirement_rows(
        store,
        assignments={},
        row_assignments={
            str(first.id): TARGET_A,
            str(second.id): TARGET_A,
        },
        dry_run=False,
    )
    assert "target_row_exists" in {item.reason for item in report.conflicts}
    assert "duplicate_mapping" in {item.reason for item in report.conflicts}
    assert report.rekeyed == 0


async def test_rekey_rerun_after_partial_and_full_apply_converges() -> None:
    store, _ = _store()
    await _full_fixture(store)
    before = await _all(store)
    first = next(row for row in before if row.key_id == "nameA")
    partial = await store.rekey_retirement_row(
        first.id, expected_key_id="nameA", new_key_id=TARGET_A
    )
    assert partial.key_id == TARGET_A

    partial_report = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        dry_run=False,
        allow_unbound=True,
    )
    assert partial_report.conflicts == ()
    assert partial_report.skipped == 1
    assert partial_report.rekeyed == 5
    after_partial = await _all(store)
    assert all(row.key_id in {TARGET_A, TARGET_B, "vault-only"} for row in after_partial)

    full_rerun = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        dry_run=False,
        allow_unbound=True,
    )
    assert full_rerun.conflicts == ()
    assert full_rerun.matched == 0
    assert full_rerun.rekeyed == 0
    assert full_rerun.skipped == 6

    dry_rerun = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        dry_run=True,
        allow_unbound=True,
    )
    assert dry_rerun == full_rerun


async def test_rekey_expected_counts_converge_after_partial_and_full_apply() -> None:
    store, _ = _store()
    await _full_fixture(store)
    before = await _all(store)
    first = next(row for row in before if row.key_id == "nameA")
    await store.rekey_retirement_row(
        first.id, expected_key_id="nameA", new_key_id=TARGET_A
    )

    partial = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        dry_run=False,
        allow_unbound=True,
        expected={"nameA": 4, "nameB": 2},
    )
    assert partial.conflicts == ()
    assert partial.matched == 5
    assert partial.rekeyed == 5
    assert partial.skipped == 1

    full = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        dry_run=False,
        allow_unbound=True,
        expected={"nameA": 4, "nameB": 2},
    )
    assert full.conflicts == ()
    assert full.matched == 0
    assert full.rekeyed == 0
    assert full.skipped == 6

    dry = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        dry_run=True,
        allow_unbound=True,
        expected={"nameA": 4, "nameB": 2},
    )
    assert dry == full

    mismatch = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        dry_run=True,
        allow_unbound=True,
        expected={"nameA": 5, "nameB": 2},
    )
    assert {item.reason for item in mismatch.conflicts} == {"count_mismatch"}


@pytest.mark.parametrize("second_first", [False, True])
async def test_rekey_preflight_rejects_target_held_by_a_matched_row(
    second_first: bool,
) -> None:
    store, _ = _store()
    if second_first:
        second = await _create(store, key_id=TARGET_A, key_instance="yc:chain")
        first = await _create(store, key_id="nameA", key_instance="yc:chain")
    else:
        first = await _create(store, key_id="nameA", key_instance="yc:chain")
        second = await _create(store, key_id=TARGET_A, key_instance="yc:chain")
    before = await _all(store)
    before_dump = {str(row.id): row.model_dump(mode="json") for row in before}
    overrides = {str(first.id): TARGET_A, str(second.id): TARGET_B}

    planned = await rekey_retirement_rows(
        store, assignments={}, row_assignments=overrides, dry_run=True
    )
    assert {item.reason for item in planned.conflicts} == {"target_row_exists"}
    assert planned.rekeyed == 0

    applied = await rekey_retirement_rows(
        store, assignments={}, row_assignments=overrides, dry_run=False
    )
    assert {item.reason for item in applied.conflicts} == {"target_row_exists"}
    assert applied.rekeyed == 0
    after = await _all(store)
    assert {str(row.id): row.model_dump(mode="json") for row in after} == before_dump


async def test_rekey_row_override_invalid_target_is_a_preflight_conflict() -> None:
    store, _ = _store()
    row = await _create(store, key_id="nameA", key_instance="yc:aa1")
    before = await _all(store)
    before_dump = {str(item.id): item.model_dump(mode="json") for item in before}
    overrides = {str(row.id): ""}

    for dry_run in (True, False):
        report = await rekey_retirement_rows(
            store,
            assignments={},
            row_assignments=overrides,
            dry_run=dry_run,
        )
        assert {item.reason for item in report.conflicts} == {"invalid_assignment"}
        assert {item.row_id for item in report.conflicts} == {str(row.id)}
        assert report.rekeyed == 0

    after = await _all(store)
    assert {str(item.id): item.model_dump(mode="json") for item in after} == before_dump


async def test_rekey_other_folder_scope_conflicts_regardless_of_name() -> None:
    store, _ = _store()
    await _create(store, key_id="nameA", key_instance="yc:aa1")
    await _create(store, key_id="yc:fldr-2:nameZ", key_instance="yc:zz1")
    report = await rekey_retirement_rows(
        store, assignments={"nameA": TARGET_A}, dry_run=False
    )
    assert {item.reason for item in report.conflicts} == {"other_folder_scope"}
    assert report.rekeyed == 0
    assert {row.key_id for row in await _all(store)} == {
        "nameA",
        "yc:fldr-2:nameZ",
    }

    store, _ = _store()
    await _create(store, key_id="nameA", key_instance="yc:aa1")
    sibling = await _create(store, key_id="yc:fldr-1:nameB", key_instance="yc:bb1")
    report = await rekey_retirement_rows(
        store, assignments={"nameA": TARGET_A}, dry_run=False
    )
    assert report.conflicts == () and report.rekeyed == 1
    rows = {str(row.id): row for row in await _all(store)}
    assert rows[str(sibling.id)].key_id == "yc:fldr-1:nameB"

    store, _ = _store()
    await _create(store, key_id=TARGET_A, key_instance="yc:aa1")
    await _create(store, key_id="yc:fldr-2:nameZ", key_instance="yc:zz1")
    report = await rekey_retirement_rows(
        store, assignments={TARGET_A: "nameA"}, dry_run=False
    )
    assert {item.reason for item in report.conflicts} == {"other_folder_scope"}

    store, _ = _store()
    row = await _create(store, key_id="nameA", key_instance="yc:aa1")
    await _create(store, key_id="yc:fldr-2:nameZ", key_instance="yc:zz1")
    report = await rekey_retirement_rows(
        store,
        assignments={},
        row_assignments={str(row.id): TARGET_A},
        dry_run=False,
    )
    assert {item.reason for item in report.conflicts} == {"other_folder_scope"}

    store, _ = _store()
    row = await _create(store, key_id=TARGET_A, key_instance="yc:aa1")
    await _create(store, key_id="yc:fldr-2:nameZ", key_instance="yc:zz1")
    report = await rekey_retirement_rows(
        store,
        assignments={},
        row_assignments={str(row.id): "nameA"},
        dry_run=False,
    )
    assert {item.reason for item in report.conflicts} == {"other_folder_scope"}

    store, _ = _store()
    await _create(store, key_id="nameA", key_instance="yc:aa1")
    await _create(store, key_id="nameB", key_instance="yc:bb1")
    report = await rekey_retirement_rows(
        store,
        assignments={"nameA": TARGET_A, "nameB": "yc:fldr-2:nameB"},
        dry_run=False,
    )
    assert {item.reason for item in report.conflicts} == {"other_folder_scope"}
    assert report.rekeyed == 0


async def test_down_migration_restores_pre_upgrade_rows_and_refuses_two_folders() -> None:
    store, _ = _store()
    await _create(
        store,
        key_id="nameA",
        key_instance="yc:aa1",
        live_verified=True,
        restore_verified=True,
        retention_approved=True,
        retained_backups=["b1"],
        accounted_backups=["b1"],
        operator_action_at=datetime(2026, 1, 1, tzinfo=UTC),
        updated_at=datetime(2026, 1, 2, tzinfo=UTC),
    )
    await _create(
        store,
        key_id="nameB",
        key_instance=None,
        pending_retirement=True,
        updated_at=datetime(2026, 1, 3, tzinfo=UTC),
    )
    pre_upgrade = await _all(store)
    pre_preserved = _preserved(pre_upgrade)

    up = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        dry_run=False,
        allow_unbound=True,
    )
    assert up.conflicts == () and up.rekeyed == 2

    down = await rekey_retirement_rows(
        store,
        assignments={TARGET_A: "nameA", TARGET_B: "nameB"},
        dry_run=False,
        allow_unbound=True,
    )
    assert down.conflicts == () and down.rekeyed == 2
    restored = await _all(store)
    assert {str(row.id): row.key_id for row in restored} == {
        str(row.id): row.key_id for row in pre_upgrade
    }
    assert _preserved(restored) == pre_preserved

    store, _ = _store()
    await _create(store, key_id=TARGET_A, key_instance="yc:aa1")
    await _create(store, key_id="yc:fldr-2:nameA", key_instance="yc:aa2")
    report = await rekey_retirement_rows(
        store,
        assignments={TARGET_A: "nameA", "yc:fldr-2:nameA": "nameA"},
        dry_run=False,
    )
    assert {item.reason for item in report.conflicts} == {"duplicate_mapping"}
    assert report.rekeyed == 0


async def test_rekey_store_method_retries_cas_and_refuses_changed_key() -> None:
    store, _ = _store()
    row = await _create(store, key_id="nameA", key_instance="yc:aa1")

    with pytest.raises(CoreException) as missing:
        await store.rekey_retirement_row(
            uuid4(), expected_key_id="nameA", new_key_id=TARGET_A
        )
    assert missing.value.kind.name == "NOT_FOUND"

    migration = await store.create_migration(
        CryptoMigrationRecordCreate(kind="migration", migration_id="mig-1")
    )
    with pytest.raises(CoreException) as wrong_kind:
        await store.rekey_retirement_row(
            migration.id, expected_key_id="nameA", new_key_id=TARGET_A
        )
    assert wrong_kind.value.kind.name == "NOT_FOUND"

    class _NoneQuery:
        def __init__(self) -> None:
            pass

        def __getattr__(self, name: str) -> Any:
            return getattr(store.query, name)

        async def get(self, *args: Any, **kwargs: Any) -> Any:
            return None

    empty = MigrationRecordStore(query=_NoneQuery(), command=store.command)
    with pytest.raises(CoreException) as no_row:
        await empty.rekey_retirement_row(
            uuid4(), expected_key_id="nameA", new_key_id=TARGET_A
        )
    assert no_row.value.code == "crypto_migration.not_found"

    with pytest.raises(CoreException) as changed:
        await store.rekey_retirement_row(
            row.id, expected_key_id="other", new_key_id=TARGET_A
        )
    assert changed.value.code == "crypto_migration.rekey_conflict"

    already = await store.rekey_retirement_row(
        row.id, expected_key_id="nameA", new_key_id="nameA"
    )
    assert already.key_id == "nameA"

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

    conflict_store = MigrationRecordStore(
        query=store.query, command=_ConflictOnce()
    )
    updated = await conflict_store.rekey_retirement_row(
        row.id, expected_key_id="nameA", new_key_id=TARGET_A
    )
    assert updated.key_id == TARGET_A

    class _AlwaysConflict:
        def __getattr__(self, name: str) -> Any:
            return getattr(real_command, name)

        async def update(self, *args: Any, **kwargs: Any) -> Any:
            raise exc.concurrency("bump", code="revision_mismatch")

    stalled = MigrationRecordStore(query=store.query, command=_AlwaysConflict())
    with pytest.raises(CoreException) as stalled_error:
        await stalled.rekey_retirement_row(
            row.id,
            expected_key_id=TARGET_A,
            new_key_id="nameA",
            attempts=1,
        )
    assert stalled_error.value.code == "crypto_migration.record_cas_stalled"

    class _UniqueConflict:
        def __getattr__(self, name: str) -> Any:
            return getattr(real_command, name)

        async def update(self, *args: Any, **kwargs: Any) -> Any:
            raise exc.conflict("Unique violation.")

    unique = MigrationRecordStore(query=store.query, command=_UniqueConflict())
    with pytest.raises(CoreException) as unique_error:
        await unique.rekey_retirement_row(
            row.id, expected_key_id=TARGET_A, new_key_id="nameA"
        )
    assert unique_error.value.kind.name == "CONFLICT"

    class _VanishingQuery:
        def __init__(self) -> None:
            self.gets = 0

        def __getattr__(self, name: str) -> Any:
            return getattr(store.query, name)

        async def get(self, *args: Any, **kwargs: Any) -> Any:
            self.gets += 1
            if self.gets == 1:
                return await store.query.get(*args, **kwargs)
            return None

    vanishing = MigrationRecordStore(query=_VanishingQuery(), command=_AlwaysConflict())
    with pytest.raises(CoreException):
        await vanishing.rekey_retirement_row(
            row.id, expected_key_id=TARGET_A, new_key_id="nameA"
        )


async def test_find_all_retirement_rows_pages_past_one_thousand() -> None:
    from types import SimpleNamespace

    store, _ = _store()
    page = [SimpleNamespace(id=uuid4()) for _ in range(1000)]

    class _PagedQuery:
        def __init__(self) -> None:
            self.calls = 0

        async def find_many(self, *args: Any, **kwargs: Any) -> Any:
            self.calls += 1
            return SimpleNamespace(hits=page if self.calls == 1 else [])

    paged = MigrationRecordStore(
        query=_PagedQuery(), command=store.command  # type: ignore[arg-type]
    )
    rows = await paged.find_all_retirement_rows()
    assert len(rows) == 1000
    assert paged.query.calls == 2
