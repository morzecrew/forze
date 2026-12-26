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


class _RecordingStore:
    def __init__(self, inner: MigrationRecordStore, *, fail_after: int | None = None) -> None:
        self.inner = inner
        self.fail_after = fail_after
        self.calls: list[tuple[str, str]] = []

    async def find_all_retirement_rows(self) -> list[CryptoMigrationRecord]:
        return await self.inner.find_all_retirement_rows()

    async def rekey_retirement_row(
        self,
        row_id: Any,
        *,
        expected_key_id: str | None,
        new_key_id: str,
        attempts: int = 8,
    ) -> CryptoMigrationRecord:
        if self.fail_after is not None and len(self.calls) >= self.fail_after:
            raise RuntimeError("simulated interrupted apply")
        updated = await self.inner.rekey_retirement_row(
            row_id,
            expected_key_id=expected_key_id,
            new_key_id=new_key_id,
            attempts=attempts,
        )
        self.calls.append((str(row_id), new_key_id))
        return updated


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

    report = await assert_refused(assignments={"nameA": ""})
    assert "invalid_assignment" in {item.reason for item in report.conflicts}

    report = await assert_refused(
        assignments=MAPPING, row_assignments={str(uuid4()): TARGET_A}
    )
    assert "unknown_row" in {item.reason for item in report.conflicts}

    report = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        row_assignments={str(before[0].id): before[0].key_id},
    )
    assert report.conflicts == ()
    assert report.matched == 0
    assert report.rekeyed == 0
    assert report.skipped == 1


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
    after_apply = await _all(store)
    after_dump = {str(row.id): row.model_dump(mode="json") for row in after_apply}
    overrides = {
        str(first.id): TARGET_A,
        str(second.id): target_other,
    }
    rerun_dry = await rekey_retirement_rows(
        store, assignments={}, row_assignments=overrides, dry_run=True
    )
    rerun_apply = await rekey_retirement_rows(
        store, assignments={}, row_assignments=overrides, dry_run=False
    )
    assert rerun_dry == rerun_apply
    assert rerun_apply.conflicts == ()
    assert rerun_apply.matched == 0
    assert rerun_apply.rekeyed == 0
    assert rerun_apply.skipped == 2
    assert {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    } == after_dump

    store, _ = _store()
    unbound = await _create(store, key_id="nameC", key_instance=None)
    unbound_target = f"yc:{A}:nameC"
    report = await rekey_retirement_rows(
        store,
        assignments={},
        row_assignments={str(unbound.id): unbound_target},
        allow_unbound=True,
        dry_run=False,
    )
    assert report.conflicts == () and report.rekeyed == 1
    rerun = await rekey_retirement_rows(
        store,
        assignments={},
        row_assignments={str(unbound.id): unbound_target},
        allow_unbound=True,
        dry_run=False,
    )
    assert rerun.conflicts == ()
    assert rerun.matched == 0 and rerun.rekeyed == 0 and rerun.skipped == 1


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
    assert full_rerun.converged == 6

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

    store, _ = _store()
    row = await _create(store, key_id=TARGET_A, key_instance="yc:aa1")
    down = await rekey_retirement_rows(
        store,
        assignments={},
        row_assignments={str(row.id): "nameA"},
        dry_run=False,
    )
    assert down.conflicts == () and down.rekeyed == 1
    await _create(store, key_id="yc:fldr-2:nameZ", key_instance="yc:zz1")
    report = await rekey_retirement_rows(
        store,
        assignments={},
        row_assignments={str(row.id): "nameA"},
        dry_run=False,
    )
    assert {item.reason for item in report.conflicts} == {"other_folder_scope"}
    assert report.rekeyed == 0


async def test_rekey_override_rerun_is_converged_skip() -> None:
    store, _ = _store()
    first = await _create(store, key_id="nameA", key_instance="yc:aa1")
    second = await _create(store, key_id="nameA", key_instance="yc:aa2")
    second_target = f"yc:{A}:nameA-2"
    overrides = {str(first.id): TARGET_A, str(second.id): second_target}
    await store.rekey_retirement_row(
        first.id, expected_key_id="nameA", new_key_id=TARGET_A
    )

    partial_dry = await rekey_retirement_rows(
        store, assignments={}, row_assignments=overrides, dry_run=True
    )
    partial_apply = await rekey_retirement_rows(
        store, assignments={}, row_assignments=overrides, dry_run=False
    )
    assert partial_dry == partial_apply
    assert partial_apply.conflicts == ()
    assert partial_apply.matched == 1
    assert partial_apply.rekeyed == 1
    assert partial_apply.skipped == 1

    after = await _all(store)
    after_dump = {str(row.id): row.model_dump(mode="json") for row in after}
    full_dry = await rekey_retirement_rows(
        store, assignments={}, row_assignments=overrides, dry_run=True
    )
    full_apply = await rekey_retirement_rows(
        store, assignments={}, row_assignments=overrides, dry_run=False
    )
    assert full_dry == full_apply
    assert full_apply.conflicts == ()
    assert full_apply.matched == 0
    assert full_apply.rekeyed == 0
    assert full_apply.skipped == 2
    assert {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    } == after_dump


async def test_rekey_mixed_override_and_assignment_converges() -> None:
    store, _ = _store()
    first = await _create(store, key_id="nameA", key_instance="yc:aa1")
    second = await _create(store, key_id="nameB", key_instance="yc:bb1")
    override_target = f"yc:{A}:nameA-override"
    overrides = {str(first.id): override_target}
    expected = {"nameA": 0, "nameB": 1}

    dry = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        row_assignments=overrides,
        expected=expected,
        dry_run=True,
    )
    applied = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        row_assignments=overrides,
        expected=expected,
        dry_run=False,
    )
    assert dry == applied
    assert applied.conflicts == ()
    assert applied.rekeyed == 2
    rows = {str(row.id): row for row in await _all(store)}
    assert rows[str(first.id)].key_id == override_target
    assert rows[str(second.id)].key_id == TARGET_B

    bad = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        row_assignments=overrides,
        expected={"nameA": 1, "nameB": 1},
        dry_run=True,
    )
    assert {item.reason for item in bad.conflicts} == {"count_mismatch"}

    after_dump = {str(row.id): row.model_dump(mode="json") for row in await _all(store)}
    rerun_dry = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        row_assignments=overrides,
        expected=expected,
        dry_run=True,
    )
    rerun_apply = await rekey_retirement_rows(
        store,
        assignments=MAPPING,
        row_assignments=overrides,
        expected=expected,
        dry_run=False,
    )
    assert rerun_dry == rerun_apply
    assert rerun_apply.conflicts == ()
    assert rerun_apply.matched == 0
    assert rerun_apply.rekeyed == 0
    assert rerun_apply.skipped == 2
    assert {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    } == after_dump


async def test_rekey_override_target_at_mapping_source_converges() -> None:
    store, _ = _store()
    first = await _create(store, key_id="nameA", key_instance="yc:aa1")
    second = await _create(store, key_id="nameB", key_instance="yc:bb1")
    overrides = {str(second.id): "nameA"}

    dry = await rekey_retirement_rows(
        store,
        assignments={"nameA": TARGET_A},
        row_assignments=overrides,
        dry_run=True,
    )
    applied = await rekey_retirement_rows(
        store,
        assignments={"nameA": TARGET_A},
        row_assignments=overrides,
        dry_run=False,
    )
    assert dry == applied
    assert applied.conflicts == ()
    rows = {str(row.id): row for row in await _all(store)}
    assert rows[str(first.id)].key_id == TARGET_A
    assert rows[str(second.id)].key_id == "nameA"

    rerun_dry = await rekey_retirement_rows(
        store,
        assignments={"nameA": TARGET_A},
        row_assignments=overrides,
        dry_run=True,
    )
    rerun_apply = await rekey_retirement_rows(
        store,
        assignments={"nameA": TARGET_A},
        row_assignments=overrides,
        dry_run=False,
    )
    assert rerun_dry == rerun_apply
    assert rerun_apply.conflicts == ()
    assert rerun_apply.matched == 0
    assert rerun_apply.rekeyed == 0
    assert rerun_apply.skipped == 2


async def test_rekey_chained_and_cyclic_mappings_refused_before_write() -> None:
    cases = [
        (
            {"nameA": TARGET_A, TARGET_A: TARGET_B},
            [("nameA", "yc:aa1")],
        ),
        (
            {"nameA": TARGET_A, TARGET_A: "nameA"},
            [("nameA", "yc:aa1"), (TARGET_A, "yc:aa2")],
        ),
        (
            {"nameA": "nameB", "nameB": "nameA"},
            [("nameA", "yc:aa1"), ("nameB", "yc:bb1")],
        ),
    ]
    for mapping, row_specs in cases:
        store, _ = _store()
        for key_id, key_instance in row_specs:
            await _create(store, key_id=key_id, key_instance=key_instance)
        before_dump = {
            str(row.id): row.model_dump(mode="json") for row in await _all(store)
        }
        dry = await rekey_retirement_rows(store, assignments=mapping, dry_run=True)
        applied = await rekey_retirement_rows(store, assignments=mapping, dry_run=False)
        assert dry == applied
        assert {item.reason for item in applied.conflicts} == {"chained_mapping"}
        assert applied.rekeyed == 0
        assert {
            str(row.id): row.model_dump(mode="json") for row in await _all(store)
        } == before_dump


async def test_rekey_down_rerun_skips_converged_targets() -> None:
    store, _ = _store()
    first = await _create(store, key_id=TARGET_A, key_instance="yc:aa1")
    await _create(store, key_id=TARGET_B, key_instance="yc:aa2")
    mapping = {TARGET_A: "nameA", TARGET_B: "nameB"}
    expected = {TARGET_A: 1, TARGET_B: 1}
    await store.rekey_retirement_row(
        first.id, expected_key_id=TARGET_A, new_key_id="nameA"
    )

    partial_dry = await rekey_retirement_rows(
        store, assignments=mapping, expected=expected, dry_run=True
    )
    partial_apply = await rekey_retirement_rows(
        store, assignments=mapping, expected=expected, dry_run=False
    )
    assert partial_dry == partial_apply
    assert partial_apply.conflicts == ()
    assert partial_apply.matched == 1
    assert partial_apply.rekeyed == 1
    assert partial_apply.skipped == 1

    after_dump = {str(row.id): row.model_dump(mode="json") for row in await _all(store)}
    full_dry = await rekey_retirement_rows(
        store, assignments=mapping, expected=expected, dry_run=True
    )
    full_apply = await rekey_retirement_rows(
        store, assignments=mapping, expected=expected, dry_run=False
    )
    assert full_dry == full_apply
    assert full_apply.conflicts == ()
    assert full_apply.matched == 0
    assert full_apply.rekeyed == 0
    assert full_apply.skipped == 2
    assert {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    } == after_dump


async def test_rekey_converged_rows_require_same_unbound_qualification() -> None:
    store, _ = _store()
    await _create(store, key_id="nameA", key_instance=None)
    applied = await rekey_retirement_rows(
        store,
        assignments={"nameA": TARGET_A},
        allow_unbound=True,
        dry_run=False,
    )
    assert applied.conflicts == () and applied.rekeyed == 1
    before_dump = {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    }

    refused = await rekey_retirement_rows(
        store,
        assignments={"nameA": TARGET_A},
        allow_unbound=False,
        dry_run=False,
    )
    assert {item.reason for item in refused.conflicts} == {"unbound_row_not_allowed"}
    assert refused.rekeyed == 0
    assert {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    } == before_dump

    converged = await rekey_retirement_rows(
        store,
        assignments={"nameA": TARGET_A},
        allow_unbound=True,
        dry_run=False,
    )
    assert converged.conflicts == ()
    assert converged.matched == 0
    assert converged.rekeyed == 0
    assert converged.skipped == 1


async def test_rekey_down_refuses_unmapped_scoped_rows_even_when_key_absent() -> None:
    store, _ = _store()
    await _create(store, key_id=TARGET_A, key_instance="yc:aa1")
    await _create(store, key_id=TARGET_B, key_instance="yc:bb2")
    before = {str(row.id): row.model_dump(mode="json") for row in await _all(store)}

    dry = await rekey_retirement_rows(
        store, assignments={TARGET_A: "nameA"}, dry_run=True
    )
    applied = await rekey_retirement_rows(
        store, assignments={TARGET_A: "nameA"}, dry_run=False
    )
    assert dry == applied
    assert {item.reason for item in applied.conflicts} == {"unmapped_scoped_row"}
    assert applied.rekeyed == 0
    assert {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    } == before

    mapping = {TARGET_A: "nameA", TARGET_B: "nameB"}
    full_dry = await rekey_retirement_rows(store, assignments=mapping, dry_run=True)
    full_apply = await rekey_retirement_rows(store, assignments=mapping, dry_run=False)
    assert full_dry == full_apply
    assert full_apply.conflicts == () and full_apply.rekeyed == 2
    rerun = await rekey_retirement_rows(store, assignments=mapping, dry_run=False)
    assert rerun.conflicts == ()
    assert rerun.rekeyed == 0 and rerun.skipped == 2

    store, _ = _store()
    row_a = await _create(store, key_id=TARGET_A, key_instance="yc:aa1")
    row_b = await _create(store, key_id=TARGET_B, key_instance="yc:bb2")
    overridden = await rekey_retirement_rows(
        store,
        assignments={TARGET_A: "nameA"},
        row_assignments={str(row_b.id): "nameB"},
        dry_run=False,
    )
    assert overridden.conflicts == () and overridden.rekeyed == 2
    assert {str(row.id): row.key_id for row in await _all(store)} == {
        str(row_a.id): "nameA",
        str(row_b.id): "nameB",
    }

    store, _ = _store()
    await _create(store, key_id=TARGET_A, key_instance="yc:aa1")
    await _create(store, key_id=TARGET_B, key_instance="yc:bb2")
    same_folder = f"yc:{A}:nameB-renamed"
    scoped_mapping = await rekey_retirement_rows(
        store,
        assignments={TARGET_A: "nameA", TARGET_B: same_folder},
        dry_run=False,
    )
    assert {item.reason for item in scoped_mapping.conflicts} == {
        "unmapped_scoped_row"
    }
    assert scoped_mapping.rekeyed == 0
    assert {row.key_id for row in await _all(store)} == {TARGET_A, TARGET_B}

    row_b = next(row for row in await _all(store) if row.key_id == TARGET_B)
    scoped_override = await rekey_retirement_rows(
        store,
        assignments={TARGET_A: "nameA"},
        row_assignments={str(row_b.id): same_folder},
        dry_run=False,
    )
    assert {item.reason for item in scoped_override.conflicts} == {
        "unmapped_scoped_row"
    }
    assert scoped_override.rekeyed == 0
    assert {row.key_id for row in await _all(store)} == {TARGET_A, TARGET_B}


@pytest.mark.parametrize("operation", ["insert", "delete", "move"])
async def test_rekey_rerun_revalidates_expected_inventory(operation: str) -> None:
    store, _ = _store()
    first = await _create(store, key_id="nameA", key_instance="yc:aa1")
    second = await _create(store, key_id="nameB", key_instance="yc:bb2")
    override_target = f"yc:{A}:nameB-override"
    overrides = {str(second.id): override_target}
    expected = {"nameA": 1, "nameB": 0}
    mapping = {"nameA": TARGET_A, "nameB": TARGET_B}
    applied = await rekey_retirement_rows(
        store,
        assignments=mapping,
        row_assignments=overrides,
        expected=expected,
        dry_run=False,
    )
    assert applied.conflicts == () and applied.rekeyed == 2

    if operation == "insert":
        await _create(store, key_id=TARGET_A, key_instance="yc:extra")
    else:
        rows = await _all(store)
        current = next(row for row in rows if str(row.id) == str(first.id))
        if operation == "delete":
            await store.command.kill(current.id)
        else:
            await store.rekey_retirement_row(
                current.id,
                expected_key_id=TARGET_A,
                new_key_id=f"yc:{A}:orphan",
            )
    after_external = {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    }
    dry = await rekey_retirement_rows(
        store,
        assignments=mapping,
        row_assignments=overrides,
        expected=expected,
        dry_run=True,
    )
    apply = await rekey_retirement_rows(
        store,
        assignments=mapping,
        row_assignments=overrides,
        expected=expected,
        dry_run=False,
    )
    assert dry == apply
    assert {item.reason for item in apply.conflicts} == {"count_mismatch"}
    assert apply.rekeyed == 0
    assert {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    } == after_external


async def _run_sweep_case(case: dict[str, Any]) -> None:
    async def build() -> tuple[
        MigrationRecordStore, list[CryptoMigrationRecord], dict[str, Any]
    ]:
        store, _ = _store()
        created: list[CryptoMigrationRecord] = []
        for index, spec in enumerate(case["rows"]):
            created.append(
                await _create(
                    store,
                    key_id=spec[0],
                    key_instance=spec[1],
                    consumed=index % 2 == 0,
                    claimed=index % 3 == 0,
                    pending_retirement=index % 2 == 1,
                )
            )
        mapping = dict(case["mapping"])
        override_ids = {str(created[index].id) for index in case.get("override_rows", [])}
        override_targets = list(case.get("override_targets", []))
        overrides = {
            str(created[index].id): override_targets[pos]
            for pos, index in enumerate(case.get("override_rows", []))
        }
        expected = None
        if case.get("with_expected"):
            expected = {
                source: sum(
                    1
                    for row in created
                    if str(row.id) not in override_ids
                    and row.key_id in {source, target}
                )
                for source, target in mapping.items()
            }
        invocation: dict[str, Any] = {
            "assignments": mapping,
            "row_assignments": overrides,
            "allow_unbound": case.get("allow_unbound", False),
            "expected": expected,
        }
        return store, created, invocation

    def final_target(row: CryptoMigrationRecord, invocation: dict[str, Any]) -> str | None:
        override = invocation["row_assignments"].get(str(row.id))
        if override is not None:
            return override
        return invocation["assignments"].get(row.key_id)

    store, created, invocation = await build()
    initial_rows = await _all(store)
    initial_preserved = _preserved(initial_rows)
    planned_ids = {str(row.id) for row in created}
    plan_count = len(planned_ids)
    target_by_id = {
        str(row.id): final_target(row, invocation) for row in initial_rows
    }

    dry = await rekey_retirement_rows(store, dry_run=True, **invocation)
    assert dry.conflicts == ()
    assert dry.matched == plan_count
    assert dry.rekeyed == plan_count
    assert {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    } == {str(row.id): row.model_dump(mode="json") for row in initial_rows}
    apply = await rekey_retirement_rows(store, dry_run=False, **invocation)
    assert apply == dry
    applied_rows = await _all(store)
    assert _preserved(applied_rows) == initial_preserved
    assert all(
        row.key_id == target_by_id[str(row.id)] for row in applied_rows
    )
    after_dump = {str(row.id): row.model_dump(mode="json") for row in applied_rows}
    rerun_dry = await rekey_retirement_rows(store, dry_run=True, **invocation)
    rerun_apply = await rekey_retirement_rows(store, dry_run=False, **invocation)
    assert rerun_dry == rerun_apply
    assert rerun_apply.conflicts == ()
    assert rerun_apply.matched == 0
    assert rerun_apply.rekeyed == 0
    assert rerun_apply.skipped == len(applied_rows)
    assert {
        str(row.id): row.model_dump(mode="json") for row in await _all(store)
    } == after_dump

    store, partial_created, invocation = await build()
    partial_plan_count = len(partial_created)
    partial_planned_ids = {str(row.id) for row in partial_created}
    partial_target_by_id = {
        str(row.id): final_target(row, invocation) for row in partial_created
    }
    partial_cut = max(partial_plan_count - 1, 1)
    first_store = _RecordingStore(store, fail_after=partial_cut)
    with pytest.raises(RuntimeError):
        await rekey_retirement_rows(first_store, dry_run=False, **invocation)
    assert len(first_store.calls) == partial_cut
    assert len({row_id for row_id, _ in first_store.calls}) == partial_cut
    remaining_store = _RecordingStore(store)
    partial_dry = await rekey_retirement_rows(store, dry_run=True, **invocation)
    partial_apply = await rekey_retirement_rows(
        remaining_store, dry_run=False, **invocation
    )
    assert partial_dry == partial_apply
    assert partial_apply.conflicts == ()
    assert partial_apply.matched == partial_plan_count - partial_cut
    assert partial_apply.rekeyed == partial_plan_count - partial_cut
    assert partial_apply.skipped == partial_cut
    first_ids = {row_id for row_id, _ in first_store.calls}
    second_ids = {row_id for row_id, _ in remaining_store.calls}
    assert first_ids.isdisjoint(second_ids)
    assert first_ids | second_ids == partial_planned_ids
    assert all(
        partial_target_by_id[row_id] == target
        for row_id, target in first_store.calls + remaining_store.calls
    )
    assert all(
        row.key_id == partial_target_by_id[str(row.id)] for row in await _all(store)
    )
    final_rerun = await rekey_retirement_rows(store, dry_run=False, **invocation)
    assert final_rerun.conflicts == ()
    assert final_rerun.matched == 0
    assert final_rerun.rekeyed == 0

    if invocation["expected"] is None or not invocation["assignments"]:
        return

    source, target = next(iter(invocation["assignments"].items()))
    for operation in ("insert", "delete", "move"):
        store, created, invocation = await build()
        applied = await rekey_retirement_rows(store, dry_run=False, **invocation)
        assert applied.conflicts == ()
        override_ids = set(invocation["row_assignments"])
        if operation == "insert":
            await _create(store, key_id=target, key_instance="yc:inserted")
        else:
            rows = await _all(store)
            candidates = [
                row
                for row in rows
                if str(row.id) not in override_ids
                and str(row.id) in {str(item.id) for item in created}
            ]
            current = candidates[0]
            if operation == "delete":
                await store.command.kill(current.id)
            else:
                await store.rekey_retirement_row(
                    current.id,
                    expected_key_id=current.key_id,
                    new_key_id=f"yc:{A}:orphan-{current.id}",
                )
        after_external = {
            str(row.id): row.model_dump(mode="json") for row in await _all(store)
        }
        changed_dry = await rekey_retirement_rows(store, dry_run=True, **invocation)
        changed_apply = await rekey_retirement_rows(
            store, dry_run=False, **invocation
        )
        assert changed_dry == changed_apply
        assert "count_mismatch" in {
            item.reason for item in changed_apply.conflicts
        }
        assert changed_apply.rekeyed == 0
        assert {
            str(row.id): row.model_dump(mode="json") for row in await _all(store)
        } == after_external
        assert source in invocation["assignments"]


async def test_rekey_invocation_sequence_sweep_converges() -> None:
    cases: list[dict[str, Any]] = [
        {
            "rows": [
                ("nameA", "yc:s0"),
                ("nameA", "yc:s1"),
                ("nameB", "yc:s2"),
            ],
            "mapping": MAPPING,
            "with_expected": True,
        },
        {
            "rows": [
                ("nameA", "yc:s0"),
                ("nameB", None),
            ],
            "mapping": MAPPING,
            "allow_unbound": True,
            "with_expected": True,
        },
        {
            "rows": [
                (TARGET_A, "yc:s0"),
                (TARGET_A, "yc:s1"),
                (TARGET_B, "yc:s2"),
            ],
            "mapping": {TARGET_A: "nameA", TARGET_B: "nameB"},
            "with_expected": True,
        },
        {
            "rows": [
                (TARGET_A, "yc:s0"),
                (TARGET_B, None),
            ],
            "mapping": {TARGET_A: "nameA", TARGET_B: "nameB"},
            "allow_unbound": True,
            "with_expected": True,
        },
        {
            "rows": [
                ("nameA", "yc:s0"),
                ("nameB", "yc:s1"),
            ],
            "mapping": {},
            "override_rows": [0, 1],
            "override_targets": [TARGET_A, TARGET_B],
        },
        {
            "rows": [
                ("nameA", "yc:s0"),
                ("nameB", None),
            ],
            "mapping": {},
            "override_rows": [0, 1],
            "override_targets": [TARGET_A, TARGET_B],
            "allow_unbound": True,
        },
        {
            "rows": [
                ("nameA", "yc:s0"),
                ("nameA", "yc:s1"),
                ("nameB", "yc:s2"),
            ],
            "mapping": MAPPING,
            "override_rows": [1],
            "override_targets": [f"yc:{A}:altA"],
            "allow_unbound": False,
            "with_expected": True,
        },
        {
            "rows": [
                (TARGET_A, "yc:s0"),
                (TARGET_B, None),
            ],
            "mapping": {},
            "override_rows": [0, 1],
            "override_targets": ["nameA", "nameB"],
            "allow_unbound": True,
        },
    ]
    for case in cases:
        await _run_sweep_case(case)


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
