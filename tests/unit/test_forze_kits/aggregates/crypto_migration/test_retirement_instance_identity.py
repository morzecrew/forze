"""Red-first PoCs for #1244 (instance identity) and #1245 (lifecycle proof)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.crypto import KeyRef, TenantTemplateKeyDirectory
from forze.application.contracts.tenancy import TenantIdentity
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.testing import context_from_deps
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationRecord,
    CryptoMigrationRecordCreate,
    CryptoMigrationRecordUpdate,
    MigrationRecordStore,
    build_retirement_proof,
    crypto_migration_record_spec,
)
from forze_mock import MockDepsModule, MockState


def _store() -> tuple[MigrationRecordStore, MagicMock]:
    state = MockState()
    ctx = context_from_deps(MockDepsModule(state=state)())
    spec = crypto_migration_record_spec()
    return (
        MigrationRecordStore(query=ctx.document.query(spec), command=ctx.document.command(spec)),
        ctx,
    )


async def test_reused_name_plain_callable_cannot_authorize_two_deprovisions() -> None:
    pytest.importorskip("hvac")

    from forze_vault.adapters import VaultTransitTenantProvisioner
    from forze_vault.kernel.client import VaultClientPort

    async def plain_proof(key_ref: KeyRef) -> bool:
        return True

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock()
    client.transit_create_key = AsyncMock()
    tenant = TenantIdentity(tenant_id=uuid4())

    try:
        provisioner = VaultTransitTenantProvisioner(
            client=client,
            directory=TenantTemplateKeyDirectory(
                template="tenant-{tenant_id}", default_key_id="app"
            ),
            allow_deletion=True,
            retirement_proof=plain_proof,  # type: ignore[arg-type]
        )
    except CoreException as error:
        assert error.code == "core.crypto.retirement_proof_invalid"
        return

    # At base a plain callable is accepted and can delete a reused name twice.
    await provisioner.deprovision(tenant)
    await provisioner.provision(tenant)
    await provisioner.deprovision(tenant)
    assert client.transit_delete_key.await_count == 1


async def test_consumed_row_does_not_block_successor_instance_evidence() -> None:
    store, ctx = _store()
    command = ctx.document.command(crypto_migration_record_spec())
    now = datetime.now(UTC)

    first = await command.create(
        CryptoMigrationRecordCreate(
            kind="retirement",
            key_id="reused-key",
            key_instance="instance-1",
            pending_retirement=False,
            updated_at=now,
        )
    )
    await store.patch(first, {"consumed": True, "updated_at": now})

    second = await command.create(
        CryptoMigrationRecordCreate(
            kind="retirement",
            key_id="reused-key",
            key_instance="instance-2",
            pending_retirement=False,
            updated_at=now,
        )
    )
    assert second.key_instance == "instance-2"
    assert second.id != first.id


# ....................... #
# Instance binding, legacy rows, provision fence and reconciliation


def _passing(operator_action_at: datetime | None = None) -> dict[str, object]:
    return {
        "live_verified": True,
        "restore_verified": True,
        "retention_approved": True,
        "retained_backups": ["b1"],
        "accounted_backups": ["b1"],
        "open_no_path_exceptions": [],
        "operator_action_at": operator_action_at or datetime(2026, 1, 1, tzinfo=UTC),
        "updated_at": datetime.now(UTC),
    }


async def _approved(
    store: MigrationRecordStore,
    key_id: str,
    key_instance: str | None = None,
    *,
    operator_action_at: datetime | None = None,
) -> Any:
    row = await store.create_retirement(key_id, pending=False, key_instance=key_instance)
    await store.patch(row, _passing(operator_action_at))
    fresh = await store.find_retirement(key_id, key_instance)
    assert fresh is not None
    return fresh


async def _started(
    store: MigrationRecordStore, key_id: str, key_instance: str
) -> tuple[CryptoMigrationRecord, str]:
    await _approved(store, key_id, key_instance)
    proof = build_retirement_proof(store)
    assert (
        await proof(
            KeyRef(key_id=key_id),
            key_instance=key_instance,
            provider_created_at=datetime(2025, 1, 1, tzinfo=UTC),
        )
        is True
    )
    row = await store.find_retirement(key_id, key_instance)
    assert row is not None and row.claim_token
    token = row.claim_token
    assert await store.begin_retirement(key_id, token, key_instance=key_instance) is True
    fresh = await store.find_retirement(key_id, key_instance)
    assert fresh is not None
    return fresh, token


async def test_successor_instances_each_need_and_consume_their_own_row() -> None:
    from forze.application.contracts.crypto import commit_retirement_proof

    store, _ = _store()
    proof = build_retirement_proof(store)
    key = "reused-name"

    for index in range(4):
        instance = f"instance-{index}"
        await _approved(store, key, instance)
        assert (
            await proof(KeyRef(key_id=key), key_instance=instance, provider_created_at=datetime.now(UTC))
            is True
        )
        # A claimed fresh row does not authorize a second delete of the same instance.
        assert (
            await proof(KeyRef(key_id=key), key_instance=instance, provider_created_at=datetime.now(UTC))
            is False
        )
        await commit_retirement_proof(proof, KeyRef(key_id=key))
        consumed = await store.find_retirement(key, instance)
        assert consumed is not None and consumed.consumed is True
        assert consumed.pending_retirement is False
        # Consumed is terminal for this instance, never a fresh approval.
        assert (
            await proof(KeyRef(key_id=key), key_instance=instance, provider_created_at=datetime.now(UTC))
            is False
        )
        still = await store.find_retirement(key, instance)
        assert still is not None and still.consumed is True and still.pending_retirement is False


async def test_unique_index_is_per_key_instance() -> None:
    store, ctx = _store()
    command = ctx.document.command(crypto_migration_record_spec())
    now = datetime.now(UTC)
    payload = CryptoMigrationRecordCreate(
        kind="retirement",
        key_id="reused",
        key_instance="same-instance",
        pending_retirement=False,
        updated_at=now,
    )
    await command.create(payload)
    with pytest.raises(CoreException):
        await command.create(payload)
    await command.create(
        CryptoMigrationRecordCreate(
            kind="retirement",
            key_id="reused",
            key_instance="other-instance",
            pending_retirement=False,
            updated_at=now,
        )
    )
    rows = await store.find_retirement_rows("reused")
    assert {row.key_instance for row in rows} == {"same-instance", "other-instance"}


async def test_legacy_unbound_row_promotes_only_when_provider_predates_approval() -> None:
    store, _ = _store()
    proof = build_retirement_proof(store)
    approved_at = datetime(2026, 6, 1, tzinfo=UTC)
    await _approved(store, "legacy-ok", operator_action_at=approved_at)
    created = datetime(2025, 1, 1, tzinfo=UTC)

    assert (
        await proof(
            KeyRef(key_id="legacy-ok"),
            key_instance="successor",
            provider_created_at=created,
            present=True,
        )
        is True
    )
    promoted = await store.find_retirement("legacy-ok", "successor")
    assert promoted is not None and promoted.claimed is True and promoted.consumed is False


async def test_legacy_unbound_row_refuses_when_provider_is_not_older() -> None:
    store, _ = _store()
    proof = build_retirement_proof(store)
    approved_at = datetime(2026, 6, 1, tzinfo=UTC)
    await _approved(store, "legacy-late", operator_action_at=approved_at)
    successor_created = datetime(2026, 6, 1, tzinfo=UTC)

    assert (
        await proof(
            KeyRef(key_id="legacy-late"),
            key_instance="successor",
            provider_created_at=successor_created,
            present=True,
        )
        is False
    )
    rows = await store.find_retirement_rows("legacy-late")
    by_instance = {row.key_instance: row for row in rows}
    legacy = by_instance[None]
    pending = by_instance["successor"]
    assert legacy.consumed is True and legacy.pending_retirement is False
    assert pending.pending_retirement is True and pending.consumed is False


async def test_legacy_unbound_row_without_created_at_refuses_and_consumes() -> None:
    store, _ = _store()
    proof = build_retirement_proof(store)
    await _approved(store, "legacy-unknown")

    assert (
        await proof(
            KeyRef(key_id="legacy-unknown"),
            key_instance="successor",
            provider_created_at=None,
            present=True,
        )
        is False
    )
    rows = await store.find_retirement_rows("legacy-unknown")
    by_instance = {row.key_instance: row for row in rows}
    assert by_instance[None].consumed is True
    assert by_instance["successor"].pending_retirement is True


async def test_legacy_unbound_row_older_than_successor_refuses_on_equal_or_newer(
    ) -> None:
    store, _ = _store()
    proof = build_retirement_proof(store)
    approved_at = datetime(2026, 6, 1, tzinfo=UTC)
    await _approved(store, "legacy-eq", operator_action_at=approved_at)
    assert (
        await proof(
            KeyRef(key_id="legacy-eq"),
            key_instance="successor",
            provider_created_at=approved_at + timedelta(seconds=1),
            present=True,
        )
        is False
    )


async def test_absent_provider_leaves_the_approved_row_fail_closed() -> None:
    store, _ = _store()
    proof = build_retirement_proof(store)
    approved = await _approved(store, "gone", "instance-1")

    assert (
        await proof(
            KeyRef(key_id="gone"),
            key_instance="instance-1",
            provider_created_at=datetime.now(UTC),
            present=False,
        )
        is False
    )
    row = await store.find_retirement("gone", "instance-1")
    assert row is not None and row.id == approved.id
    assert row.consumed is False and row.pending_retirement is False
    assert [item.id for item in await store.find_retirement_rows("gone")] == [approved.id]


async def test_absent_observation_does_not_consume_a_row_created_after_it() -> None:
    """A retirement approval that lands after the absence read is not consumed by it."""

    store, _ = _store()
    proof = build_retirement_proof(store)
    assert await store.find_retirement_rows("late-row") == []

    await _approved(store, "late-row", "instance-1")

    assert (
        await proof(
            KeyRef(key_id="late-row"),
            key_instance="instance-1",
            present=False,
        )
        is False
    )
    row = await store.find_retirement("late-row", "instance-1")
    assert row is not None and row.consumed is False


async def test_absent_provider_with_no_rows_records_nothing() -> None:
    store, _ = _store()
    proof = build_retirement_proof(store)

    assert await proof(KeyRef(key_id="never"), key_instance="i", present=False) is False
    assert await store.find_retirement_rows("never") == []


async def test_different_instance_consumes_old_row_and_opens_pending_successor() -> None:
    store, _ = _store()
    proof = build_retirement_proof(store)
    await _approved(store, "reused", "instance-1")

    assert (
        await proof(
            KeyRef(key_id="reused"),
            key_instance="instance-2",
            provider_created_at=datetime.now(UTC),
            present=True,
        )
        is False
    )
    old = await store.find_retirement("reused", "instance-1")
    new = await store.find_retirement("reused", "instance-2")
    assert old is not None and old.consumed is True and old.pending_retirement is False
    assert new is not None and new.pending_retirement is True and new.consumed is False


async def test_different_instance_consumes_legacy_and_bound_siblings() -> None:
    """Every unconsumed old row, legacy and bound, is consumed.

    The legacy predate guard authorizes deletion only; it must not short-circuit
    reconciliation of the sibling rows. Exactly one pending row is opened for the
    observed successor instance.
    """

    store, _ = _store()
    proof = build_retirement_proof(store)
    approved_at = datetime(2026, 6, 1, tzinfo=UTC)
    await _approved(store, "legacy-and-bound", operator_action_at=approved_at)
    await _approved(store, "legacy-and-bound", "instance-1")

    assert (
        await proof(
            KeyRef(key_id="legacy-and-bound"),
            key_instance="instance-2",
            provider_created_at=datetime(2027, 1, 1, tzinfo=UTC),
            present=True,
        )
        is False
    )
    rows = await store.find_retirement_rows("legacy-and-bound")
    by_instance = {row.key_instance: row for row in rows}
    assert set(by_instance) == {None, "instance-1", "instance-2"}
    legacy = by_instance[None]
    old_bound = by_instance["instance-1"]
    successor = by_instance["instance-2"]
    assert legacy.consumed is True and legacy.pending_retirement is False
    assert old_bound.consumed is True and old_bound.pending_retirement is False
    assert successor.consumed is False and successor.pending_retirement is True
    assert [row.key_instance for row in rows if row.pending_retirement] == ["instance-2"]


async def test_successor_reconciliation_preserves_started_sibling() -> None:
    """A started sibling keeps its claim, token and marker when another instance appears."""

    store, _ = _store()
    sibling, token = await _started(store, "started-sibling", "instance-1")

    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id="started-sibling"),
            key_instance="instance-2",
            provider_created_at=datetime(2027, 1, 1, tzinfo=UTC),
            present=True,
        )
        is False
    )
    still = await store.find_retirement("started-sibling", "instance-1")
    assert still is not None and still.id == sibling.id
    assert still.consumed is False
    assert still.claimed is True
    assert still.claim_token == token
    assert still.operation_started is True
    successor = await store.find_retirement("started-sibling", "instance-2")
    assert successor is not None
    assert successor.consumed is False and successor.pending_retirement is True


async def test_claiming_observed_instance_preserves_started_sibling() -> None:
    """Claiming the observed instance does not consume a started sibling."""

    store, _ = _store()
    sibling, token = await _started(store, "started-sibling-target", "instance-1")
    await _approved(store, "started-sibling-target", "instance-2")

    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id="started-sibling-target"),
            key_instance="instance-2",
            provider_created_at=datetime(2027, 1, 1, tzinfo=UTC),
            present=True,
        )
        is True
    )
    still = await store.find_retirement("started-sibling-target", "instance-1")
    assert still is not None and still.id == sibling.id
    assert still.consumed is False
    assert still.claimed is True
    assert still.claim_token == token
    assert still.operation_started is True
    target = await store.find_retirement("started-sibling-target", "instance-2")
    assert target is not None and target.claimed is True and target.consumed is False


async def test_started_sibling_survives_a_begin_racing_reconciliation() -> None:
    """A begin committed before a conflicting consume keeps the started claim owned."""

    store, _ = _store()
    await _approved(store, "racing-start", "instance-1")
    real = store.command
    conflicts = 0

    class _BeginBeforeConsume:
        def __getattr__(self, name: str) -> Any:
            return getattr(real, name)

        async def update(self, row_id: str, rev: Any, update: Any, merge: bool = False) -> Any:
            nonlocal conflicts
            if getattr(update, "consumed", None) is True and conflicts == 0:
                conflicts += 1
                await real.update(
                    row_id,
                    rev,
                    CryptoMigrationRecordUpdate(
                        claimed=True,
                        claim_token="racing-token",
                        operation_started=True,
                        updated_at=datetime.now(UTC),
                    ),
                    merge=False,
                )
                raise exc.concurrency("race", code="revision_mismatch")
            return await real.update(row_id, rev, update, merge=merge)

    raced = MigrationRecordStore(query=store.query, command=_BeginBeforeConsume())
    assert (
        await build_retirement_proof(raced)(
            KeyRef(key_id="racing-start"),
            key_instance="instance-2",
            provider_created_at=datetime(2027, 1, 1, tzinfo=UTC),
            present=True,
        )
        is False
    )
    assert conflicts == 1
    sibling = await store.find_retirement("racing-start", "instance-1")
    assert sibling is not None
    assert sibling.consumed is False
    assert sibling.claimed is True
    assert sibling.claim_token == "racing-token"
    assert sibling.operation_started is True


async def test_unbound_provider_evidence_does_not_consume_bound_approvals() -> None:
    store, _ = _store()
    proof = build_retirement_proof(store)
    await _approved(store, "unbound-evidence", "instance-1")

    assert (
        await proof(
            KeyRef(key_id="unbound-evidence"),
            key_instance=None,
            present=True,
        )
        is False
    )

    original = await store.find_retirement("unbound-evidence", "instance-1")
    assert original is not None and original.consumed is False
    rows = await store.find_retirement_rows("unbound-evidence")
    pending = [row for row in rows if row.key_instance is None]
    assert len(pending) == 1 and pending[0].pending_retirement is True
    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id="unbound-evidence"),
            key_instance=None,
            present=True,
        )
        is False
    )
    still = await store.find_retirement("unbound-evidence", "instance-1")
    assert still is not None and still.consumed is False


async def test_legacy_unbound_row_refuses_the_old_call_form_without_evidence() -> None:
    store, _ = _store()
    await _approved(store, "legacy")

    assert await build_retirement_proof(store)(KeyRef(key_id="legacy")) is False

    row = await store.find_retirement("legacy")
    assert row is not None
    assert row.consumed is False
    assert row.pending_retirement is True


async def test_legacy_unbound_row_old_call_form_requires_predating_created_at() -> None:
    store, _ = _store()
    proof = build_retirement_proof(store)
    approved_at = datetime(2026, 6, 1, tzinfo=UTC)
    await _approved(store, "legacy-old-evidence", operator_action_at=approved_at)

    assert (
        await proof(
            KeyRef(key_id="legacy-old-evidence"),
            provider_created_at=datetime(2025, 1, 1, tzinfo=UTC),
            present=True,
        )
        is True
    )
    row = await store.find_retirement("legacy-old-evidence")
    assert row is not None and row.claimed is True and row.consumed is False


async def test_consumed_target_does_not_consume_or_clear_sibling_rows() -> None:
    store, _ = _store()
    consumed = await _approved(store, "consumed-sibling", "instance-1")
    await store.patch(consumed, {"consumed": True, "pending_retirement": False})
    sibling = await _approved(store, "consumed-sibling", "instance-2")
    await store.patch(sibling, {"pending_retirement": True})

    proof = build_retirement_proof(store)
    assert (
        await proof(
            KeyRef(key_id="consumed-sibling"),
            key_instance="instance-1",
            present=True,
        )
        is False
    )

    untouched = await store.find_retirement("consumed-sibling", "instance-2")
    assert untouched is not None
    assert untouched.consumed is False
    assert untouched.pending_retirement is True


async def test_same_instance_started_claim_stays_fail_closed_and_records_pending() -> None:
    store, _ = _store()
    proof = build_retirement_proof(store)
    await _approved(store, "started", "instance-1")

    assert (
        await proof(
            KeyRef(key_id="started"),
            key_instance="instance-1",
            provider_created_at=datetime.now(UTC),
        )
        is True
    )
    row = await store.find_retirement("started", "instance-1")
    assert row is not None and row.claim_token
    assert await store.begin_retirement("started", row.claim_token, key_instance="instance-1") is True

    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id="started"),
            key_instance="instance-1",
            provider_created_at=datetime.now(UTC),
        )
        is False
    )
    still = await store.find_retirement("started", "instance-1")
    assert still is not None
    assert still.claimed is True
    assert still.operation_started is True
    assert still.consumed is False
    assert still.pending_retirement is True


async def test_provision_fence_blocks_while_any_row_is_non_terminal() -> None:
    store, _ = _store()
    await _approved(store, "fenced", "instance-1")

    with pytest.raises(CoreException) as fenced:
        await store.assert_provisionable("fenced")
    assert fenced.value.code == "crypto_migration.provision_fenced"

    row = await store.find_retirement("fenced", "instance-1")
    assert row is not None
    await store.patch(row, {"consumed": True, "pending_retirement": False})
    await store.assert_provisionable("fenced")
    await store.assert_provisionable("never-provisioned")

    await store.create_retirement("fenced", pending=True, key_instance="instance-2")
    with pytest.raises(CoreException) as fenced_successor:
        await store.assert_provisionable("fenced")
    assert fenced_successor.value.code == "crypto_migration.provision_fenced"


async def test_retirement_lookups_read_every_page() -> None:
    """A pending claimed row beyond the first page still fences and resolves."""

    store, ctx = _store()
    command = ctx.document.command(crypto_migration_record_spec())
    now = datetime.now(UTC)

    for index in range(1000):
        await command.create(
            CryptoMigrationRecordCreate(
                kind="retirement",
                key_id="paged",
                key_instance=f"consumed-{index}",
                consumed=True,
                pending_retirement=False,
                updated_at=now,
            ),
            id=UUID(int=index + 1),
        )

    token = "off-page-token"
    claimed = await command.create(
        CryptoMigrationRecordCreate(
            kind="retirement",
            key_id="paged",
            key_instance="claimed",
            consumed=False,
            claimed=True,
            claim_token=token,
            pending_retirement=True,
            updated_at=now,
        ),
        id=UUID(int=1001),
    )

    with pytest.raises(CoreException) as fenced:
        await store.assert_provisionable("paged")
    assert fenced.value.code == "crypto_migration.provision_fenced"

    assert await store.commit_retirement("paged", token, key_instance="claimed") is True
    consumed = await store.find_retirement("paged", "claimed")
    assert consumed is not None and consumed.id == claimed.id
    assert consumed.consumed is True
    await store.assert_provisionable("paged")


async def test_vault_delayed_delete_cannot_hit_successor_instance() -> None:
    import asyncio

    from forze_vault.adapters import VaultTransitTenantProvisioner
    from forze_vault.kernel.client import VaultClientPort, VaultTransitKeyMetadata

    pytest.importorskip("hvac")

    store, _ = _store()
    tenant = TenantIdentity(tenant_id=uuid4())
    key_name = f"tenant-{tenant.tenant_id}"
    created = datetime(2025, 1, 1, tzinfo=UTC)
    metadata = VaultTransitKeyMetadata(creation_time=created, versions=((1, created),))
    instance = f"vault:{created.isoformat()}:1"
    await _approved(store, key_name, instance)

    started = asyncio.Event()
    release = asyncio.Event()

    async def delete_key(name: str) -> None:
        started.set()
        await release.wait()

    client = MagicMock(spec=VaultClientPort)
    client.transit_create_key = AsyncMock()
    client.transit_read_key_metadata = AsyncMock(return_value=metadata)
    client.transit_delete_key = AsyncMock(side_effect=delete_key)
    provisioner = VaultTransitTenantProvisioner(
        client=client,
        directory=TenantTemplateKeyDirectory(
            template="tenant-{tenant_id}", default_key_id="app"
        ),
        allow_deletion=True,
        retirement_proof=build_retirement_proof(store),
    )

    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()

    # While the delete is in flight the key still exists, so provision is an early-return
    # no-op: it never creates under a pending deletion (no successor to hit).
    await provisioner.provision(tenant)
    client.transit_create_key.assert_not_awaited()

    release.set()
    await task
    client.transit_read_key_metadata = AsyncMock(return_value=None)
    await provisioner.provision(tenant)
    client.transit_create_key.assert_awaited_once_with(key_name, key_type="aes256-gcm96")

    # The successor key instance has no approval; the consumed old row cannot delete it.
    successor = datetime(2027, 1, 1, tzinfo=UTC)
    client.transit_read_key_metadata = AsyncMock(
        return_value=VaultTransitKeyMetadata(
            creation_time=successor, versions=((1, successor),)
        )
    )
    new_delete = AsyncMock()
    client.transit_delete_key = new_delete
    await provisioner.deprovision(tenant)
    new_delete.assert_not_awaited()


async def test_create_retirement_race_returns_the_row_that_won() -> None:
    store, _ = _store()
    real = store.command

    class _CreateThenConflict:
        def __getattr__(self, name: str) -> Any:
            return getattr(real, name)

        async def create(self, payload: Any) -> Any:
            await real.create(payload)
            raise exc.concurrency("race", code="revision_mismatch")

    raced = MigrationRecordStore(query=store.query, command=_CreateThenConflict())
    row = await raced.create_retirement("raced", pending=True, key_instance="instance-1")
    assert row.key_instance == "instance-1"
    assert row.pending_retirement is True


async def test_record_pending_retirement_creates_a_missing_instance_row() -> None:
    store, _ = _store()
    await store.record_pending_retirement("fresh", "instance-1")
    row = await store.find_retirement("fresh", "instance-1")
    assert row is not None and row.pending_retirement is True

    await store.record_pending_retirement("fresh", "instance-1")
    assert (await store.find_retirement_rows("fresh")) == [row]


async def test_absent_provider_leaves_unconsumed_rows_untouched() -> None:
    store, _ = _store()
    consumed_row = await _approved(store, "mixed", "old")
    await store.patch(consumed_row, {"consumed": True, "pending_retirement": False})
    pending_row = await _approved(store, "mixed", "new")

    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id="mixed"), key_instance="new", present=False
        )
        is False
    )
    rows = await store.find_retirement_rows("mixed")
    by_instance = {row.key_instance: row for row in rows}
    assert by_instance["old"].consumed is True
    assert by_instance["new"].id == pending_row.id
    assert by_instance["new"].consumed is False
    assert by_instance["new"].pending_retirement is False

    # Consuming an already consumed row is a no-op.
    await store._consume_row(by_instance["old"])


@pytest.mark.parametrize("observed_instance", [None, "instance-1"])
async def test_absent_provider_leaves_a_started_row_fail_closed(
    observed_instance: str | None,
) -> None:
    """A started row observed absent keeps its claim, token and started marker."""

    store, _ = _store()
    started, token = await _started(store, "absent-started", "instance-1")

    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id="absent-started"),
            key_instance=observed_instance,
            present=False,
        )
        is False
    )
    row = await store.find_retirement("absent-started", "instance-1")
    assert row is not None and row.id == started.id
    assert row.consumed is False
    assert row.claimed is True
    assert row.claim_token == token
    assert row.operation_started is True
    assert row.pending_retirement is False


async def test_absent_provider_issues_no_consume_write_during_a_racing_begin() -> None:
    """Absence reconciliation writes nothing, so a racing begin keeps its started claim."""

    store, _ = _store()
    await _approved(store, "absent-race", "instance-1")
    real = store.command
    writes = 0

    class _ForbidAbsentWrite:
        def __getattr__(self, name: str) -> Any:
            return getattr(real, name)

        async def update(self, row_id: str, rev: Any, update: Any, merge: bool = False) -> Any:
            nonlocal writes
            writes += 1
            raise AssertionError("absence must not consume or mutate a retirement row")

    raced = MigrationRecordStore(query=store.query, command=_ForbidAbsentWrite())
    assert (
        await build_retirement_proof(raced)(
            KeyRef(key_id="absent-race"),
            key_instance="instance-1",
            present=False,
        )
        is False
    )
    assert writes == 0
    row = await store.find_retirement("absent-race", "instance-1")
    assert row is not None
    assert row.consumed is False
    assert row.operation_started is False


async def test_legacy_promotion_retries_a_cas_conflict() -> None:
    store, _ = _store()
    await _approved(store, "legacy-race")
    real = store.command
    conflicts = 0

    class _PromotionConflict:
        def __getattr__(self, name: str) -> Any:
            return getattr(real, name)

        async def update(self, row_id: str, rev: Any, update: Any, merge: bool = False) -> Any:
            nonlocal conflicts
            if getattr(update, "key_instance", None) is not None and conflicts == 0:
                conflicts += 1
                raise exc.concurrency("race", code="revision_mismatch")
            return await real.update(row_id, rev, update, merge=merge)

    raced = MigrationRecordStore(query=store.query, command=_PromotionConflict())
    assert (
        await build_retirement_proof(raced)(
            KeyRef(key_id="legacy-race"),
            key_instance="successor",
            provider_created_at=datetime(2025, 1, 1, tzinfo=UTC),
        )
        is True
    )
    assert conflicts == 1


async def test_claiming_one_instance_consumes_other_unconsumed_rows() -> None:
    store, _ = _store()
    await store.create_retirement("siblings", pending=True, key_instance="other")
    await _approved(store, "siblings", "target")

    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id="siblings"),
            key_instance="target",
            provider_created_at=datetime(2025, 1, 1, tzinfo=UTC),
        )
        is True
    )
    other = await store.find_retirement("siblings", "other")
    assert other is not None and other.consumed is True and other.pending_retirement is False


async def test_claimed_row_lookup_checks_the_instance() -> None:
    store, _ = _store()
    await _approved(store, "inst-check", "instance-1")
    proof = build_retirement_proof(store)
    assert (
        await proof(
            KeyRef(key_id="inst-check"),
            key_instance="instance-1",
            provider_created_at=datetime(2025, 1, 1, tzinfo=UTC),
        )
        is True
    )
    row = await store.find_retirement("inst-check", "instance-1")
    assert row is not None and row.claim_token
    assert (
        await store.begin_retirement(
            "inst-check", row.claim_token, key_instance="other-instance"
        )
        is False
    )


async def test_legacy_promotion_propagates_a_non_conflict_write_error() -> None:
    store, _ = _store()
    await _approved(store, "legacy-down")
    real = store.command

    class _PromotionDown:
        def __getattr__(self, name: str) -> Any:
            return getattr(real, name)

        async def update(self, row_id: str, rev: Any, update: Any, merge: bool = False) -> Any:
            if getattr(update, "key_instance", None) is not None:
                raise exc.infrastructure("store down")
            return await real.update(row_id, rev, update, merge=merge)

    down = MigrationRecordStore(query=store.query, command=_PromotionDown())
    with pytest.raises(CoreException) as caught:
        await build_retirement_proof(down)(
            KeyRef(key_id="legacy-down"),
            key_instance="successor",
            provider_created_at=datetime(2025, 1, 1, tzinfo=UTC),
        )
    assert caught.value.kind is ExceptionKind.INFRASTRUCTURE
