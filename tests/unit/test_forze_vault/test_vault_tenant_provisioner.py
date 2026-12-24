"""Unit tests for the Vault Transit tenant provisioner + create/delete-key client methods."""

from typing import get_args
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

pytest.importorskip("hvac")

from datetime import UTC, datetime

import hvac
from hvac.constants.transit import ALLOWED_KEY_TYPES
from hvac.exceptions import InvalidPath, VaultError

from forze.application.contracts.crypto import (
    KeyRef,
    RetirementRecord,
    TenantTemplateKeyDirectory,
    retirement_gate_passes,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.base.exceptions import CoreException, ExceptionKind
from forze_vault import VaultTransitTenantProvisioner
from forze_vault.adapters.tenant_provisioner import VaultTransitKeyType
from forze_vault.kernel.client import VaultClient, VaultClientPort, VaultConfig

# ----------------------- #


def _config() -> VaultConfig:
    return VaultConfig(url="http://127.0.0.1:8200", token="t", transit_mount="transit")


def _tenant() -> TenantIdentity:
    return TenantIdentity(tenant_id=uuid4())


async def _proof_ok(key_ref: KeyRef) -> bool:
    return True


def _record(**overrides: object) -> RetirementRecord:
    base: dict[str, object] = {
        "key_id": "k",
        "live_verified": True,
        "restore_verified": True,
        "retention_approved": True,
        "retained_backups": ("b1",),
        "accounted_backups": ("b1",),
        "operator_action_at": datetime(2026, 1, 1, tzinfo=UTC),
    }
    base.update(overrides)
    return RetirementRecord(**base)  # type: ignore[arg-type]


# ----------------------- #
# Client (mocked hvac)


async def test_client_create_key_is_idempotent_passthrough() -> None:
    client = VaultClient(config=_config())
    mock = MagicMock()
    client._client = mock

    await client.transit_create_key("tenant-1", key_type="aes256-gcm96")

    mock.secrets.transit.create_key.assert_called_once_with(
        name="tenant-1", key_type="aes256-gcm96", mount_point="transit"
    )


async def test_client_create_key_wraps_vault_errors() -> None:
    client = VaultClient(config=_config())
    mock = MagicMock()
    mock.secrets.transit.create_key.side_effect = VaultError("boom")
    client._client = mock

    with pytest.raises(CoreException):
        await client.transit_create_key("tenant-1", key_type="aes256-gcm96")


async def test_client_create_key_reports_a_type_hvac_refuses_as_configuration() -> None:
    """hvac validates the type before any request, so the refusal is a fixed fact about the
    configuration, not a fault another attempt could clear."""

    client = VaultClient(config=_config())
    client._client = hvac.Client(url="http://127.0.0.1:8200", token="t")

    with pytest.raises(CoreException) as caught:
        await client.transit_create_key("tenant-1", key_type="aes128-gcm96")

    assert caught.value.kind is ExceptionKind.CONFIGURATION


def test_every_offered_key_type_is_one_hvac_creates() -> None:
    assert set(get_args(VaultTransitKeyType)) <= set(ALLOWED_KEY_TYPES)


async def test_client_delete_key_enables_deletion_first() -> None:
    client = VaultClient(config=_config())
    mock = MagicMock()
    client._client = mock

    await client.transit_delete_key("tenant-1")

    mock.secrets.transit.update_key_configuration.assert_called_once_with(
        name="tenant-1", deletion_allowed=True, mount_point="transit"
    )
    mock.secrets.transit.delete_key.assert_called_once_with(name="tenant-1", mount_point="transit")


async def test_client_delete_key_absent_is_noop() -> None:
    client = VaultClient(config=_config())
    mock = MagicMock()
    mock.secrets.transit.read_key.side_effect = InvalidPath()  # absent key
    client._client = mock

    # Already absent → safe to repeat, no raise, no destructive call.
    await client.transit_delete_key("gone")

    mock.secrets.transit.delete_key.assert_not_called()


# ----------------------- #
# Provisioner


def _provisioner(client: object, **kw: object) -> VaultTransitTenantProvisioner:
    return VaultTransitTenantProvisioner(
        client=client,  # type: ignore[arg-type]
        directory=TenantTemplateKeyDirectory(template="tenant-{tenant_id}", default_key_id="app"),
        **kw,  # type: ignore[arg-type]
    )


async def test_provision_creates_key_named_by_directory() -> None:
    client = MagicMock(spec=VaultClientPort)
    client.transit_create_key = AsyncMock()
    tenant = _tenant()

    await _provisioner(client).provision(tenant)

    client.transit_create_key.assert_awaited_once_with(
        f"tenant-{tenant.tenant_id}", key_type="aes256-gcm96"
    )


async def test_provision_honours_custom_key_type() -> None:
    client = MagicMock(spec=VaultClientPort)
    client.transit_create_key = AsyncMock()
    tenant = _tenant()

    await _provisioner(client, key_type="ecdsa-p256").provision(tenant)

    client.transit_create_key.assert_awaited_once_with(
        f"tenant-{tenant.tenant_id}", key_type="ecdsa-p256"
    )


def test_provisioner_refuses_a_key_type_it_cannot_create() -> None:
    with pytest.raises(CoreException, match="aes128-gcm96") as caught:
        _provisioner(MagicMock(spec=VaultClientPort), key_type="aes128-gcm96")

    assert caught.value.kind is ExceptionKind.CONFIGURATION


async def test_deprovision_is_noop_by_default() -> None:
    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock()

    await _provisioner(client).deprovision(_tenant())

    client.transit_delete_key.assert_not_awaited()


async def test_deprovision_deletes_when_allowed() -> None:
    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock()
    tenant = _tenant()

    await _provisioner(client, allow_deletion=True, retirement_proof=_proof_ok).deprovision(tenant)

    client.transit_delete_key.assert_awaited_once_with(f"tenant-{tenant.tenant_id}")


def test_allow_deletion_without_retirement_proof_refuses_at_construction() -> None:
    with pytest.raises(CoreException) as caught:
        _provisioner(MagicMock(spec=VaultClientPort), allow_deletion=True)

    assert caught.value.code == "core.crypto.retirement_proof_required"


async def test_deprovision_without_passing_proof_leaves_the_key() -> None:
    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock()

    async def proof(key_ref: KeyRef) -> bool:
        return False

    await _provisioner(client, allow_deletion=True, retirement_proof=proof).deprovision(_tenant())

    client.transit_delete_key.assert_not_awaited()


async def test_retirement_gate_conjunction_controls_vault_destruction() -> None:
    async def proof_for(record: RetirementRecord):
        async def proof(key_ref: KeyRef) -> bool:
            return retirement_gate_passes(record)

        return proof

    for missing in (
        {"live_verified": False},
        {"restore_verified": False},
        {"retention_approved": False},
        {"accounted_backups": ()},
        {"open_no_path_exceptions": ("archive",)},
        {"operator_action_at": None},
    ):
        client = MagicMock(spec=VaultClientPort)
        client.transit_delete_key = AsyncMock()
        provisioner = _provisioner(
            client,
            allow_deletion=True,
            retirement_proof=await proof_for(_record(**missing)),
        )
        await provisioner.deprovision(_tenant())
        client.transit_delete_key.assert_not_awaited()

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock()
    provisioner = _provisioner(
        client, allow_deletion=True, retirement_proof=await proof_for(_record())
    )
    await provisioner.deprovision(_tenant())
    client.transit_delete_key.assert_awaited_once()


async def test_deprovision_without_a_passing_record_records_pending_retirement() -> None:
    from forze.testing import context_from_deps
    from forze_kits.aggregates.crypto_migration import (
        MigrationRecordStore,
        build_retirement_proof,
        crypto_migration_record_spec,
    )
    from forze_mock import MockDepsModule, MockState

    state = MockState()
    ctx = context_from_deps(MockDepsModule(state=state)())
    spec = crypto_migration_record_spec()
    store = MigrationRecordStore(query=ctx.document.query(spec), command=ctx.document.command(spec))
    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock()
    tenant = _tenant()
    provisioner = _provisioner(
        client,
        allow_deletion=True,
        retirement_proof=build_retirement_proof(store),
    )

    await provisioner.deprovision(tenant)

    row = await store.find_retirement(f"tenant-{tenant.tenant_id}")
    assert row is not None and row.pending_retirement is True
    client.transit_delete_key.assert_not_awaited()


async def test_vault_proof_is_keyed_by_deleted_target_and_other_key_refuses() -> None:
    seen: list[str] = []

    async def proof(key_ref: KeyRef) -> bool:
        seen.append(key_ref.key_id)
        return True

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock()
    tenant = _tenant()
    await _provisioner(client, allow_deletion=True, retirement_proof=proof).deprovision(tenant)
    assert seen == [f"tenant-{tenant.tenant_id}"]
    client.transit_delete_key.assert_awaited_once_with(f"tenant-{tenant.tenant_id}")

    async def other_only(key_ref: KeyRef) -> bool:
        return key_ref.key_id == "other-key"

    client_b = MagicMock(spec=VaultClientPort)
    client_b.transit_delete_key = AsyncMock()
    await _provisioner(client_b, allow_deletion=True, retirement_proof=other_only).deprovision(
        tenant
    )
    client_b.transit_delete_key.assert_not_awaited()


async def test_vault_provider_failure_releases_and_retries_deletion() -> None:
    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=RuntimeError("down"))
    tenant = _tenant()
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=_proof_ok)

    with pytest.raises(RuntimeError):
        await provisioner.deprovision(tenant)

    client.transit_delete_key = AsyncMock()
    await provisioner.deprovision(tenant)
    client.transit_delete_key.assert_awaited_once_with(f"tenant-{tenant.tenant_id}")


# ....................... #
# Round 11: cancellation/lease fencing and AWS retry semantics


async def _approved_vault_store():
    from forze.testing import context_from_deps
    from forze_kits.aggregates.crypto_migration import (
        MigrationRecordStore,
        build_retirement_proof,
        crypto_migration_record_spec,
    )
    from forze_mock import MockDepsModule, MockState

    state = MockState()
    ctx = context_from_deps(MockDepsModule(state=state)())
    spec = crypto_migration_record_spec()
    store = MigrationRecordStore(query=ctx.document.query(spec), command=ctx.document.command(spec))
    tenant = _tenant()
    key_id = f"tenant-{tenant.tenant_id}"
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
    return store, build_retirement_proof(store), tenant, key_id


async def test_vault_cancellation_does_not_release_claim_while_delete_is_in_flight() -> None:
    import asyncio

    store, proof, tenant, key_id = await _approved_vault_store()
    started = asyncio.Event()
    gate = asyncio.Event()

    async def delete_key(name: str) -> None:
        started.set()
        await gate.wait()

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=delete_key)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    task.cancel()
    for _ in range(5):
        await asyncio.sleep(0)

    from forze_kits.aggregates.crypto_migration import build_retirement_proof

    assert (await build_retirement_proof(store)(KeyRef(key_id=key_id))) is False

    gate.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    row = await store.find_retirement(key_id)
    assert row is not None
    assert row.consumed is True
    assert row.claimed is False
    assert row.pending_retirement is False
    assert (await build_retirement_proof(store)(KeyRef(key_id=key_id))) is False


async def test_vault_in_flight_delete_renews_claim_across_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from datetime import timedelta

    import forze_kits.aggregates.crypto_migration.records as records_mod

    monkeypatch.setattr(records_mod, "_RETIREMENT_CLAIM_LEASE", timedelta(seconds=0.15))
    store, proof, tenant, key_id = await _approved_vault_store()
    started = asyncio.Event()
    gate = asyncio.Event()

    async def delete_key(name: str) -> None:
        started.set()
        await gate.wait()

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=delete_key)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    await asyncio.sleep(0.35)

    from forze_kits.aggregates.crypto_migration import build_retirement_proof

    assert (await build_retirement_proof(store)(KeyRef(key_id=key_id))) is False

    gate.set()
    await task
    row = await store.find_retirement(key_id)
    assert row is not None and row.consumed is True


# ....................... #
# Round 12: renewal resilience, bounded cancellation, DescribeKey failure


class _FlakyRenewProof:
    def __init__(self, inner, fail_count: int) -> None:
        self.inner = inner
        self.fail_count = fail_count
        self.renew_calls = 0

    async def __call__(self, key_ref: KeyRef) -> bool:
        return await self.inner(key_ref)

    @property
    def renew_interval(self):
        return self.inner.renew_interval

    async def begin(self, key_ref: KeyRef) -> bool:
        return await self.inner.begin(key_ref)

    async def defer(self, key_ref: KeyRef) -> None:
        await self.inner.defer(key_ref)

    async def renew(self, key_ref: KeyRef) -> bool:
        self.renew_calls += 1
        if self.renew_calls <= self.fail_count:
            raise RuntimeError("transient renew failure")
        return await self.inner.renew(key_ref)

    async def commit(self, key_ref: KeyRef) -> None:
        await self.inner.commit(key_ref)

    async def release(self, key_ref: KeyRef) -> None:
        await self.inner.release(key_ref)


@pytest.mark.parametrize("fail_count", [1, 3])
async def test_vault_transient_renewal_errors_keep_the_claim_fenced(
    monkeypatch: pytest.MonkeyPatch, fail_count: int
) -> None:
    import asyncio
    from datetime import timedelta

    import forze_kits.aggregates.crypto_migration.records as records_mod

    monkeypatch.setattr(records_mod, "_RETIREMENT_CLAIM_LEASE", timedelta(seconds=0.2))
    store, proof, tenant, key_id = await _approved_vault_store()
    flaky = _FlakyRenewProof(proof, fail_count)
    started = asyncio.Event()
    gate = asyncio.Event()

    async def delete_key(name: str) -> None:
        started.set()
        await gate.wait()

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=delete_key)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=flaky)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    await asyncio.sleep(0.4)

    from forze_kits.aggregates.crypto_migration import build_retirement_proof

    assert flaky.renew_calls > fail_count
    assert (await build_retirement_proof(store)(KeyRef(key_id=key_id))) is False

    gate.set()
    await task
    row = await store.find_retirement(key_id)
    assert row is not None and row.consumed is True


async def test_vault_hung_cancel_is_bounded_and_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from contextlib import suppress
    from datetime import timedelta

    import forze.application.contracts.crypto.retirement as retirement_mod

    monkeypatch.setattr(retirement_mod, "_OPERATION_CANCEL_GRACE", 0.2, raising=False)
    store, proof, tenant, key_id = await _approved_vault_store()
    started = asyncio.Event()
    gate = asyncio.Event()

    async def hungs(name: str) -> None:
        started.set()
        await gate.wait()

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=hungs)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    task.cancel()
    try:
        done, _pending = await asyncio.wait({task}, timeout=1.5)
        assert task in done
        with pytest.raises(asyncio.CancelledError):
            await task
        row = await store.find_retirement(key_id)
        assert row is not None
        assert row.claimed is True
        assert row.consumed is False
        assert row.pending_retirement is True

        # Started non-terminal ops stay fenced even after lease expiry; the pending
        # retirement is the recorded recovery path (the op may still be running).
        await store.patch(row, {"updated_at": datetime.now(UTC) - timedelta(hours=1)})
        from forze_kits.aggregates.crypto_migration import build_retirement_proof

        assert (await build_retirement_proof(store)(KeyRef(key_id=key_id))) is False
        still = await store.find_retirement(key_id)
        assert still is not None and still.pending_retirement is True
    finally:
        gate.set()
        with suppress(BaseException):
            await task


# ....................... #
# Round 13: started-op fence survives store errors and cancellation


class _RenewOutageProof:
    def __init__(self, inner, outage_seconds: float) -> None:
        self.inner = inner
        self.outage_seconds = outage_seconds
        self.renew_calls = 0
        self.renew_ok = 0

    async def __call__(self, key_ref: KeyRef) -> bool:
        return await self.inner(key_ref)

    @property
    def renew_interval(self):
        return self.inner.renew_interval

    async def begin(self, key_ref: KeyRef) -> bool:
        return await self.inner.begin(key_ref)

    async def defer(self, key_ref: KeyRef) -> None:
        await self.inner.defer(key_ref)

    async def renew(self, key_ref: KeyRef) -> bool:
        import asyncio

        self.renew_calls += 1
        if self.renew_calls == 1:
            self._deadline = asyncio.get_running_loop().time() + self.outage_seconds
        if asyncio.get_running_loop().time() < self._deadline:
            raise RuntimeError("store unavailable")
        self.renew_ok += 1
        return await self.inner.renew(key_ref)

    async def commit(self, key_ref: KeyRef) -> None:
        await self.inner.commit(key_ref)

    async def release(self, key_ref: KeyRef) -> None:
        await self.inner.release(key_ref)


async def test_renewal_outage_longer_than_lease_still_fences_a_second_claimant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from contextlib import suppress
    from datetime import timedelta

    import forze_kits.aggregates.crypto_migration.records as records_mod

    monkeypatch.setattr(records_mod, "_RETIREMENT_CLAIM_LEASE", timedelta(seconds=0.2))
    store, proof, tenant, key_id = await _approved_vault_store()
    outage = _RenewOutageProof(proof, 0.8)
    started = asyncio.Event()
    gate = asyncio.Event()

    async def delete_key(name: str) -> None:
        started.set()
        await gate.wait()

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=delete_key)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=outage)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    await asyncio.sleep(0.45)

    try:
        assert outage.renew_calls >= 1
        assert outage.renew_ok == 0
        from forze_kits.aggregates.crypto_migration import build_retirement_proof

        assert (await build_retirement_proof(store)(KeyRef(key_id=key_id))) is False
    finally:
        gate.set()
        with suppress(BaseException):
            await task


async def test_cancel_timeout_leaves_the_started_op_fenced_after_heartbeat_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from datetime import timedelta

    import forze_kits.aggregates.crypto_migration.records as records_mod

    monkeypatch.setattr(records_mod, "_RETIREMENT_CLAIM_LEASE", timedelta(seconds=0.2))
    monkeypatch.setattr(
        __import__("forze.application.contracts.crypto.retirement", fromlist=["x"]),
        "_OPERATION_CANCEL_GRACE",
        0.1,
        raising=False,
    )
    store, proof, tenant, key_id = await _approved_vault_store()
    started = asyncio.Event()
    finished = asyncio.Event()
    gate = asyncio.Event()

    async def hung(name: str) -> None:
        started.set()
        await gate.wait()
        finished.set()

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=hung)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    task.cancel()
    done, _pending = await asyncio.wait({task}, timeout=1.0)
    assert task in done
    with pytest.raises(asyncio.CancelledError):
        await task

    await asyncio.sleep(0.35)
    try:
        assert finished.is_set() is False
        from forze_kits.aggregates.crypto_migration import build_retirement_proof

        assert (await build_retirement_proof(store)(KeyRef(key_id=key_id))) is False
        row = await store.find_retirement(key_id)
        assert row is not None
        assert row.claimed is True
        assert row.pending_retirement is True
    finally:
        gate.set()


# ....................... #
# Round 14: completion commit and heartbeat shutdown


class _HangingRenewProof:
    def __init__(self, inner) -> None:
        self.inner = inner
        self.release = __import__("asyncio").Event()
        self.renew_calls = 0

    async def __call__(self, key_ref: KeyRef) -> bool:
        return await self.inner(key_ref)

    @property
    def renew_interval(self):
        return self.inner.renew_interval

    async def begin(self, key_ref: KeyRef) -> bool:
        return await self.inner.begin(key_ref)

    async def defer(self, key_ref: KeyRef) -> None:
        await self.inner.defer(key_ref)

    async def renew(self, key_ref: KeyRef) -> bool:
        self.renew_calls += 1
        await self.release.wait()
        return await self.inner.renew(key_ref)

    async def commit(self, key_ref: KeyRef) -> None:
        await self.inner.commit(key_ref)

    async def release(self, key_ref: KeyRef) -> None:
        await self.inner.release(key_ref)


async def test_cancel_within_grace_after_successful_delete_commits_the_proof() -> None:
    import asyncio

    store, proof, tenant, key_id = await _approved_vault_store()
    started = asyncio.Event()
    gate = asyncio.Event()

    async def delete_key(name: str) -> None:
        started.set()
        await gate.wait()

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=delete_key)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    task.cancel()
    await asyncio.sleep(0.05)
    gate.set()
    done, _pending = await asyncio.wait({task}, timeout=1.5)
    assert task in done
    with pytest.raises(asyncio.CancelledError):
        await task
    row = await store.find_retirement(key_id)
    assert row is not None
    assert row.consumed is True
    assert row.claimed is False
    assert row.pending_retirement is False


async def test_detached_background_success_commits_the_proof(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from contextlib import suppress

    monkeypatch.setattr(
        __import__("forze.application.contracts.crypto.retirement", fromlist=["x"]),
        "_OPERATION_CANCEL_GRACE",
        0.1,
    )
    store, proof, tenant, key_id = await _approved_vault_store()
    started = asyncio.Event()
    gate = asyncio.Event()

    async def delete_key(name: str) -> None:
        started.set()
        await gate.wait()

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=delete_key)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    task.cancel()
    done, _pending = await asyncio.wait({task}, timeout=1.0)
    assert task in done
    with pytest.raises(asyncio.CancelledError):
        await task

    row = await store.find_retirement(key_id)
    assert row is not None and row.claimed is True and row.consumed is False
    gate.set()
    for _ in range(100):
        row = await store.find_retirement(key_id)
        if row is not None and row.consumed:
            break
        await asyncio.sleep(0.01)
    assert row is not None
    assert row.consumed is True
    assert row.claimed is False
    assert row.pending_retirement is False
    del suppress


async def test_heartbeat_cancel_shutdown_is_bounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from contextlib import suppress
    from datetime import timedelta

    import forze_kits.aggregates.crypto_migration.records as records_mod

    monkeypatch.setattr(records_mod, "_RETIREMENT_CLAIM_LEASE", timedelta(seconds=0.2))
    monkeypatch.setattr(
        __import__("forze.application.contracts.crypto.retirement", fromlist=["x"]),
        "_OPERATION_CANCEL_GRACE",
        0.1,
    )
    store, proof, tenant, key_id = await _approved_vault_store()
    hanging = _HangingRenewProof(proof)
    started = asyncio.Event()
    gate = asyncio.Event()

    async def delete_key(name: str) -> None:
        started.set()
        await gate.wait()

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=delete_key)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=hanging)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    await asyncio.sleep(0.1)
    task.cancel()
    try:
        done, _pending = await asyncio.wait({task}, timeout=1.5)
        assert task in done
        with pytest.raises(asyncio.CancelledError):
            await task
        row = await store.find_retirement(key_id)
        assert row is not None
        assert row.claimed is True
        assert row.pending_retirement is True
    finally:
        gate.set()
        hanging.release.set()
        with suppress(BaseException):
            await asyncio.wait_for(asyncio.shield(task), timeout=1.0)


async def test_detached_background_failure_releases_the_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    monkeypatch.setattr(
        __import__("forze.application.contracts.crypto.retirement", fromlist=["x"]),
        "_OPERATION_CANCEL_GRACE",
        0.1,
    )
    store, proof, tenant, key_id = await _approved_vault_store()
    started = asyncio.Event()
    gate = asyncio.Event()

    async def failing_delete(name: str) -> None:
        started.set()
        await gate.wait()
        raise RuntimeError("provider delete failed")

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=failing_delete)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    task.cancel()
    done, _pending = await asyncio.wait({task}, timeout=1.0)
    assert task in done
    with pytest.raises(asyncio.CancelledError):
        await task

    gate.set()
    for _ in range(100):
        row = await store.find_retirement(key_id)
        if row is not None and row.claimed is False:
            break
        await asyncio.sleep(0.01)
    assert row is not None
    assert row.claimed is False
    assert row.consumed is False
    assert row.operation_started is False
    assert row.pending_retirement is True
    from forze_kits.aggregates.crypto_migration import build_retirement_proof

    assert (await build_retirement_proof(store)(KeyRef(key_id=key_id))) is True


# ....................... #
# Round 15: unknown-outcome cancellation stays fenced


async def test_cancelled_provider_task_keeps_the_claim_and_records_pending() -> None:
    import asyncio

    store, proof, tenant, key_id = await _approved_vault_store()

    async def cancelled_delete(name: str) -> None:
        raise asyncio.CancelledError

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=cancelled_delete)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)

    with pytest.raises(asyncio.CancelledError):
        await provisioner.deprovision(tenant)

    row = await store.find_retirement(key_id)
    assert row is not None
    assert row.claimed is True
    assert row.operation_started is True
    assert row.consumed is False
    assert row.pending_retirement is True


async def test_detached_cancelled_provider_task_keeps_the_claim_and_records_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    monkeypatch.setattr(
        __import__("forze.application.contracts.crypto.retirement", fromlist=["x"]),
        "_OPERATION_CANCEL_GRACE",
        0.1,
    )
    store, proof, tenant, key_id = await _approved_vault_store()
    started = asyncio.Event()
    gate = asyncio.Event()

    async def cancelled_delete(name: str) -> None:
        started.set()
        await gate.wait()
        raise asyncio.CancelledError

    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock(side_effect=cancelled_delete)
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    task.cancel()
    done, _pending = await asyncio.wait({task}, timeout=1.0)
    assert task in done
    with pytest.raises(asyncio.CancelledError):
        await task

    gate.set()
    await asyncio.sleep(0.15)
    row = await store.find_retirement(key_id)
    assert row is not None
    assert row.claimed is True
    assert row.operation_started is True
    assert row.consumed is False
    assert row.pending_retirement is True
