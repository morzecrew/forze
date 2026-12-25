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
from forze_vault.kernel.client import (
    VaultClient,
    VaultClientPort,
    VaultConfig,
    VaultTransitKeyMetadata,
)
from tests.support.retirement_proof import LifecycleProof, UnfencedLifecycleProof

# ----------------------- #


def _config() -> VaultConfig:
    return VaultConfig(url="http://127.0.0.1:8200", token="t", transit_mount="transit")


def _tenant() -> TenantIdentity:
    return TenantIdentity(tenant_id=uuid4())


_proof_ok = LifecycleProof()
_CREATED = datetime(2025, 1, 1, tzinfo=UTC)


def _metadata(
    creation_time: datetime = _CREATED,
    versions: tuple[int, ...] = (1,),
) -> VaultTransitKeyMetadata:
    return VaultTransitKeyMetadata(
        creation_time=creation_time,
        versions=tuple((version, creation_time) for version in versions),
    )


_INSTANCE = f"vault:{_CREATED.isoformat()}:1"


def _client(**kw: object) -> MagicMock:
    client = MagicMock(spec=VaultClientPort)
    client.transit_delete_key = AsyncMock()
    client.transit_create_key = AsyncMock()
    client.transit_read_key_metadata = AsyncMock(return_value=_metadata())
    for name, value in kw.items():
        setattr(client, name, value)
    return client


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
    client = _client(transit_read_key_metadata=AsyncMock(return_value=None))
    tenant = _tenant()

    await _provisioner(client).provision(tenant)

    client.transit_create_key.assert_awaited_once_with(
        f"tenant-{tenant.tenant_id}", key_type="aes256-gcm96"
    )


async def test_provision_honours_custom_key_type() -> None:
    client = _client(transit_read_key_metadata=AsyncMock(return_value=None))
    tenant = _tenant()

    await _provisioner(client, key_type="ecdsa-p256").provision(tenant)

    client.transit_create_key.assert_awaited_once_with(
        f"tenant-{tenant.tenant_id}", key_type="ecdsa-p256"
    )


async def test_provision_existing_key_is_a_noop_before_the_fence() -> None:
    proof = LifecycleProof()
    client = _client(transit_read_key_metadata=AsyncMock(return_value=_metadata()))
    tenant = _tenant()

    await _provisioner(client, allow_deletion=True, retirement_proof=proof).provision(tenant)

    client.transit_create_key.assert_not_awaited()
    assert proof.provision_checks == []


async def test_provision_absent_key_runs_fence_before_create() -> None:
    client = _client(transit_read_key_metadata=AsyncMock(return_value=None))
    tenant = _tenant()

    async def fence(key_ref: KeyRef) -> None:
        assert client.transit_create_key.await_count == 0

    proof = LifecycleProof(before_provision=fence)

    await _provisioner(client, allow_deletion=True, retirement_proof=proof).provision(tenant)

    assert proof.provision_checks == [KeyRef(key_id=f"tenant-{tenant.tenant_id}")]
    client.transit_create_key.assert_awaited_once_with(
        f"tenant-{tenant.tenant_id}", key_type="aes256-gcm96"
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
    client = _client()
    tenant = _tenant()

    await _provisioner(client, allow_deletion=True, retirement_proof=_proof_ok).deprovision(tenant)

    client.transit_delete_key.assert_awaited_once_with(f"tenant-{tenant.tenant_id}")


async def test_deprovision_refuses_when_key_versions_rotate_after_approval() -> None:
    """Vault deletes by name, so a version added after approval must block the delete."""

    client = _client()
    client.transit_read_key_metadata = AsyncMock(
        side_effect=[_metadata(versions=(1,)), _metadata(versions=(1, 2))]
    )

    with pytest.raises(CoreException) as caught:
        await _provisioner(
            client, allow_deletion=True, retirement_proof=_proof_ok
        ).deprovision(_tenant())

    assert caught.value.code == "core.crypto.retirement_instance_changed"
    client.transit_delete_key.assert_not_awaited()


async def test_deprovision_treats_a_key_gone_at_delete_time_as_already_retired() -> None:
    client = _client()
    client.transit_read_key_metadata = AsyncMock(side_effect=[_metadata(), None])

    await _provisioner(client, allow_deletion=True, retirement_proof=_proof_ok).deprovision(
        _tenant()
    )

    client.transit_delete_key.assert_not_awaited()


def test_allow_deletion_without_retirement_proof_refuses_at_construction() -> None:
    with pytest.raises(CoreException) as caught:
        _provisioner(MagicMock(spec=VaultClientPort), allow_deletion=True)

    assert caught.value.code == "core.crypto.retirement_proof_required"


async def test_deprovision_without_passing_proof_leaves_the_key() -> None:
    client = _client()
    await _provisioner(
        client, allow_deletion=True, retirement_proof=LifecycleProof(False)
    ).deprovision(_tenant())

    client.transit_delete_key.assert_not_awaited()


async def test_retirement_gate_conjunction_controls_vault_destruction() -> None:
    def proof_for(record: RetirementRecord) -> LifecycleProof:
        async def result(key_ref: KeyRef, **evidence: object) -> bool:
            return retirement_gate_passes(record)

        return LifecycleProof(result)

    for missing in (
        {"live_verified": False},
        {"restore_verified": False},
        {"retention_approved": False},
        {"accounted_backups": ()},
        {"open_no_path_exceptions": ("archive",)},
        {"operator_action_at": None},
    ):
        client = _client()
        provisioner = _provisioner(
            client,
            allow_deletion=True,
            retirement_proof=proof_for(_record(**missing)),
        )
        await provisioner.deprovision(_tenant())
        client.transit_delete_key.assert_not_awaited()

    client = _client()
    provisioner = _provisioner(
        client, allow_deletion=True, retirement_proof=proof_for(_record())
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
    client = _client()
    tenant = _tenant()
    provisioner = _provisioner(
        client,
        allow_deletion=True,
        retirement_proof=build_retirement_proof(store),
    )

    await provisioner.deprovision(tenant)

    row = await store.find_retirement(f"tenant-{tenant.tenant_id}")
    assert row is not None and row.pending_retirement is True
    assert row.key_instance is not None
    client.transit_delete_key.assert_not_awaited()


async def test_vault_proof_is_keyed_by_deleted_target_and_other_key_refuses() -> None:
    seen: list[str] = []

    async def result(key_ref: KeyRef, **evidence: object) -> bool:
        seen.append(key_ref.key_id)
        return True

    client = _client()
    tenant = _tenant()
    await _provisioner(
        client, allow_deletion=True, retirement_proof=LifecycleProof(result)
    ).deprovision(tenant)
    assert seen == [f"tenant-{tenant.tenant_id}"]
    client.transit_delete_key.assert_awaited_once_with(f"tenant-{tenant.tenant_id}")

    async def other_only(key_ref: KeyRef, **evidence: object) -> bool:
        return key_ref.key_id == "other-key"

    client_b = _client()
    await _provisioner(
        client_b, allow_deletion=True, retirement_proof=LifecycleProof(other_only)
    ).deprovision(tenant)
    client_b.transit_delete_key.assert_not_awaited()


async def test_vault_provider_failure_releases_and_retries_deletion() -> None:
    client = _client(transit_delete_key=AsyncMock(side_effect=RuntimeError("down")))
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

    client = _client(transit_delete_key=AsyncMock(side_effect=delete_key))
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    task.cancel()
    for _ in range(5):
        await asyncio.sleep(0)

    from forze_kits.aggregates.crypto_migration import build_retirement_proof

    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id=key_id),
            key_instance=_INSTANCE,
            provider_created_at=_CREATED,
        )
    ) is False

    gate.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    row = await store.find_retirement(key_id)
    assert row is not None
    assert row.consumed is True
    assert row.claimed is False
    assert row.pending_retirement is False
    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id=key_id),
            key_instance=_INSTANCE,
            provider_created_at=_CREATED,
        )
    ) is False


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

    client = _client(transit_delete_key=AsyncMock(side_effect=delete_key))
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=proof)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    await asyncio.sleep(0.35)

    from forze_kits.aggregates.crypto_migration import build_retirement_proof

    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id=key_id),
            key_instance=_INSTANCE,
            provider_created_at=_CREATED,
        )
    ) is False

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

    async def __call__(
        self,
        key_ref: KeyRef,
        *,
        key_instance: str | None = None,
        provider_created_at: datetime | None = None,
        present: bool = True,
    ) -> bool:
        return await self.inner(
            key_ref,
            key_instance=key_instance,
            provider_created_at=provider_created_at,
            present=present,
        )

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

    client = _client(transit_delete_key=AsyncMock(side_effect=delete_key))
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=flaky)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    await asyncio.sleep(0.4)

    from forze_kits.aggregates.crypto_migration import build_retirement_proof

    assert flaky.renew_calls > fail_count
    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id=key_id),
            key_instance=_INSTANCE,
            provider_created_at=_CREATED,
        )
    ) is False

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

    client = _client(transit_delete_key=AsyncMock(side_effect=hungs))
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

        assert (
            await build_retirement_proof(store)(
                KeyRef(key_id=key_id),
                key_instance=_INSTANCE,
                provider_created_at=_CREATED,
            )
        ) is False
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

    async def __call__(
        self,
        key_ref: KeyRef,
        *,
        key_instance: str | None = None,
        provider_created_at: datetime | None = None,
        present: bool = True,
    ) -> bool:
        return await self.inner(
            key_ref,
            key_instance=key_instance,
            provider_created_at=provider_created_at,
            present=present,
        )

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

    client = _client(transit_delete_key=AsyncMock(side_effect=delete_key))
    provisioner = _provisioner(client, allow_deletion=True, retirement_proof=outage)
    task = asyncio.create_task(provisioner.deprovision(tenant))
    await started.wait()
    await asyncio.sleep(0.45)

    try:
        assert outage.renew_calls >= 1
        assert outage.renew_ok == 0
        from forze_kits.aggregates.crypto_migration import build_retirement_proof

        assert (
            await build_retirement_proof(store)(
                KeyRef(key_id=key_id),
                key_instance=_INSTANCE,
                provider_created_at=_CREATED,
            )
        ) is False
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

    client = _client(transit_delete_key=AsyncMock(side_effect=hung))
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

        assert (
            await build_retirement_proof(store)(
                KeyRef(key_id=key_id),
                key_instance=_INSTANCE,
                provider_created_at=_CREATED,
            )
        ) is False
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
        self.release_gate = __import__("asyncio").Event()
        self.renew_calls = 0

    async def __call__(
        self,
        key_ref: KeyRef,
        *,
        key_instance: str | None = None,
        provider_created_at: datetime | None = None,
        present: bool = True,
    ) -> bool:
        return await self.inner(
            key_ref,
            key_instance=key_instance,
            provider_created_at=provider_created_at,
            present=present,
        )

    @property
    def renew_interval(self):
        return self.inner.renew_interval

    async def begin(self, key_ref: KeyRef) -> bool:
        return await self.inner.begin(key_ref)

    async def defer(self, key_ref: KeyRef) -> None:
        await self.inner.defer(key_ref)

    async def renew(self, key_ref: KeyRef) -> bool:
        self.renew_calls += 1
        await self.release_gate.wait()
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

    client = _client(transit_delete_key=AsyncMock(side_effect=delete_key))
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

    client = _client(transit_delete_key=AsyncMock(side_effect=delete_key))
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

    client = _client(transit_delete_key=AsyncMock(side_effect=delete_key))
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
        hanging.release_gate.set()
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

    client = _client(transit_delete_key=AsyncMock(side_effect=failing_delete))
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

    assert (
        await build_retirement_proof(store)(
            KeyRef(key_id=key_id),
            key_instance=_INSTANCE,
            provider_created_at=_CREATED,
        )
    ) is True


# ....................... #
# Round 15: unknown-outcome cancellation stays fenced


async def test_cancelled_provider_task_keeps_the_claim_and_records_pending() -> None:
    import asyncio

    store, proof, tenant, key_id = await _approved_vault_store()

    async def cancelled_delete(name: str) -> None:
        raise asyncio.CancelledError

    client = _client(transit_delete_key=AsyncMock(side_effect=cancelled_delete))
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

    client = _client(transit_delete_key=AsyncMock(side_effect=cancelled_delete))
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


# ....................... #
# Row lifecycle + instance identity boundaries


def test_plain_callable_proof_is_refused_with_deletion_and_accepted_without() -> None:
    async def plain(key_ref: KeyRef) -> bool:
        return True

    with pytest.raises(CoreException) as caught:
        _provisioner(
            _client(), allow_deletion=True, retirement_proof=plain
        )
    assert caught.value.code == "core.crypto.retirement_proof_invalid"

    client = _client()
    built = _provisioner(client, retirement_proof=plain)
    assert built.retirement_proof is plain


async def test_provision_accepts_a_plain_callable_when_deletion_is_off() -> None:
    async def plain(key_ref: KeyRef) -> bool:
        return True

    client = _client(transit_read_key_metadata=AsyncMock(return_value=None))
    tenant = _tenant()

    await _provisioner(
        client, allow_deletion=False, retirement_proof=plain
    ).provision(tenant)

    client.transit_create_key.assert_awaited_once_with(
        f"tenant-{tenant.tenant_id}", key_type="aes256-gcm96"
    )


async def test_provision_checks_the_fence_before_creating_and_blocks_on_refusal() -> None:
    from forze.base.exceptions import exc as _exc

    seen: list[str] = []

    async def fence(key_ref: KeyRef) -> None:
        seen.append(key_ref.key_id)

    tenant = _tenant()
    client = _client(transit_read_key_metadata=AsyncMock(return_value=None))
    provisioner = _provisioner(
        client,
        allow_deletion=True,
        retirement_proof=LifecycleProof(before_provision=fence),
    )
    await provisioner.provision(tenant)
    assert seen == [f"tenant-{tenant.tenant_id}"]
    client.transit_create_key.assert_awaited_once()

    async def refuse(key_ref: KeyRef) -> None:
        raise _exc.precondition("fenced", code="crypto_migration.provision_fenced")

    client2 = _client(transit_read_key_metadata=AsyncMock(return_value=None))
    provisioner2 = _provisioner(
        client2,
        allow_deletion=True,
        retirement_proof=LifecycleProof(before_provision=refuse),
    )
    with pytest.raises(CoreException) as blocked:
        await provisioner2.provision(tenant)
    assert blocked.value.code == "crypto_migration.provision_fenced"
    client2.transit_create_key.assert_not_awaited()


async def test_provision_refuses_a_lifecycle_proof_without_before_provision() -> None:
    client = _client()
    provisioner = _provisioner(
        client,
        allow_deletion=True,
        retirement_proof=UnfencedLifecycleProof(),
    )

    with pytest.raises(CoreException) as refused:
        await provisioner.provision(_tenant())

    assert refused.value.code == "core.crypto.retirement_proof_invalid"
    client.transit_create_key.assert_not_awaited()


async def test_vault_proof_receives_provider_instance_evidence() -> None:
    proof = LifecycleProof()
    client = _client()
    tenant = _tenant()
    await _provisioner(
        client, allow_deletion=True, retirement_proof=proof
    ).deprovision(tenant)

    assert proof.calls == [
        (
            KeyRef(key_id=f"tenant-{tenant.tenant_id}"),
            {
                "key_instance": _INSTANCE,
                "provider_created_at": _CREATED,
                "present": True,
            },
        )
    ]


async def test_vault_identity_changes_with_provider_metadata() -> None:
    seen: list[object] = []

    async def capture(key_ref: KeyRef, **evidence: object) -> bool:
        seen.append(evidence["key_instance"])
        return True

    tenant = _tenant()
    later = datetime(2025, 2, 1, tzinfo=UTC)
    for metadata in (
        _metadata(creation_time=_CREATED, versions=(1,)),
        _metadata(creation_time=later, versions=(1, 2)),
    ):
        client = _client(transit_read_key_metadata=AsyncMock(return_value=metadata))
        await _provisioner(
            client, allow_deletion=True, retirement_proof=LifecycleProof(capture)
        ).deprovision(tenant)

    assert len(set(seen)) == 2


async def test_vault_absent_provider_reports_present_false() -> None:
    proof = LifecycleProof()
    client = _client(transit_read_key_metadata=AsyncMock(return_value=None))
    tenant = _tenant()
    await _provisioner(
        client, allow_deletion=True, retirement_proof=proof
    ).deprovision(tenant)

    assert proof.calls == [
        (
            KeyRef(key_id=f"tenant-{tenant.tenant_id}"),
            {"key_instance": None, "provider_created_at": None, "present": False},
        )
    ]
    client.transit_delete_key.assert_not_awaited()


# ....................... #
# Transit key metadata client


async def test_client_read_key_metadata_parses_creation_time_and_versions() -> None:
    client = VaultClient(config=_config())
    mock = MagicMock()
    mock.secrets.transit.read_key.return_value = {
        "data": {
            "keys": {
                "2": "1700000002",
                "1": 1700000001,
                "junk": "not-a-version",
            },
        }
    }
    client._client = mock

    metadata = await client.transit_read_key_metadata("tenant-1")

    mock.secrets.transit.read_key.assert_called_once_with(
        name="tenant-1", mount_point="transit"
    )
    assert metadata is not None
    assert metadata.creation_time == datetime.fromtimestamp(1700000001, UTC)
    assert metadata.versions == (
        (1, datetime.fromtimestamp(1700000001, UTC)),
        (2, datetime.fromtimestamp(1700000002, UTC)),
    )


async def test_client_read_key_metadata_absent_is_none() -> None:
    client = VaultClient(config=_config())
    mock = MagicMock()
    mock.secrets.transit.read_key.side_effect = InvalidPath()
    client._client = mock

    assert await client.transit_read_key_metadata("gone") is None


async def test_client_read_key_metadata_parses_asymmetric_version_objects() -> None:
    client = VaultClient(config=_config())
    mock = MagicMock()
    mock.secrets.transit.read_key.return_value = {
        "data": {
            "keys": {
                "1": {
                    "creation_time": "2021-05-05T01:55:20.177039982Z",
                    "name": "P-256",
                    "public_key": "pk",
                },
            },
        }
    }
    client._client = mock

    metadata = await client.transit_read_key_metadata("tenant-1")

    assert metadata is not None
    assert metadata.creation_time == datetime(
        2021, 5, 5, 1, 55, 20, 177039, tzinfo=UTC
    )
    assert metadata.versions == ((1, metadata.creation_time),)


async def test_client_read_key_metadata_without_usable_versions_fails() -> None:
    client = VaultClient(config=_config())
    mock = MagicMock()
    client._client = mock

    for payload in (
        {"data": {}},
        {"data": {"keys": ["unexpected"]}},
        {"data": {"keys": {}}},
        {"data": {"keys": {"junk": 1700000000}}},
    ):
        mock.secrets.transit.read_key.return_value = payload
        with pytest.raises(CoreException) as caught:
            await client.transit_read_key_metadata("tenant-1")
        assert caught.value.kind is ExceptionKind.INFRASTRUCTURE



@pytest.mark.parametrize(
    "error",
    [VaultError("boom"), RuntimeError("boom")],
)
async def test_client_read_key_metadata_wraps_errors(error: Exception) -> None:
    client = VaultClient(config=_config())
    mock = MagicMock()
    mock.secrets.transit.read_key.side_effect = error
    client._client = mock

    with pytest.raises(CoreException) as caught:
        await client.transit_read_key_metadata("tenant-1")
    assert caught.value.kind is ExceptionKind.INFRASTRUCTURE


async def test_client_read_key_metadata_rejects_a_bad_payload_and_timestamp() -> None:
    client = VaultClient(config=_config())
    mock = MagicMock()
    mock.secrets.transit.read_key.return_value = {"data": "not-a-dict"}
    client._client = mock
    with pytest.raises(CoreException) as bad_shape:
        await client.transit_read_key_metadata("tenant-1")
    assert bad_shape.value.kind is ExceptionKind.INFRASTRUCTURE

    mock.secrets.transit.read_key.return_value = {
        "data": {"keys": {"1": "not-a-timestamp"}}
    }
    with pytest.raises(CoreException) as bad_time:
        await client.transit_read_key_metadata("tenant-1")
    assert bad_time.value.kind is ExceptionKind.INFRASTRUCTURE

    mock.secrets.transit.read_key.return_value = {
        "data": {"keys": {"1": "bad"}}
    }
    with pytest.raises(CoreException) as bad_version:
        await client.transit_read_key_metadata("tenant-1")
    assert bad_version.value.kind is ExceptionKind.INFRASTRUCTURE


def test_vault_transit_timestamp_accepts_datetime_int_float_and_str() -> None:
    from forze_vault.kernel.client.client import VaultClient as _VaultClient

    aware = datetime(2025, 1, 1, tzinfo=UTC)
    naive = datetime(2025, 1, 1)
    assert _VaultClient._transit_timestamp(aware, key_name="k", field="f") == aware
    assert _VaultClient._transit_timestamp(naive, key_name="k", field="f") == aware
    assert _VaultClient._transit_timestamp(1700000000, key_name="k", field="f") == (
        datetime.fromtimestamp(1700000000, UTC)
    )
    assert _VaultClient._transit_timestamp(1700000000.0, key_name="k", field="f") == (
        datetime.fromtimestamp(1700000000, UTC)
    )
    assert _VaultClient._transit_timestamp("1700000000", key_name="k", field="f") == (
        datetime.fromtimestamp(1700000000, UTC)
    )
    assert _VaultClient._transit_timestamp(
        "2021-05-05T01:55:20.177039982Z", key_name="k", field="f"
    ) == datetime(2021, 5, 5, 1, 55, 20, 177039, tzinfo=UTC)
    with pytest.raises(CoreException):
        _VaultClient._transit_timestamp(None, key_name="k", field="f")
