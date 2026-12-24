"""Unit tests for the cloud KMS tenant provisioners (mocked clients).

Each provisioner resolves the tenant through the **same** directory the keyring encrypts
through, so a provisioned key and the encrypt-path key can never drift. Teardown is opt-in
everywhere: destroying a tenant's KEK is unrecoverable.
"""

from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

pytest.importorskip("aioboto3")
pytest.importorskip("google.cloud.kms")
pytest.importorskip("yandexcloud")

from datetime import UTC, datetime

from forze.application.contracts.crypto import (
    KeyRef,
    RetirementRecord,
    StaticKeyDirectory,
    TenantTemplateKeyDirectory,
    retirement_gate_passes,
)
from forze.application.contracts.tenancy import TenantIdentity, TenantProvisionerPort
from forze.base.exceptions import CoreException, ExceptionKind
from forze_kms.aws import AwsKmsClientPort, AwsKmsTenantProvisioner
from forze_kms.gcp import GcpKmsClientPort, GcpKmsTenantProvisioner
from forze_kms.yc import YcKmsClientPort, YcKmsKeyDirectory, YcKmsTenantProvisioner

# ----------------------- #

_TENANT = TenantIdentity(tenant_id=uuid4())
_GCP_RING = "projects/p/locations/global/keyRings/app"


async def _proof_ok(key_ref: KeyRef) -> bool:
    return True


async def _proof_no(key_ref: KeyRef) -> bool:
    return False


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


def _proof_for(record: RetirementRecord):
    async def proof(key_ref: KeyRef) -> bool:
        return retirement_gate_passes(record)

    return proof


# ----------------------- #
# AWS — CMK addressed by a caller-chosen alias


def _aws(**kwargs: object) -> tuple[MagicMock, AwsKmsTenantProvisioner]:
    client = MagicMock(spec=AwsKmsClientPort)
    client.find_key_id_by_alias = AsyncMock(return_value=None)
    client.create_key_with_alias = AsyncMock(return_value="cmk-123")
    client.describe_key_state = AsyncMock(return_value="Enabled")
    client.delete_alias = AsyncMock()
    client.schedule_key_deletion = AsyncMock()

    provisioner = AwsKmsTenantProvisioner(
        client=client,
        directory=TenantTemplateKeyDirectory(
            template="alias/tenant-{tenant_id}", default_key_id="alias/shared"
        ),
        **kwargs,  # type: ignore[arg-type]
    )

    return client, provisioner


async def test_aws_provision_creates_the_cmk_behind_the_alias() -> None:
    client, provisioner = _aws()

    await provisioner.provision(_TENANT)

    client.create_key_with_alias.assert_awaited_once()
    alias = client.create_key_with_alias.await_args[0][0]
    assert alias == f"alias/tenant-{_TENANT.tenant_id}"


async def test_aws_provision_is_idempotent() -> None:
    client, provisioner = _aws()
    client.find_key_id_by_alias = AsyncMock(return_value="cmk-123")  # already there

    await provisioner.provision(_TENANT)

    client.create_key_with_alias.assert_not_awaited()


async def test_aws_deprovision_is_off_by_default() -> None:
    client, provisioner = _aws()
    client.find_key_id_by_alias = AsyncMock(return_value="cmk-123")

    await provisioner.deprovision(_TENANT)

    client.delete_alias.assert_not_awaited()
    client.schedule_key_deletion.assert_not_awaited()


async def test_aws_deprovision_drops_alias_then_schedules_deletion() -> None:
    client, provisioner = _aws(
        allow_deletion=True, pending_window_days=7, retirement_proof=_proof_ok
    )
    client.find_key_id_by_alias = AsyncMock(return_value="cmk-123")

    await provisioner.deprovision(_TENANT)

    client.delete_alias.assert_awaited_once()
    client.schedule_key_deletion.assert_awaited_once_with("cmk-123", pending_window_days=7)


async def test_aws_proof_is_keyed_by_the_physical_key_id_not_the_alias() -> None:
    seen: list[str] = []

    async def proof(key_ref: KeyRef) -> bool:
        seen.append(key_ref.key_id)
        return True

    client, provisioner = _aws(allow_deletion=True, retirement_proof=proof)
    client.find_key_id_by_alias = AsyncMock(return_value="cmk-physical")

    await provisioner.deprovision(_TENANT)

    assert seen == ["cmk-physical"]
    client.schedule_key_deletion.assert_awaited_once_with("cmk-physical", pending_window_days=30)


async def test_aws_proof_for_another_key_never_authorizes_deletion() -> None:
    async def proof(key_ref: KeyRef) -> bool:
        return key_ref.key_id == "cmk-a"

    client, provisioner = _aws(allow_deletion=True, retirement_proof=proof)
    client.find_key_id_by_alias = AsyncMock(return_value="cmk-b")

    await provisioner.deprovision(_TENANT)

    client.delete_alias.assert_not_awaited()
    client.schedule_key_deletion.assert_not_awaited()


async def test_gcp_and_yc_proofs_are_keyed_by_the_deleted_target() -> None:
    seen_gcp: list[str] = []

    async def proof_gcp(key_ref: KeyRef) -> bool:
        seen_gcp.append(key_ref.key_id)
        return True

    gcp_client, gcp = _gcp(allow_deletion=True, retirement_proof=proof_gcp)
    await gcp.deprovision(_TENANT)
    target_gcp = f"{_GCP_RING}/cryptoKeys/tenant-{_TENANT.tenant_id}"
    assert seen_gcp == [target_gcp]
    gcp_client.destroy_crypto_key_versions.assert_awaited_once_with(target_gcp)

    seen_yc: list[str] = []

    async def proof_yc(key_ref: KeyRef) -> bool:
        seen_yc.append(key_ref.key_id)
        return True

    yc_client, _, yc = _yc(allow_deletion=True, retirement_proof=proof_yc)
    yc_client.find_key_id_by_name = AsyncMock(return_value="abj-physical")
    await yc.deprovision(_TENANT)
    assert seen_yc == ["abj-physical"]
    yc_client.delete_key.assert_awaited_once_with("abj-physical")


async def test_aws_deprovision_of_an_already_gone_tenant_is_a_no_op() -> None:
    """Teardown is retried after a partial offboarding, so it must tolerate absence."""

    client, provisioner = _aws(allow_deletion=True, retirement_proof=_proof_ok)
    client.find_key_id_by_alias = AsyncMock(return_value=None)

    await provisioner.deprovision(_TENANT)

    client.delete_alias.assert_not_awaited()
    client.schedule_key_deletion.assert_not_awaited()


async def test_yc_deprovision_of_an_already_gone_tenant_is_a_no_op() -> None:
    client, _, provisioner = _yc(allow_deletion=True, retirement_proof=_proof_ok)
    client.find_key_id_by_name = AsyncMock(return_value=None)

    await provisioner.deprovision(_TENANT)

    client.delete_key.assert_not_awaited()


async def test_aws_rejects_a_directory_that_is_not_an_alias() -> None:
    """A CMK id is minted by KMS, so a directory must resolve to an alias."""

    client = MagicMock(spec=AwsKmsClientPort)
    provisioner = AwsKmsTenantProvisioner(
        client=client,
        directory=StaticKeyDirectory(KeyRef(key_id="cmk-123")),  # not an alias
    )

    with pytest.raises(CoreException) as ei:
        await provisioner.provision(_TENANT)

    assert ei.value.code == "core.crypto.key_id_not_an_alias"


def test_aws_rejects_an_out_of_range_deletion_window() -> None:
    with pytest.raises(CoreException) as ei:
        _aws(pending_window_days=1)

    assert ei.value.kind is ExceptionKind.CONFIGURATION
    assert ei.value.code == "core.crypto.pending_window_invalid"


# ----------------------- #
# GCP — CryptoKey addressed by a caller-chosen id


def _gcp(**kwargs: object) -> tuple[MagicMock, GcpKmsTenantProvisioner]:
    client = MagicMock(spec=GcpKmsClientPort)
    client.ensure_crypto_key = AsyncMock(return_value="…")
    client.destroy_crypto_key_versions = AsyncMock(return_value=1)

    provisioner = GcpKmsTenantProvisioner(
        client=client,
        directory=TenantTemplateKeyDirectory(
            template=f"{_GCP_RING}/cryptoKeys/tenant-{{tenant_id}}",
            default_key_id=f"{_GCP_RING}/cryptoKeys/shared",
        ),
        **kwargs,  # type: ignore[arg-type]
    )

    return client, provisioner


async def test_gcp_provision_splits_the_resource_name_and_creates_the_key() -> None:
    client, provisioner = _gcp()

    await provisioner.provision(_TENANT)

    client.ensure_crypto_key.assert_awaited_once_with(_GCP_RING, f"tenant-{_TENANT.tenant_id}")


async def test_gcp_deprovision_is_off_by_default() -> None:
    client, provisioner = _gcp()

    await provisioner.deprovision(_TENANT)

    client.destroy_crypto_key_versions.assert_not_awaited()


async def test_gcp_deprovision_destroys_the_versions() -> None:
    """GCP cannot delete a CryptoKey — destroying its versions is the strongest teardown."""

    client, provisioner = _gcp(allow_deletion=True, retirement_proof=_proof_ok)

    await provisioner.deprovision(_TENANT)

    client.destroy_crypto_key_versions.assert_awaited_once_with(
        f"{_GCP_RING}/cryptoKeys/tenant-{_TENANT.tenant_id}"
    )


async def test_gcp_rejects_a_directory_that_is_not_a_crypto_key() -> None:
    client = MagicMock(spec=GcpKmsClientPort)
    provisioner = GcpKmsTenantProvisioner(
        client=client,
        directory=StaticKeyDirectory(KeyRef(key_id="just-a-name")),
    )

    with pytest.raises(CoreException) as ei:
        await provisioner.provision(_TENANT)

    assert ei.value.code == "core.crypto.key_id_not_a_crypto_key"


# ----------------------- #
# Yandex Cloud — key id is minted by the service, so the directory looks it up by name


def _yc(**kwargs: object) -> tuple[MagicMock, YcKmsKeyDirectory, YcKmsTenantProvisioner]:
    client = MagicMock(spec=YcKmsClientPort)
    client.find_key_id_by_name = AsyncMock(return_value=None)
    client.create_key = AsyncMock(return_value="abj-new")
    client.delete_key = AsyncMock()

    directory = YcKmsKeyDirectory(client=client, folder_id="fldr-1")
    provisioner = YcKmsTenantProvisioner(
        client=client,
        directory=directory,
        **kwargs,  # type: ignore[arg-type]
    )

    return client, directory, provisioner


async def test_yc_provision_creates_the_key_under_the_directory_name() -> None:
    client, _, provisioner = _yc()

    await provisioner.provision(_TENANT)

    client.create_key.assert_awaited_once_with(
        "fldr-1",
        f"tenant-{_TENANT.tenant_id}",
        algorithm="AES_256",
        description=None,
    )


async def test_yc_provision_is_idempotent() -> None:
    client, _, provisioner = _yc()
    client.find_key_id_by_name = AsyncMock(return_value="abj-existing")

    await provisioner.provision(_TENANT)

    client.create_key.assert_not_awaited()


async def test_yc_deprovision_is_off_by_default() -> None:
    client, _, provisioner = _yc()
    client.find_key_id_by_name = AsyncMock(return_value="abj-existing")

    await provisioner.deprovision(_TENANT)

    client.delete_key.assert_not_awaited()


async def test_yc_deprovision_deletes_the_looked_up_key() -> None:
    client, _, provisioner = _yc(allow_deletion=True, retirement_proof=_proof_ok)
    client.find_key_id_by_name = AsyncMock(return_value="abj-existing")

    await provisioner.deprovision(_TENANT)

    client.delete_key.assert_awaited_once_with("abj-existing")


async def test_yc_directory_resolves_a_tenant_to_the_minted_key_id() -> None:
    client, directory, _ = _yc()
    client.find_key_id_by_name = AsyncMock(return_value="abj-existing")

    key_ref = await directory.resolve(_TENANT)

    assert key_ref.key_id == "abj-existing"
    client.find_key_id_by_name.assert_awaited_once_with("fldr-1", f"tenant-{_TENANT.tenant_id}")


async def test_yc_directory_rejects_an_unprovisioned_tenant() -> None:
    _, directory, _ = _yc()  # find_key_id_by_name returns None

    with pytest.raises(CoreException) as ei:
        await directory.resolve(_TENANT)

    assert ei.value.code == "core.crypto.tenant_key_not_provisioned"


async def test_yc_directory_rejects_an_unbound_tenant_without_a_default() -> None:
    _, directory, _ = _yc()

    with pytest.raises(CoreException) as ei:
        await directory.resolve(None)

    assert ei.value.code == "core.crypto.default_key_missing"


# ----------------------- #


@pytest.mark.parametrize("kind", ["aws", "gcp", "yc"])
def test_allow_deletion_without_retirement_proof_refuses_at_construction(kind: str) -> None:
    with pytest.raises(CoreException) as caught:
        if kind == "aws":
            _aws(allow_deletion=True)
        elif kind == "gcp":
            _gcp(allow_deletion=True)
        else:
            _yc(allow_deletion=True)

    assert caught.value.code == "core.crypto.retirement_proof_required"


async def test_deprovision_without_passing_retirement_record_leaves_the_key() -> None:
    aws_client, aws = _aws(allow_deletion=True, retirement_proof=_proof_no)
    aws_client.find_key_id_by_alias = AsyncMock(return_value="cmk-123")
    await aws.deprovision(_TENANT)
    aws_client.delete_alias.assert_not_awaited()
    aws_client.schedule_key_deletion.assert_not_awaited()

    gcp_client, gcp = _gcp(allow_deletion=True, retirement_proof=_proof_no)
    await gcp.deprovision(_TENANT)
    gcp_client.destroy_crypto_key_versions.assert_not_awaited()

    yc_client, _, yc = _yc(allow_deletion=True, retirement_proof=_proof_no)
    yc_client.find_key_id_by_name = AsyncMock(return_value="abj-existing")
    await yc.deprovision(_TENANT)
    yc_client.delete_key.assert_not_awaited()


async def test_retirement_gate_conjunction_controls_destruction() -> None:
    for missing in (
        {"live_verified": False},
        {"restore_verified": False},
        {"retention_approved": False},
        {"accounted_backups": ()},
        {"open_no_path_exceptions": ("archive",)},
        {"operator_action_at": None},
    ):
        record = _record(**missing)
        client, provisioner = _aws(allow_deletion=True, retirement_proof=_proof_for(record))
        client.find_key_id_by_alias = AsyncMock(return_value="cmk-123")
        await provisioner.deprovision(_TENANT)
        client.schedule_key_deletion.assert_not_awaited()

    client, provisioner = _aws(allow_deletion=True, retirement_proof=_proof_for(_record()))
    client.find_key_id_by_alias = AsyncMock(return_value="cmk-123")
    await provisioner.deprovision(_TENANT)
    client.schedule_key_deletion.assert_awaited_once()


async def test_aws_deprovision_without_a_passing_record_records_pending_retirement() -> None:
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
    client, provisioner = _aws(allow_deletion=True, retirement_proof=build_retirement_proof(store))
    client.find_key_id_by_alias = AsyncMock(return_value="cmk-123")

    await provisioner.deprovision(_TENANT)

    row = await store.find_retirement("cmk-123")
    assert row is not None and row.pending_retirement is True
    client.schedule_key_deletion.assert_not_awaited()


async def test_deprovision_failure_keeps_the_proof_retryable_and_retries_deletion() -> None:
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
    key = await store.create_retirement("cmk-retry", pending=False)
    await store.patch(
        key,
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
    client, provisioner = _aws(allow_deletion=True, retirement_proof=build_retirement_proof(store))
    client.find_key_id_by_alias = AsyncMock(return_value="cmk-retry")
    client.schedule_key_deletion = AsyncMock(side_effect=RuntimeError("provider down"))

    with pytest.raises(RuntimeError):
        await provisioner.deprovision(_TENANT)

    failed = await store.find_retirement("cmk-retry")
    assert failed is not None and failed.consumed is False

    client.schedule_key_deletion = AsyncMock()
    await provisioner.deprovision(_TENANT)

    client.schedule_key_deletion.assert_awaited_once_with("cmk-retry", pending_window_days=30)
    consumed = await store.find_retirement("cmk-retry")
    assert consumed is not None and consumed.consumed is True


async def test_gcp_and_yc_provider_failure_releases_and_retries_deletion() -> None:
    gcp_client, gcp = _gcp(allow_deletion=True, retirement_proof=_proof_ok)
    gcp_client.destroy_crypto_key_versions = AsyncMock(side_effect=RuntimeError("down"))
    with pytest.raises(RuntimeError):
        await gcp.deprovision(_TENANT)
    gcp_client.destroy_crypto_key_versions = AsyncMock(return_value=1)
    await gcp.deprovision(_TENANT)
    gcp_client.destroy_crypto_key_versions.assert_awaited_once()

    yc_client, _, yc = _yc(allow_deletion=True, retirement_proof=_proof_ok)
    yc_client.find_key_id_by_name = AsyncMock(return_value="abj-retry")
    yc_client.delete_key = AsyncMock(side_effect=RuntimeError("down"))
    with pytest.raises(RuntimeError):
        await yc.deprovision(_TENANT)
    yc_client.delete_key = AsyncMock()
    await yc.deprovision(_TENANT)
    yc_client.delete_key.assert_awaited_once_with("abj-retry")


async def test_composite_teardown_continues_when_the_key_is_kept_pending() -> None:
    from forze.application.contracts.tenancy import CompositeTenantProvisioner

    client, provisioner = _aws(allow_deletion=True, retirement_proof=_proof_no)
    client.find_key_id_by_alias = AsyncMock(return_value="cmk-123")
    other_called: list[TenantIdentity] = []

    async def other(tenant: TenantIdentity) -> None:
        other_called.append(tenant)

    from forze.application.contracts.tenancy import FunctionTenantProvisioner

    composite = CompositeTenantProvisioner(
        provisioners=(
            FunctionTenantProvisioner(
                on_provision=lambda t: other(t), on_deprovision=lambda t: other(t)
            ),
            provisioner,
        )
    )
    await composite.deprovision(_TENANT)

    assert other_called == [_TENANT]
    client.schedule_key_deletion.assert_not_awaited()


def test_all_three_satisfy_the_provisioner_port() -> None:
    _, aws = _aws()
    _, gcp = _gcp()
    _, _, yc = _yc()

    for provisioner in (aws, gcp, yc):
        assert isinstance(provisioner, TenantProvisionerPort)


async def test_aws_retry_skips_schedule_when_key_is_already_pending_deletion() -> None:
    client, provisioner = _aws(allow_deletion=True, retirement_proof=_proof_ok)
    client.find_key_id_by_alias = AsyncMock(return_value="cmk-123")
    client.describe_key_state = AsyncMock(return_value="PendingDeletion")
    client.schedule_key_deletion = AsyncMock(side_effect=RuntimeError("KMSInvalidStateException"))

    await provisioner.deprovision(_TENANT)

    client.describe_key_state.assert_awaited_once_with("cmk-123")
    client.schedule_key_deletion.assert_not_awaited()
    client.delete_alias.assert_awaited_once()


async def test_aws_describe_key_state_failure_releases_claim_for_retry() -> None:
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
    key_id = "cmk-desc"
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
    client, provisioner = _aws(allow_deletion=True, retirement_proof=build_retirement_proof(store))
    client.find_key_id_by_alias = AsyncMock(return_value=key_id)
    client.describe_key_state = AsyncMock(side_effect=RuntimeError("describe down"))

    with pytest.raises(RuntimeError):
        await provisioner.deprovision(_TENANT)

    failed = await store.find_retirement(key_id)
    assert failed is not None
    assert failed.claimed is False
    assert failed.pending_retirement is True

    client.describe_key_state = AsyncMock(return_value="Enabled")
    await provisioner.deprovision(_TENANT)
    client.schedule_key_deletion.assert_awaited_once()
    consumed = await store.find_retirement(key_id)
    assert consumed is not None and consumed.consumed is True
