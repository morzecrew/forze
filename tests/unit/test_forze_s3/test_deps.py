from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from forze.application.contracts.authn import AuthnIdentity
from forze.application.contracts.storage import (
    StorageCommandDepKey,
    StorageQueryDepKey,
    StorageSpec,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import Deps, InvocationMetadata
from forze.testing import unguarded
from forze_s3.adapters.storage import S3StorageAdapter
from forze_s3.execution.deps import (
    ConfigurableS3StorageCommand,
    ConfigurableS3StorageQuery,
    S3ClientDepKey,
    S3DepsModule,
    S3StorageConfig,
)
from forze_s3.kernel.client import DeferredS3Client, RoutedS3Client, S3Client
from tests.support.execution_context import (
    context_from_deps,
)


def test_rejects_mapping_config() -> None:
    with pytest.raises(TypeError, match="S3StorageConfig"):
        ConfigurableS3StorageQuery(config={"bucket": "test-bucket"})
    with pytest.raises(TypeError, match="S3StorageConfig"):
        ConfigurableS3StorageCommand(config={"bucket": "test-bucket"})


def test_s3_storage_factory_builds_adapter_without_tenant() -> None:
    s3_mock = Mock(spec=S3Client)
    deps = Deps.plain({S3ClientDepKey: s3_mock})
    context = context_from_deps(deps)

    query = ConfigurableS3StorageQuery(config=S3StorageConfig(bucket="test-bucket"))
    command = ConfigurableS3StorageCommand(config=S3StorageConfig(bucket="test-bucket"))

    for factory in (query, command):
        storage = factory(context, StorageSpec(name="route"))

        assert isinstance(storage, S3StorageAdapter)
        assert storage.client is s3_mock
        assert storage.bucket == "test-bucket"
        assert storage.tenant_aware is False


def test_s3_storage_factory_resolves_tenant_from_context() -> None:
    s3_mock = Mock(spec=S3Client)
    deps = Deps.plain({S3ClientDepKey: s3_mock})
    context = context_from_deps(deps)
    tid = uuid4()

    factory = ConfigurableS3StorageQuery(
        config=S3StorageConfig(bucket="tenant-bucket", tenant_aware=True),
    )

    metadata = InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4())
    with context.inv_ctx.bind(
        metadata=metadata,
        authn=AuthnIdentity(principal_id=uuid4()),
        tenant=TenantIdentity(tenant_id=tid),
    ):
        storage = factory(context, StorageSpec(name="x"))
        assert storage.tenant_provider().tenant_id == tid


def test_s3_deps_module_registers_expected_keys() -> None:
    s3_mock = Mock(spec=S3Client)
    module = S3DepsModule(
        client=s3_mock,
        storages={
            "module-bucket": S3StorageConfig(bucket="module-bucket"),
        },
    )

    deps = module()

    assert isinstance(deps, Deps)
    assert deps.exists(S3ClientDepKey)
    assert deps.exists(StorageQueryDepKey, route="module-bucket")
    assert deps.exists(StorageCommandDepKey, route="module-bucket")

    context = context_from_deps(deps)
    storage = unguarded(context.storage.command(StorageSpec(name="module-bucket")))

    assert isinstance(storage, S3StorageAdapter)
    assert storage.client is s3_mock
    assert storage.bucket == "module-bucket"


# ----------------------- #
# tenant-isolation tier validation


def _shared_client() -> object:
    # A plain S3Client mock is not a RoutedS3Client → derived tier comes from config.
    return Mock(spec=S3Client)


def test_required_dedicated_isolation_rejects_shared_client() -> None:
    from forze.base.exceptions import CoreException

    with pytest.raises(CoreException, match="s3_storage_tenancy_validation_failed"):
        S3DepsModule(
            client=_shared_client(),
            required_tenant_isolation="dedicated",
            storages={"r": S3StorageConfig(bucket="b", tenant_aware=True)},
        )


def test_namespace_floor_satisfied_by_per_tenant_bucket_resolver() -> None:
    # A dynamic (per-tenant) bucket resolver derives the "namespace" tier.
    S3DepsModule(
        client=_shared_client(),
        required_tenant_isolation="namespace",
        storages={"r": S3StorageConfig(bucket=lambda t: f"tenant-{t}")},
    )


def test_namespace_floor_rejects_static_bucket() -> None:
    from forze.base.exceptions import CoreException

    # Static bucket + tenant_aware path prefix is only "tagged" — below a "namespace" floor.
    with pytest.raises(CoreException, match="s3_storage_tenancy_validation_failed"):
        S3DepsModule(
            client=_shared_client(),
            required_tenant_isolation="namespace",
            storages={"r": S3StorageConfig(bucket="static", tenant_aware=True)},
        )


def test_no_isolation_floor_allows_any_wiring() -> None:
    S3DepsModule(
        client=_shared_client(),
        storages={"r": S3StorageConfig(bucket="static", tenant_aware=True)},
    )


# ----------------------- #
# per-storage clients


def _routed() -> RoutedS3Client:
    return RoutedS3Client(secrets=Mock(), secret_ref_for_tenant={}, tenant_provider=lambda: None)


def test_a_storage_uses_its_own_client() -> None:
    module_client = Mock(spec=S3Client)
    own = Mock(spec=S3Client)
    module = S3DepsModule(
        client=module_client,
        storages={
            "main": S3StorageConfig(bucket="main"),
            "mirror": S3StorageConfig(bucket="mirror", client=own),
        },
    )
    context = context_from_deps(module())

    assert unguarded(context.storage.command(StorageSpec(name="main"))).client is module_client
    assert unguarded(context.storage.command(StorageSpec(name="mirror"))).client is own


def test_a_module_whose_storages_all_name_a_client_needs_none() -> None:
    own = Mock(spec=S3Client)
    deps = S3DepsModule(storages={"r": S3StorageConfig(bucket="b", client=own)})()

    assert not deps.exists(S3ClientDepKey)
    storage = unguarded(context_from_deps(deps).storage.query(StorageSpec(name="r")))
    assert storage.client is own


def test_a_storage_without_a_client_in_a_module_without_one_is_refused() -> None:
    from forze.base.exceptions import CoreException

    with pytest.raises(CoreException, match="name no client"):
        S3DepsModule(
            storages={
                "with": S3StorageConfig(bucket="a", client=Mock(spec=S3Client)),
                "without": S3StorageConfig(bucket="b"),
            },
        )


def test_a_deferred_client_reaches_the_adapter_bound_to_the_call() -> None:
    deferred = DeferredS3Client(endpoint="http://e", credentials=AsyncMock())
    deps = S3DepsModule(storages={"r": S3StorageConfig(bucket="b", client=deferred)})()
    context = context_from_deps(deps)

    storage = unguarded(context.storage.command(StorageSpec(name="r")))

    assert storage.client is not deferred
    assert storage.client.owner is deferred  # type: ignore[attr-defined]
    assert storage.client.ctx is context  # type: ignore[attr-defined]


def test_a_storage_with_its_own_client_in_a_routed_module_is_not_dedicated() -> None:
    from forze.base.exceptions import CoreException

    # The routed module client alone meets a dedicated floor.
    S3DepsModule(
        client=_routed(),
        required_tenant_isolation="dedicated",
        storages={"r": S3StorageConfig(bucket="b")},
    )

    with pytest.raises(CoreException, match="s3_storage_tenancy_validation_failed") as caught:
        S3DepsModule(
            client=_routed(),
            required_tenant_isolation="dedicated",
            storages={
                "r": S3StorageConfig(bucket="b"),
                "mirror": S3StorageConfig(bucket="m", tenant_aware=True, client=_shared_client()),
            },
        )

    assert "mirror" in str(caught.value)


def test_a_storage_with_its_own_client_derives_namespace_from_its_bucket() -> None:
    S3DepsModule(
        client=_routed(),
        required_tenant_isolation="namespace",
        storages={
            "mirror": S3StorageConfig(bucket=lambda t: f"tenant-{t}", client=_shared_client()),
        },
    )


def test_a_routed_client_named_per_storage_is_refused() -> None:
    from forze.base.exceptions import CoreException

    with pytest.raises(CoreException, match="routed per tenant") as caught:
        S3DepsModule(
            client=_shared_client(),
            storages={"r": S3StorageConfig(bucket="b", client=_routed())},
        )

    assert caught.value.code == "s3_storage_tenancy_validation_failed"
