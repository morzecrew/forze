"""Flags that control a guarantee accept only ``True`` or ``False``."""

import importlib
import sys
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock

import pytest
from pydantic import BaseModel

from forze.application.contracts.authn.specs import MfaPolicy
from forze.application.contracts.authz.specs import AuthzSpec
from forze.application.contracts.crypto.field_encryption import FieldEncryption
from forze.application.contracts.dlock.specs import DistributedLockSpec
from forze.application.contracts.document.specs import DocumentSpec
from forze.application.contracts.durable.function.specs import DurableFunctionEventSpec
from forze.application.contracts.dynamic_read.specs import DynamicReadSpec
from forze.application.contracts.http.specs import HttpOperationSpec
from forze.application.contracts.idempotency.specs import IdempotencySpec
from forze.application.contracts.inference.specs import InferenceSpec
from forze.application.contracts.inventory.reconcile import InventoryRouteGuard
from forze.application.contracts.outbox.specs import OutboxSpec
from forze.application.contracts.resilience.value_objects import (
    BackoffStrategy,
    ResiliencePolicy,
    RetryStrategy,
)
from forze.application.contracts.search.specs import SearchSpec
from forze.application.contracts.storage.specs import StorageSpec
from forze.application.contracts.stream.specs import StreamSpec
from forze.application.contracts.tenancy.integration_config import TenantAwareIntegrationConfig
from forze.application.execution import ExecutionRuntime
from forze.application.execution.realtime.delivery import RealtimeDelivery
from forze.application.execution.realtime.writer import RealtimeMailboxWriter
from forze.application.hooks.authz.plans import AuthzDocumentScopeWrap
from forze.application.integrations.sandbox.process import SubprocessSandboxConfig
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.serialization import PydanticModelCodec
from forze.domain.models import ReadDocument
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case, optional_flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


class _Payload(BaseModel):
    title: str = ""


_RETRY = RetryStrategy(
    max_attempts=2,
    backoff=BackoffStrategy(base=timedelta(milliseconds=10), max=timedelta(seconds=1)),
    retry_on=frozenset({ExceptionKind.INFRASTRUCTURE}),
)


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(InventoryRouteGuard, "allow_unregistered", catalogued=frozenset()),
        flag_case(ExecutionRuntime, "allow_unregistered"),
        flag_case(
            SubprocessSandboxConfig,
            "acknowledge_network_egress",
            provenance="trusted",
            wall_clock_ceiling=timedelta(seconds=10),
            max_output_bytes=1024,
        ),
        flag_case(RealtimeDelivery, "bind_tenant_from_headers", tenant_unbound=MagicMock()),
        flag_case(
            RealtimeMailboxWriter,
            "bind_tenant_from_headers",
            source=MagicMock(),
            dedup=MagicMock(),
            mailbox_factory=MagicMock(),
        ),
        flag_case(AuthzSpec, "enforce_principal_active", name="authz"),
        flag_case(MfaPolicy, "passkey_uv_satisfies_mfa"),
        flag_case(ResiliencePolicy, "fail_open_on_store_error", name="p", strategies=(_RETRY,)),
        optional_flag_case(RealtimeDelivery, "require_tenant", tenant_unbound=MagicMock()),
        optional_flag_case(
            RealtimeMailboxWriter,
            "require_tenant",
            source=MagicMock(),
            dedup=MagicMock(),
            mailbox_factory=MagicMock(),
        ),
        flag_case(AuthzSpec, "enforce_delegation_grant", name="authz"),
        flag_case(FieldEncryption, "binds_record_id"),
        flag_case(FieldEncryption, "reject_plaintext"),
        flag_case(DistributedLockSpec, "requires_fencing_token", name="lock"),
        flag_case(DistributedLockSpec, "requires_fence_advance", name="lock"),
        flag_case(DocumentSpec, "sensitive", name="doc", read=ReadDocument),
        flag_case(SearchSpec, "sensitive", name="search", model_type=ReadDocument, fields=["id"]),
        flag_case(IdempotencySpec, "encrypt_result", name="idem"),
        flag_case(
            DurableFunctionEventSpec, "encrypt", name="event", codec=PydanticModelCodec(_Payload)
        ),
        flag_case(DynamicReadSpec, "capture_statements", name="widgets"),
        flag_case(InferenceSpec, "capture_inputs", name="scorer", input=_Payload, output=_Payload),
        flag_case(
            HttpOperationSpec,
            "sends_credential",
            name="get",
            method="GET",
            path="/",
            args_type=None,
            return_type=_Payload,
        ),
        flag_case(
            OutboxSpec, "require_transaction", name="events", codec=PydanticModelCodec(_Payload)
        ),
        flag_case(
            StreamSpec, "requires_transactions", name="stream", codec=PydanticModelCodec(_Payload)
        ),
        flag_case(StorageSpec, "direct_transfer", name="files"),
        flag_case(TenantAwareIntegrationConfig, "tenant_aware"),
        flag_case(
            AuthzDocumentScopeWrap,
            "explain_empty",
            spec=AuthzSpec(name="authz"),
            document_name="notes",
            operation="list",
        ),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)


_TENANT_AWARE_CONFIG_MODULES = (
    "forze.application.contracts.outbox.integration_config",
    "forze_bigquery.execution.deps.configs",
    "forze_clickhouse.execution.deps.configs",
    "forze_duckdb.execution.deps.configs",
    "forze_firestore.execution.deps.configs",
    "forze_gcs.execution.deps.configs",
    "forze_http.execution.deps.configs",
    "forze_inference.http.execution.deps.configs",
    "forze_inference.http.execution.deps.embeddings",
    "forze_inference.http.execution.deps.rerank",
    "forze_inference.sagemaker.execution.deps.configs",
    "forze_kafka.execution.deps.configs",
    "forze_localfs.execution.deps.module",
    "forze_meilisearch.execution.deps.configs",
    "forze_mongo.execution.deps.configs.counter",
    "forze_mongo.execution.deps.configs.document",
    "forze_mongo.execution.deps.configs.durable",
    "forze_mongo.execution.deps.configs.idempotency",
    "forze_mongo.execution.deps.configs.inbox",
    "forze_mongo.execution.deps.configs.outbox",
    "forze_mongo.execution.deps.configs.rotating_credentials",
    "forze_mongo.execution.deps.configs.search",
    "forze_neo4j.execution.deps.configs.graph",
    "forze_postgres.execution.deps.configs.analytics",
    "forze_postgres.execution.deps.configs.counter",
    "forze_postgres.execution.deps.configs.dlock",
    "forze_postgres.execution.deps.configs.document",
    "forze_postgres.execution.deps.configs.durable",
    "forze_postgres.execution.deps.configs.dynamic_read",
    "forze_postgres.execution.deps.configs.federated",
    "forze_postgres.execution.deps.configs.hub",
    "forze_postgres.execution.deps.configs.idempotency",
    "forze_postgres.execution.deps.configs.inbox",
    "forze_postgres.execution.deps.configs.outbox",
    "forze_postgres.execution.deps.configs.procedure",
    "forze_postgres.execution.deps.configs.rotating_credentials",
    "forze_postgres.execution.deps.configs.search",
    "forze_rabbitmq.execution.deps.configs",
    "forze_redis.execution.deps.configs",
    "forze_s3.execution.deps.configs",
    "forze_sqs.execution.deps.configs",
    "forze_temporal.execution.deps.configs",
)


def _tenant_aware_configs() -> list[type[TenantAwareIntegrationConfig]]:
    for module in _TENANT_AWARE_CONFIG_MODULES:
        importlib.import_module(module)

    found: list[type[TenantAwareIntegrationConfig]] = []
    pending = [TenantAwareIntegrationConfig]

    while pending:
        for sub in pending.pop().__subclasses__():
            pending.append(sub)

            if sub not in found and sub.__module__.startswith("forze") and _is_live(sub):
                found.append(sub)

    return found


def _is_live(cls: type) -> bool:
    # A slotted attrs class replaces the class it decorates. The replaced one stays in
    # `__subclasses__()` until the garbage collector reaches it, and its methods' `super()`
    # cells point at the replacement, so only the class its module exports is real.
    return getattr(sys.modules[cls.__module__], cls.__qualname__, None) is cls


@pytest.mark.parametrize("cls", _tenant_aware_configs(), ids=lambda cls: cls.__name__)
def test_every_integration_config_checks_tenant_aware(
    cls: type[TenantAwareIntegrationConfig],
) -> None:
    """A subclass's own post-init reaches the base check before it reads anything else."""

    config = object.__new__(cls)
    object.__setattr__(config, "tenant_aware", "false")

    with pytest.raises(CoreException, match="tenant_aware must be True or False, not str"):
        config.__attrs_post_init__()
