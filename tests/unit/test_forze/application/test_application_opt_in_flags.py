"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock

import pytest

from forze.application.contracts.authn.specs import MfaPolicy
from forze.application.contracts.authz.specs import AuthzSpec
from forze.application.contracts.inventory.reconcile import InventoryRouteGuard
from forze.application.contracts.resilience.value_objects import (
    BackoffStrategy,
    ResiliencePolicy,
    RetryStrategy,
)
from forze.application.execution import ExecutionRuntime
from forze.application.execution.realtime.delivery import RealtimeDelivery
from forze.application.execution.realtime.writer import RealtimeMailboxWriter
from forze.application.integrations.sandbox.process import SubprocessSandboxConfig
from forze.base.exceptions import ExceptionKind
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case, optional_flag_case

pytestmark = pytest.mark.unit

# ----------------------- #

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
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
