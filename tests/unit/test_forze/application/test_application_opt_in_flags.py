"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock

import pytest

from forze.application.contracts.inventory.reconcile import InventoryRouteGuard
from forze.application.execution import ExecutionRuntime
from forze.application.execution.realtime.delivery import RealtimeDelivery
from forze.application.execution.realtime.writer import RealtimeMailboxWriter
from forze.application.integrations.sandbox.process import SubprocessSandboxConfig
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required"),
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
    ],
)
def test_flag_takes_only_a_bool(cls: Any, flag: str, required: dict[str, Any]) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required)
