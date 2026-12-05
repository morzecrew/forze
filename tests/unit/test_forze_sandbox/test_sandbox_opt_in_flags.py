"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from datetime import timedelta
from typing import Any

import pytest

from forze_sandbox.container.kernel.config import ContainerSandboxConfig
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(
            ContainerSandboxConfig,
            "acknowledge_network_egress",
            provenance="trusted",
            image="python:3.13",
            wall_clock_ceiling=timedelta(seconds=10),
            max_output_bytes=1024,
        ),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
