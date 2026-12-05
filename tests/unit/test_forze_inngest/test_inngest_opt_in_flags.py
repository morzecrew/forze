"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any

import pytest

from forze_inngest.kernel.client.config import InngestConfig
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, optional_flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [optional_flag_case(InngestConfig, "is_production")],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
