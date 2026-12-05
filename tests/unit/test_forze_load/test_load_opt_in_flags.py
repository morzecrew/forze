"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any

import pytest

from forze_load.plan import LoadPlan
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(
            LoadPlan, "allow_writes", base_url="http://127.0.0.1:8000", principals=(), scenarios=()
        ),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
