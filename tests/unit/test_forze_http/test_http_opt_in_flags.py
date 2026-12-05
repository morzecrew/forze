"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any

import pytest

from forze_http.execution.deps.configs import HttpServiceConfig
from forze_http.kernel.client.value_objects import HttpConfig
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(HttpConfig, "follow_redirects"),
        flag_case(
            HttpServiceConfig,
            "egress_sensitive",
            base_url="https://api.example",
            acknowledge_data_egress=True,
        ),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
