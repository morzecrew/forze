"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any

import pytest

from forze_redis.execution.deps.configs import RedisDistributedLockConfig, RedisPubSubConfig
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(RedisDistributedLockConfig, "tenant_global", namespace="locks"),
        flag_case(RedisPubSubConfig, "tenant_global"),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
