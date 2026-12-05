"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any

import pytest
from temporalio.client import TLSConfig

from forze.base.exceptions import CoreException
from forze_temporal.kernel.client.value_objects import TemporalConfig
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(TemporalConfig, "encrypt_payloads"),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)


@pytest.mark.parametrize("value", ["false", 0, None], ids=repr)
def test_temporal_tls_takes_a_bool_or_a_tls_config(value: object) -> None:
    with pytest.raises(
        CoreException,
        match=f"tls must be True, False or a TLSConfig, not {type(value).__name__}",
    ):
        TemporalConfig(tls=value)

    for accepted in (True, False, TLSConfig()):
        TemporalConfig(tls=accepted)
