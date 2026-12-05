"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze_socketio.gateway import RealtimeGateway
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case, optional_flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(RealtimeGateway, "bind_tenant_from_headers", sio=MagicMock(), source=MagicMock()),
        optional_flag_case(RealtimeGateway, "require_tenant", sio=MagicMock(), source=MagicMock()),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
