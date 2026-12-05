"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze_fastapi.middlewares.invocation import InvocationMetadataMiddleware
from forze_fastapi.middlewares.security import SecurityContextMiddleware
from forze_fastapi.security.value_objects import CookieCsrf
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required"),
    [
        flag_case(
            InvocationMetadataMiddleware,
            "allow_raw_websockets",
            app=MagicMock(),
            ctx_dep=MagicMock(),
        ),
        flag_case(
            SecurityContextMiddleware,
            "trust_tenant_header",
            app=MagicMock(),
            ctx_dep=MagicMock(),
            authn=MagicMock(),
            when_multiple_credentials="reject",
        ),
        flag_case(
            SecurityContextMiddleware,
            "allow_raw_websockets",
            app=MagicMock(),
            ctx_dep=MagicMock(),
            authn=MagicMock(),
            when_multiple_credentials="reject",
        ),
        flag_case(CookieCsrf, "allow_missing_origin"),
    ],
)
def test_flag_takes_only_a_bool(cls: Any, flag: str, required: dict[str, Any]) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required)
