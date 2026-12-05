"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze.application.contracts.authn import AuthnSpec
from forze_fastapi.middlewares.address import TrustedProxies
from forze_fastapi.middlewares.edge import SecureHeaders
from forze_fastapi.middlewares.invocation import InvocationMetadataMiddleware
from forze_fastapi.middlewares.security import SecurityContextMiddleware
from forze_fastapi.security import AuthnRequirement, HeaderTokenAuthn
from forze_fastapi.security.cookies import AuthnCookieCarrier
from forze_fastapi.security.value_objects import CookieCsrf
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #

_HEADER = HeaderTokenAuthn(
    authn_spec=AuthnSpec(name="main", enabled_methods=frozenset({"token"})),
    header_name="Authorization",
)


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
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
        flag_case(SecureHeaders, "content_type_options"),
        flag_case(AuthnCookieCarrier, "secure"),
        flag_case(AuthnCookieCarrier, "strip_body_tokens"),
        flag_case(AuthnRequirement, "required", ingress=(_HEADER,)),
        flag_case(TrustedProxies, "unix"),
        flag_case(
            InvocationMetadataMiddleware,
            "bind_deadline_from_header",
            app=MagicMock(),
            ctx_dep=MagicMock(),
        ),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
