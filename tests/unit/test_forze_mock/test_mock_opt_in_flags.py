"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze_mock import MockDepsModule, MockState
from forze_mock.adapters.identity.authn import MockReauthenticationPort
from forze_mock.adapters.identity.authz import (
    MockAuthzDecisionPort,
    MockAuthzScopePort,
    MockDelegationPort,
)
from forze_mock.execution.configs import MockRouteConfig
from forze_mock.server.declaration import ControlPlane
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(
            MockReauthenticationPort,
            "acknowledge_no_lockout",
            state=MockState(),
            lockout=MagicMock(),
        ),
        flag_case(MockDelegationPort, "allow_by_default", state=MockState()),
        flag_case(MockAuthzDecisionPort, "allow_by_default"),
        flag_case(MockAuthzScopePort, "allow_sensitive_by_default"),
        flag_case(MockDepsModule, "acknowledge_no_lockout"),
        flag_case(ControlPlane, "enabled"),
        flag_case(MockRouteConfig, "tenant_aware"),
        flag_case(MockRouteConfig, "rls"),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
