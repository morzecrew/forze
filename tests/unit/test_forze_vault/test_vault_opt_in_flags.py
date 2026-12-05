"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze_vault.adapters.tenant_provisioner import VaultTransitTenantProvisioner
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required"),
    [
        flag_case(
            VaultTransitTenantProvisioner,
            "allow_deletion",
            client=MagicMock(),
            directory=MagicMock(),
        ),
    ],
)
def test_flag_takes_only_a_bool(cls: Any, flag: str, required: dict[str, Any]) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required)
