"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze_postgres.adapters.tenant_provisioner import PostgresSchemaTenantProvisioner
from forze_postgres.execution.deps.configs.durable import PostgresDurableRunConfig
from forze_postgres.execution.deps.configs.rotating_credentials import (
    PostgresRotatingCredentialsConfig,
)
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(
            PostgresRotatingCredentialsConfig,
            "acknowledge_plaintext",
            relation=("public", "creds"),
            exchanger=MagicMock(),
        ),
        flag_case(PostgresDurableRunConfig, "admin", relation=("public", "runs")),
        flag_case(
            PostgresSchemaTenantProvisioner,
            "drop_on_deprovision",
            client=MagicMock(),
            schema="tenant",
        ),
        flag_case(
            PostgresRotatingCredentialsConfig,
            "encrypt",
            relation=("public", "creds"),
            exchanger=MagicMock(),
            acknowledge_plaintext=True,
        ),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
