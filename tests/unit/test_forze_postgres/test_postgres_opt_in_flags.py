"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze.base.exceptions import CoreException
from forze_postgres.adapters.rotation_target import PostgresRotationTarget
from forze_postgres.adapters.tenant_provisioner import PostgresSchemaTenantProvisioner
from forze_postgres.execution.deps.configs.dlock import PostgresDistributedLockConfig
from forze_postgres.execution.deps.configs.document import PostgresReadOnlyDocumentConfig
from forze_postgres.execution.deps.configs.durable import (
    PostgresDurableRunConfig,
    PostgresDurableStepConfig,
)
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
        flag_case(PostgresDurableStepConfig, "encrypt", relation=("public", "steps")),
        flag_case(PostgresDurableRunConfig, "encrypt", relation=("public", "runs")),
        flag_case(PostgresReadOnlyDocumentConfig, "rls", read=("public", "docs")),
        flag_case(PostgresDistributedLockConfig, "tenant_global", relation=("public", "locks")),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)


@pytest.mark.parametrize("value", ["false", 0, None], ids=repr)
def test_single_role_degraded_takes_only_a_bool(value: object) -> None:
    with pytest.raises(
        CoreException,
        match=f"single_role_degraded must be True or False, not {type(value).__name__}",
    ):
        PostgresRotationTarget(secrets=MagicMock(), client=MagicMock(), single_role_degraded=value)
