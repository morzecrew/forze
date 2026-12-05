"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze.base.exceptions import CoreException
from forze_mongo.adapters.rotation_target import MongoRotationTarget
from forze_mongo.adapters.tenant_provisioner import MongoDatabaseTenantProvisioner
from forze_mongo.execution.deps.configs.durable import MongoDurableRunConfig, MongoDurableStepConfig
from forze_mongo.execution.deps.configs.rotating_credentials import MongoRotatingCredentialsConfig
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(
            MongoRotatingCredentialsConfig,
            "acknowledge_plaintext",
            collection=("app", "creds"),
            exchanger=MagicMock(),
        ),
        flag_case(MongoDurableRunConfig, "admin", collection=("app", "runs")),
        flag_case(
            MongoDatabaseTenantProvisioner,
            "drop_on_deprovision",
            client=MagicMock(),
            database=lambda tenant: f"t_{tenant}",
        ),
        flag_case(
            MongoRotatingCredentialsConfig,
            "encrypt",
            collection=("app", "creds"),
            exchanger=MagicMock(),
            acknowledge_plaintext=True,
        ),
        flag_case(MongoDurableStepConfig, "encrypt", collection=("app", "steps")),
        flag_case(MongoDurableRunConfig, "encrypt", collection=("app", "runs")),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)


@pytest.mark.parametrize("value", ["false", 0, None], ids=repr)
def test_single_user_degraded_takes_only_a_bool(value: object) -> None:
    with pytest.raises(
        CoreException,
        match=f"single_user_degraded must be True or False, not {type(value).__name__}",
    ):
        MongoRotationTarget(secrets=MagicMock(), client=MagicMock(), single_user_degraded=value)
