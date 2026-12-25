"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze_kms.aws.adapters.tenant_provisioner import AwsKmsTenantProvisioner
from forze_kms.gcp.adapters.tenant_provisioner import GcpKmsTenantProvisioner
from forze_kms.gcp.kernel.client.client import GcpKmsClient
from forze_kms.yc.adapters.tenant_provisioner import YcKmsTenantProvisioner
from tests.support.retirement_proof import LifecycleProof
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


_proof = LifecycleProof()


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(
            AwsKmsTenantProvisioner,
            "allow_deletion",
            client=MagicMock(),
            directory=MagicMock(),
            retirement_proof=_proof,
        ),
        flag_case(
            GcpKmsTenantProvisioner,
            "allow_deletion",
            client=MagicMock(),
            directory=MagicMock(),
            retirement_proof=_proof,
        ),
        flag_case(
            YcKmsTenantProvisioner,
            "allow_deletion",
            client=MagicMock(),
            directory=MagicMock(),
            retirement_proof=_proof,
        ),
        flag_case(GcpKmsClient, "allow_insecure_emulator"),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
