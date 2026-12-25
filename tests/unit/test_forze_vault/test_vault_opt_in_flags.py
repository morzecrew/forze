"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest
from pydantic import SecretStr

from forze.base.exceptions import CoreException, ExceptionKind
from forze_vault.adapters.tenant_provisioner import VaultTransitTenantProvisioner
from forze_vault.kernel.client.value_objects import VaultConfig
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case
from tests.support.retirement_proof import LifecycleProof

pytestmark = pytest.mark.unit

# ----------------------- #


_proof = LifecycleProof()


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(
            VaultTransitTenantProvisioner,
            "allow_deletion",
            client=MagicMock(),
            directory=MagicMock(),
            retirement_proof=_proof,
        ),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)


@pytest.mark.parametrize("verify", [0, None], ids=repr)
def test_vault_verify_takes_a_bool_or_a_path(verify: object) -> None:
    with pytest.raises(
        CoreException,
        match=f"verify must be True, False or a CA bundle path, not {type(verify).__name__}",
    ) as caught:
        VaultConfig(url="https://vault.example:8200", token=SecretStr("t"), verify=verify)

    assert caught.value.kind is ExceptionKind.CONFIGURATION

    for accepted in (True, False, "/etc/ssl/vault-ca.pem"):
        VaultConfig(url="https://vault.example:8200", token=SecretStr("t"), verify=accepted)
