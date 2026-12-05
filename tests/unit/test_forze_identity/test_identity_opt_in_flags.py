"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze.application.contracts.document import DocumentSpec
from forze_identity.authn.adapters.mfa import MfaAdapter
from forze_identity.authn.adapters.reauthentication import ReauthenticationAdapter
from forze_identity.authn.domain.models.identity_mapping import ReadIdentityMapping
from forze_identity.authn.execution.deps.deps import (
    ConfigurableMappingTableResolver,
    ConfigurableMfa,
    ConfigurableReauthentication,
)
from forze_identity.authn.execution.deps.module import AuthnDepsModule
from forze_identity.authn.resolvers.mapping_table import MappingTableResolver
from forze_identity.authn.services.totp import TotpConfig
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #

_MAPPINGS = MagicMock()
_MAPPINGS.spec = DocumentSpec(name="identity_mappings", read=ReadIdentityMapping)


@pytest.mark.parametrize(
    ("cls", "flag", "required"),
    [
        flag_case(
            MfaAdapter,
            "acknowledge_no_lockout",
            route="main",
            policy=MagicMock(),
            challenges=MagicMock(),
            lockout=MagicMock(),
        ),
        flag_case(
            ReauthenticationAdapter,
            "acknowledge_no_lockout",
            knowledge=MagicMock(),
            lockout=MagicMock(),
        ),
        flag_case(ConfigurableReauthentication, "acknowledge_no_lockout", shared=MagicMock()),
        flag_case(ConfigurableMfa, "acknowledge_no_lockout", shared=MagicMock()),
        flag_case(ConfigurableMappingTableResolver, "provision_on_first_sight"),
        flag_case(MappingTableResolver, "provision_on_first_sight", qry=_MAPPINGS, cmd=MagicMock()),
        flag_case(AuthnDepsModule, "acknowledge_no_lockout"),
        flag_case(TotpConfig, "acknowledge_plaintext", issuer="app"),
        flag_case(TotpConfig, "acknowledge_no_lockout", issuer="app"),
    ],
)
def test_flag_takes_only_a_bool(cls: Any, flag: str, required: dict[str, Any]) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required)
