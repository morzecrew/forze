"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest
from pydantic import SecretStr

from forze.application.contracts.document import DocumentSpec
from forze_identity.authn.adapters.mfa import MfaAdapter
from forze_identity.authn.adapters.password_lifecycle import PasswordLifecycleAdapter
from forze_identity.authn.adapters.password_reset import PasswordResetAdapter
from forze_identity.authn.adapters.reauthentication import ReauthenticationAdapter
from forze_identity.authn.domain.models.account import ReadPasswordAccount
from forze_identity.authn.domain.models.identity_mapping import ReadIdentityMapping
from forze_identity.authn.domain.models.reset import ReadPasswordReset
from forze_identity.authn.domain.models.session import ReadSession
from forze_identity.authn.execution.deps.deps import (
    ConfigurableArgon2PasswordVerifier,
    ConfigurableMappingTableResolver,
    ConfigurableMfa,
    ConfigurablePasswordLifecycle,
    ConfigurablePasswordReset,
    ConfigurableReauthentication,
)
from forze_identity.authn.execution.deps.module import AuthnDepsModule
from forze_identity.authn.resolvers.mapping_table import MappingTableResolver
from forze_identity.authn.services import ResetTokenConfig, ResetTokenService
from forze_identity.authn.services.totp import TotpConfig
from forze_identity.authn.services.webauthn import WebAuthnConfig
from forze_identity.builtin.idp.google.config import GoogleOidcConfig
from forze_identity.builtin.idp.telegram.config import TelegramLoginOidcConfig
from forze_identity.oidc import BasicClientAuth, IntrospectionConfig
from forze_identity.oidc.preset import OidcIdpPreset
from forze_identity.oidc.verifier import OidcTokenVerifier
from forze_identity.tenancy.execution.deps.deps import ConfigurableTenantResolver
from forze_identity.tenancy.execution.deps.module import TenancyDepsModule
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


def _port(read: type) -> MagicMock:
    port = MagicMock()
    port.spec = DocumentSpec(name=f"s_{read.__name__.lower()}", read=read)
    return port


_MAPPINGS = MagicMock()
_MAPPINGS.spec = DocumentSpec(name="identity_mappings", read=ReadIdentityMapping)


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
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
        flag_case(
            PasswordLifecycleAdapter,
            "revoke_sessions_on_password_change",
            password_svc=MagicMock(),
            pa_qry=_port(ReadPasswordAccount),
            pa_cmd=_port(ReadPasswordAccount),
            eligibility=MagicMock(),
            session_qry=_port(ReadSession),
            session_cmd=_port(ReadSession),
        ),
        flag_case(
            PasswordResetAdapter,
            "revoke_sessions_on_reset",
            password_svc=MagicMock(),
            reset_svc=ResetTokenService(pepper=b"p" * 32, config=ResetTokenConfig()),
            pa_qry=_port(ReadPasswordAccount),
            pa_cmd=_port(ReadPasswordAccount),
            reset_qry=_port(ReadPasswordReset),
            reset_cmd=_port(ReadPasswordReset),
            eligibility=MagicMock(),
            session_qry=_port(ReadSession),
            session_cmd=_port(ReadSession),
        ),
        flag_case(
            ConfigurablePasswordLifecycle, "revoke_sessions_on_password_change", shared=MagicMock()
        ),
        flag_case(ConfigurablePasswordReset, "revoke_sessions_on_reset", shared=MagicMock()),
        flag_case(AuthnDepsModule, "revoke_sessions_on_password_change"),
        flag_case(AuthnDepsModule, "revoke_sessions_on_reset"),
        flag_case(
            IntrospectionConfig,
            "require_audience",
            endpoint="https://idp.example/oauth/introspect",
            issuer="https://idp.example",
            audience="api",
            client_auth=BasicClientAuth(client_id="rs", client_secret=SecretStr("rs-pass")),
        ),
        flag_case(
            OidcTokenVerifier,
            "enforce_issuer_and_audience",
            key_provider=MagicMock(),
            algorithms=("RS256",),
            issuer="https://idp.example",
            audience="api",
        ),
        flag_case(ConfigurableTenantResolver, "verify_tenant_active"),
        flag_case(TenancyDepsModule, "verify_tenant_active"),
        flag_case(
            WebAuthnConfig,
            "login_hints",
            rp_id="example.com",
            rp_name="App",
            origins=("https://example.com",),
        ),
        flag_case(ConfigurableArgon2PasswordVerifier, "rehash_on_login", shared=MagicMock()),
        flag_case(AuthnDepsModule, "password_rehash_on_login"),
        flag_case(GoogleOidcConfig, "require_nonce", client_id="app"),
        flag_case(
            TelegramLoginOidcConfig,
            "require_nonce",
            client_id="1",
            client_secret=SecretStr("s"),
            redirect_uri="https://app.example/cb",
        ),
        flag_case(
            OidcIdpPreset,
            "require_nonce",
            issuer="https://idp.example",
            jwks_uri="https://idp.example/jwks",
            audience="api",
        ),
        flag_case(
            OidcTokenVerifier,
            "require_nonce",
            key_provider=MagicMock(),
            issuer="https://idp.example",
            audience="api",
        ),
        flag_case(TenancyDepsModule, "detach_keeps_roles"),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
