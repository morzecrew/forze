from enum import StrEnum

# ----------------------- #


class AuthnResourceName(StrEnum):
    """Authn resource name."""

    PASSWORD_ACCOUNTS = "authn_password_accounts"  # nosec B105
    API_KEY_ACCOUNTS = "authn_api_key_accounts"
    PASSWORD_INVITES = "authn_password_invites"  # nosec B105
    PASSWORD_RESETS = "authn_password_resets"  # nosec B105
    TOKEN_SESSIONS = "authn_token_sessions"  # nosec B105
    IDENTITY_MAPPINGS = "authn_identity_mappings"
    CHALLENGES = "authn_challenges"
    TOTP_CREDENTIALS = "authn_totp_credentials"
    RECOVERY_CODES = "authn_recovery_codes"
    WEBAUTHN_CREDENTIALS = "authn_webauthn_credentials"


# Document spec names used during authentication bootstrap. These reads must not rely on
# ``tenant_aware=True`` predicate injection before :class:`~forze.application.contracts.tenancy.TenantIdentity`
# is bound (configure Postgres/Mongo deps accordingly).
AUTHN_TENANT_UNAWARE_DOCUMENT_SPEC_NAMES = frozenset(
    {
        AuthnResourceName.PASSWORD_ACCOUNTS,
        AuthnResourceName.API_KEY_ACCOUNTS,
        AuthnResourceName.PASSWORD_INVITES,
        AuthnResourceName.PASSWORD_RESETS,
        AuthnResourceName.TOKEN_SESSIONS,
        AuthnResourceName.IDENTITY_MAPPINGS,
        AuthnResourceName.CHALLENGES,
        AuthnResourceName.TOTP_CREDENTIALS,
        AuthnResourceName.RECOVERY_CODES,
        AuthnResourceName.WEBAUTHN_CREDENTIALS,
    }
)
