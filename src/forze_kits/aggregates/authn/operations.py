"""Authn operation kernel suffixes for usecase registration and resolution."""

from enum import StrEnum
from typing import final

# ----------------------- #


@final
class AuthnKernelOp(StrEnum):
    """Kernel segments (suffix only) for authentication usecase keys."""

    PASSWORD_LOGIN = "password_login"  # nosec B105 # skipcq: SCT-A000
    """Authenticate with password credentials and issue a fresh token pair."""

    REFRESH_TOKENS = "refresh_tokens"
    """Rotate a refresh token into a fresh access/refresh pair."""

    LOGOUT = "logout"
    """Revoke all sessions for the currently authenticated identity."""

    LOGOUT_BY_REFRESH_TOKEN = "logout_by_refresh_token"  # nosec B105 # skipcq: SCT-A000
    """Revoke what :attr:`LOGOUT` revokes, for the principal of a live refresh token (cookie-mode
    logout without a usable access cookie)."""

    REAUTHENTICATE = "reauthenticate"
    """Check a factor again for the current session and rotate it with a fresh ``auth_time``
    (registered only with ``AuthnSpec.mfa.reauthentication``)."""

    REAUTHENTICATE_BEGIN = "reauthenticate_begin"
    """Start a passkey check of the current session's principal for :attr:`REAUTHENTICATE`
    (registered with ``AuthnSpec.mfa.reauthentication`` on a route with passkeys)."""

    CHANGE_PASSWORD = "change_password"  # nosec B105 # skipcq: SCT-A000
    """Change the password of the currently authenticated identity."""

    REQUEST_PASSWORD_RESET = "request_password_reset"  # nosec B105
    """Request a self-service password reset for a login (uniform ack, no enumeration)."""

    RESET_PASSWORD = "reset_password"  # nosec B105 # skipcq: SCT-A000
    """Consume a single-use reset token and set a new password."""

    DEACTIVATE_PRINCIPAL = "deactivate_principal"
    """Deactivate a principal for the application (policy, sessions, credentials) (admin;
    registered only behind the app's guards)."""

    ISSUE_API_KEY = "issue_api_key"  # nosec B105 # skipcq: SCT-A000
    """Issue an API key for the currently authenticated identity (secret once)."""

    LIST_API_KEYS = "list_api_keys"  # nosec B105 # skipcq: SCT-A000
    """List the currently authenticated identity's API keys (non-secret descriptors)."""

    REVOKE_API_KEY = "revoke_api_key"  # nosec B105 # skipcq: SCT-A000
    """Revoke one of the currently authenticated identity's API keys."""

    LIST_PRINCIPAL_API_KEYS = "list_principal_api_keys"  # nosec B105 # skipcq: SCT-A000
    """List any principal's API keys (admin; registered only behind the app's guards)."""

    REVOKE_PRINCIPAL_API_KEY = "revoke_principal_api_key"  # nosec B105 # skipcq: SCT-A000
    """Revoke any principal's API key (admin; registered only behind the app's guards)."""

    TOTP_ENROL = "totp_enrol"
    """Start a TOTP enrolment for the current identity (the secret returned once)."""

    TOTP_CONFIRM = "totp_confirm"
    """Confirm the current identity's TOTP enrolment with a first code."""

    TOTP_DISABLE = "totp_disable"
    """Delete the current identity's TOTP credential (needs a recent factor check)."""

    TOTP_RESET = "totp_reset"
    """Delete any principal's TOTP credential (admin; registered only behind the app's guards)."""

    GENERATE_RECOVERY_CODES = "generate_recovery_codes"
    """Replace the current identity's recovery codes (shown once; needs a recent factor check)."""

    COUNT_RECOVERY_CODES = "count_recovery_codes"
    """Count the current identity's unused recovery codes."""

    MFA_CHALLENGE = "mfa_challenge"
    """Start what a pending login needs before its second factor: a passkey assertion, or on an
    enrolment ticket a TOTP enrolment or a passkey registration (registered only with
    ``AuthnSpec.mfa.mode`` other than ``off``)."""

    MFA_VERIFY = "mfa_verify"
    """Complete a pending login with its second factor and issue a token pair (registered only
    with ``AuthnSpec.mfa.mode`` other than ``off``)."""

    WEBAUTHN_REGISTER_BEGIN = "webauthn_register_begin"
    """Start registering a passkey for the current identity (registered on a route that enables
    or offers ``webauthn``)."""

    WEBAUTHN_REGISTER_FINISH = "webauthn_register_finish"
    """Store the passkey the current identity's registration ceremony created."""

    WEBAUTHN_LOGIN_BEGIN = "webauthn_login_begin"
    """Start a passkey login (registered on a route that enables ``webauthn``)."""

    WEBAUTHN_LOGIN_FINISH = "webauthn_login_finish"
    """Authenticate with a passkey assertion and issue a token pair, or a ticket for a second
    factor."""

    LIST_WEBAUTHN_CREDENTIALS = "list_webauthn_credentials"
    """List the current identity's passkeys (non-secret descriptors)."""

    RENAME_WEBAUTHN_CREDENTIAL = "rename_webauthn_credential"
    """Set the label of one of the current identity's passkeys."""

    REVOKE_WEBAUTHN_CREDENTIAL = "revoke_webauthn_credential"
    """Revoke one of the current identity's passkeys (needs a recent factor check)."""

    LIST_PRINCIPAL_WEBAUTHN_CREDENTIALS = "list_principal_webauthn_credentials"
    """List any principal's passkeys (admin; registered only behind the app's guards)."""

    REVOKE_PRINCIPAL_WEBAUTHN_CREDENTIAL = "revoke_principal_webauthn_credential"
    """Revoke any principal's passkey (admin; registered only behind the app's guards)."""
