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
    """Start what a pending login needs before its second factor: on an enrolment ticket, a TOTP
    enrolment (registered only with ``AuthnSpec.mfa.mode`` other than ``off``)."""

    MFA_VERIFY = "mfa_verify"
    """Complete a pending login with its second factor and issue a token pair (registered only
    with ``AuthnSpec.mfa.mode`` other than ``off``)."""
