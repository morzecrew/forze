"""Document specs for the authn plane.

The specs are backend-agnostic document contracts — the same models run on
Postgres, Mongo, Firestore, or the mock. Backends with a schema enforce the
column mapping at boot (type family and nullability per field, via the
backend's schema validation), so provisioning is copy-not-guess: the canonical
Postgres DDL lives in the docs recipe **"Provision identity tables on
Postgres"**, which mirrors the shapes forze's own integration tests validate
against. The mapping rule is mechanical either way: ``UUID`` → ``uuid``,
``str`` → ``text``, ``bool`` → ``boolean``, ``datetime`` → ``timestamptz``,
nested models → ``jsonb``; ``T | None`` nullable, required ``NOT NULL``.
"""

from forze.application.contracts.document import DocumentIndex, DocumentSpec

from ..domain.models.account import (
    ApiKeyAccount,
    CreateApiKeyAccountCmd,
    CreatePasswordAccountCmd,
    PasswordAccount,
    ReadApiKeyAccount,
    ReadPasswordAccount,
    UpdateApiKeyAccountCmd,
    UpdatePasswordAccountCmd,
)
from ..domain.models.factors import (
    AuthnChallenge,
    CreateAuthnChallengeCmd,
    CreateRecoveryCodeSetCmd,
    CreateTotpCredentialCmd,
    ReadAuthnChallenge,
    ReadRecoveryCodeSet,
    ReadTotpCredential,
    RecoveryCodeSet,
    TotpCredential,
    UpdateAuthnChallengeCmd,
    UpdateRecoveryCodeSetCmd,
    UpdateTotpCredentialCmd,
)
from ..domain.models.identity_mapping import (
    CreateIdentityMappingCmd,
    IdentityMapping,
    ReadIdentityMapping,
    UpdateIdentityMappingCmd,
)
from ..domain.models.invite import (
    CreatePasswordInviteCmd,
    PasswordInvite,
    ReadPasswordInvite,
    UpdatePasswordInviteCmd,
)
from ..domain.models.reset import (
    CreatePasswordResetCmd,
    PasswordReset,
    ReadPasswordReset,
    UpdatePasswordResetCmd,
)
from ..domain.models.session import (
    CreateSessionCmd,
    ReadSession,
    Session,
    UpdateSessionCmd,
)
from ..domain.models.webauthn import (
    CreateWebAuthnCredentialCmd,
    ReadWebAuthnCredential,
    UpdateWebAuthnCredentialCmd,
    WebAuthnCredential,
)
from .constants import AuthnResourceName

# ----------------------- #

# The read models below carry credential material (Argon2 password hashes, HMAC
# key/token digests), so the specs are marked ``sensitive`` — generated external
# surfaces (HTTP route generators, MCP tools/resources) refuse to project them.

password_account_spec = DocumentSpec(
    name=AuthnResourceName.PASSWORD_ACCOUNTS,
    read=ReadPasswordAccount,
    write={
        "domain": PasswordAccount,
        "create_cmd": CreatePasswordAccountCmd,
        "update_cmd": UpdatePasswordAccountCmd,
    },
    sensitive=True,
    # Registration checks for an existing login and then inserts: only the index stops two
    # concurrent registrations of one username.
    required_indexes=(DocumentIndex(fields=("username",), unique=True),),
)

api_key_account_spec = DocumentSpec(
    name=AuthnResourceName.API_KEY_ACCOUNTS,
    read=ReadApiKeyAccount,
    write={
        "domain": ApiKeyAccount,
        "create_cmd": CreateApiKeyAccountCmd,
        "update_cmd": UpdateApiKeyAccountCmd,
    },
    sensitive=True,
    # Every API-key request finds its account by the key's hash.
    required_indexes=(
        DocumentIndex(fields=("key_hash",)),
        DocumentIndex(fields=("principal_id",)),
    ),
)

# ....................... #

password_invite_spec = DocumentSpec(
    name=AuthnResourceName.PASSWORD_INVITES,
    read=ReadPasswordInvite,
    write={
        "domain": PasswordInvite,
        "create_cmd": CreatePasswordInviteCmd,
        "update_cmd": UpdatePasswordInviteCmd,
    },
    sensitive=True,
)

# ....................... #

password_reset_spec = DocumentSpec(
    name=AuthnResourceName.PASSWORD_RESETS,
    read=ReadPasswordReset,
    write={
        "domain": PasswordReset,
        "create_cmd": CreatePasswordResetCmd,
        "update_cmd": UpdatePasswordResetCmd,
    },
    sensitive=True,
)

# ....................... #

session_spec = DocumentSpec(
    name=AuthnResourceName.TOKEN_SESSIONS,
    read=ReadSession,
    write={
        "domain": Session,
        "create_cmd": CreateSessionCmd,
        "update_cmd": UpdateSessionCmd,
    },
    sensitive=True,
    # Every refresh finds its session by the token's digest; the purge deletes by expiry.
    required_indexes=(
        DocumentIndex(fields=("refresh_digest",)),
        DocumentIndex(fields=("principal_id",)),
        DocumentIndex(fields=("expires_at",)),
    ),
)

# ....................... #

identity_mapping_spec = DocumentSpec(
    name=AuthnResourceName.IDENTITY_MAPPINGS,
    read=ReadIdentityMapping,
    write={
        "domain": IdentityMapping,
        "create_cmd": CreateIdentityMappingCmd,
        "update_cmd": UpdateIdentityMappingCmd,
    },
    # First sight of a subject checks for a mapping and then inserts: only the index makes the
    # second of two concurrent first logins conflict and read the first one's principal.
    required_indexes=(DocumentIndex(fields=("issuer", "subject"), unique=True),),
)

# ....................... #
# Second factors

challenge_spec = DocumentSpec(
    name=AuthnResourceName.CHALLENGES,
    read=ReadAuthnChallenge,
    write={
        "domain": AuthnChallenge,
        "create_cmd": CreateAuthnChallengeCmd,
        "update_cmd": UpdateAuthnChallengeCmd,
    },
    sensitive=True,
    # A challenge is found by its token's digest; the purge deletes by expiry.
    required_indexes=(
        DocumentIndex(fields=("token_digest",), unique=True),
        DocumentIndex(fields=("expires_at",)),
    ),
)

totp_credential_spec = DocumentSpec(
    name=AuthnResourceName.TOTP_CREDENTIALS,
    read=ReadTotpCredential,
    write={
        "domain": TotpCredential,
        "create_cmd": CreateTotpCredentialCmd,
        "update_cmd": UpdateTotpCredentialCmd,
    },
    sensitive=True,
    # Confirming checks for a credential and then inserts: only the index stops two
    # concurrent confirmations leaving a principal with two.
    required_indexes=(DocumentIndex(fields=("principal_id",), unique=True),),
)

recovery_code_set_spec = DocumentSpec(
    name=AuthnResourceName.RECOVERY_CODES,
    read=ReadRecoveryCodeSet,
    write={
        "domain": RecoveryCodeSet,
        "create_cmd": CreateRecoveryCodeSetCmd,
        "update_cmd": UpdateRecoveryCodeSetCmd,
    },
    sensitive=True,
    required_indexes=(DocumentIndex(fields=("principal_id",), unique=True),),
)

# ....................... #
# Passkeys

webauthn_credential_spec = DocumentSpec(
    name=AuthnResourceName.WEBAUTHN_CREDENTIALS,
    read=ReadWebAuthnCredential,
    write={
        "domain": WebAuthnCredential,
        "create_cmd": CreateWebAuthnCredentialCmd,
        "update_cmd": UpdateWebAuthnCredentialCmd,
    },
    sensitive=True,
    # Registration checks for the credential id and then inserts: only the unique index refuses
    # the second of two concurrent registrations of one id. Every login finds its passkey by it.
    required_indexes=(
        DocumentIndex(fields=("credential_id",), unique=True),
        DocumentIndex(fields=("principal_id",)),
    ),
)
