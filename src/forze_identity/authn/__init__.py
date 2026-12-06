"""Document-backed authentication (password, tokens, API keys).

The package decomposes the classic ``AuthnAdapter`` into:

* :mod:`forze_authn.verifiers` — credential-specific verifiers producing
  :class:`~forze.application.contracts.authn.VerifiedAssertion` instances.
* :mod:`forze_authn.resolvers` — principal resolvers turning assertions into canonical
  :class:`~forze.application.contracts.authn.AuthnIdentity` values.
* :mod:`forze_authn.orchestrator` — the :class:`AuthnPort` facade composing the above.

External IdP integrations (forze_oidc, forze_firebase_auth, forze_casdoor) ship their own
verifiers and reuse the resolvers here, then plug into the same dep keys via overrides on
:class:`AuthnDepsModule`.
"""

from forze.application.integrations.authn import (
    LockoutConfig,
    LoggingAuthnEventSink,
    LoginLockoutGuard,
    SourceLimitConfig,
)

from .execution import (
    AuthnDepsModule,
    AuthnKernelConfig,
    AuthnSharedServices,
    ConfigurableApiKeyLifecycle,
    ConfigurableArgon2PasswordVerifier,
    ConfigurableAuthn,
    ConfigurableDeterministicUuidResolver,
    ConfigurableForzeJwtTokenVerifier,
    ConfigurableHmacApiKeyVerifier,
    ConfigurableJwtNativeUuidResolver,
    ConfigurableLoggingAuthnEventSink,
    ConfigurableMappingTableResolver,
    ConfigurableMfa,
    ConfigurablePasswordAccountProvisioning,
    ConfigurablePasswordLifecycle,
    ConfigurablePasswordReset,
    ConfigurableReauthentication,
    ConfigurableRecoveryCodes,
    ConfigurableTokenLifecycle,
    ConfigurableTotpLifecycle,
    ConfigurableWebAuthn,
    ConfigurableWebAuthnCredentialLifecycle,
    EligibilityChoice,
    authn_challenge_purge_lifecycle_step,
    authn_session_purge_lifecycle_step,
    build_authn_shared_services,
)
from .observability import instrument_revocation_states, instrument_signing
from .orchestrator import AuthnOrchestrator
from .resolvers import (
    DeterministicUuidResolver,
    JwtNativeUuidResolver,
    MappingTableResolver,
)
from .services import (
    MIN_SECRET_BYTES,
    Pepper,
    PepperRing,
    RevocationStates,
    SigningStats,
    StateMacKeys,
    TotpConfig,
    WebAuthnConfig,
    WebAuthnRelyingParty,
)
from .verifiers import (
    Argon2PasswordVerifier,
    ForzeJwtTokenVerifier,
    HmacApiKeyVerifier,
)

# ----------------------- #

__all__ = [
    "MIN_SECRET_BYTES",
    "Argon2PasswordVerifier",
    "AuthnDepsModule",
    "EligibilityChoice",
    "AuthnKernelConfig",
    "AuthnOrchestrator",
    "AuthnSharedServices",
    "build_authn_shared_services",
    "ConfigurableApiKeyLifecycle",
    "ConfigurableArgon2PasswordVerifier",
    "ConfigurableAuthn",
    "ConfigurableDeterministicUuidResolver",
    "ConfigurableForzeJwtTokenVerifier",
    "ConfigurableHmacApiKeyVerifier",
    "ConfigurableJwtNativeUuidResolver",
    "ConfigurableLoggingAuthnEventSink",
    "ConfigurableMappingTableResolver",
    "ConfigurableMfa",
    "ConfigurablePasswordAccountProvisioning",
    "ConfigurablePasswordLifecycle",
    "ConfigurablePasswordReset",
    "ConfigurableReauthentication",
    "ConfigurableTokenLifecycle",
    "ConfigurableRecoveryCodes",
    "ConfigurableTotpLifecycle",
    "ConfigurableWebAuthn",
    "ConfigurableWebAuthnCredentialLifecycle",
    "TotpConfig",
    "WebAuthnConfig",
    "WebAuthnRelyingParty",
    "authn_challenge_purge_lifecycle_step",
    "authn_session_purge_lifecycle_step",
    "DeterministicUuidResolver",
    "ForzeJwtTokenVerifier",
    "HmacApiKeyVerifier",
    "JwtNativeUuidResolver",
    "LockoutConfig",
    "LoggingAuthnEventSink",
    "LoginLockoutGuard",
    "SourceLimitConfig",
    "MappingTableResolver",
    "Pepper",
    "PepperRing",
    "RevocationStates",
    "StateMacKeys",
    "SigningStats",
    "instrument_signing",
    "instrument_revocation_states",
]
