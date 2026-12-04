from typing import TYPE_CHECKING

from ..deps import ConfigurableDepPort, ConvenientDeps, DepKey, SimpleDepPort
from .events import AuthnEventEmitter, AuthnEventSink
from .ports import (
    ApiKeyLifecyclePort,
    ApiKeyVerifierPort,
    AuthnPort,
    KnowledgeFactorPort,
    MfaPort,
    PasswordAccountProvisioningPort,
    PasswordLifecyclePort,
    PasswordResetPort,
    PasswordVerifierPort,
    PrincipalDeactivationPort,
    PrincipalEligibilityPort,
    PrincipalEpochPort,
    PrincipalResolverPort,
    ReauthenticationPort,
    RecoveryCodesPort,
    RevocationStatesPort,
    SessionPurgePort,
    SourceLimitPort,
    TokenLifecyclePort,
    TokenVerifierPort,
    TotpLifecyclePort,
    WebAuthnCeremonyPort,
    WebAuthnCredentialLifecyclePort,
    WebAuthnVerifierPort,
)
from .specs import AuthnSpec, RevocationStatesSpec

if TYPE_CHECKING:
    from forze.application.execution import ExecutionContext

# ----------------------- #

AuthnDepPort = ConfigurableDepPort[AuthnSpec, AuthnPort]
"""Authentication dependency port (orchestration facade)."""

PasswordVerifierDepPort = ConfigurableDepPort[AuthnSpec, PasswordVerifierPort]
"""Password verifier dependency port."""

KnowledgeFactorDepPort = ConfigurableDepPort[AuthnSpec, KnowledgeFactorPort]
"""Knowledge factor dependency port: handed to the factories that check the ``password``
factor rather than registered under a dep key."""

TokenVerifierDepPort = ConfigurableDepPort[AuthnSpec, TokenVerifierPort]
"""Token verifier dependency port (one per route)."""

ApiKeyVerifierDepPort = ConfigurableDepPort[AuthnSpec, ApiKeyVerifierPort]
"""API key verifier dependency port."""

PrincipalResolverDepPort = ConfigurableDepPort[AuthnSpec, PrincipalResolverPort]
"""Principal resolver dependency port (one per route)."""

PasswordLifecycleDepPort = ConfigurableDepPort[AuthnSpec, PasswordLifecyclePort]
"""Password lifecycle dependency port."""

PasswordResetDepPort = ConfigurableDepPort[AuthnSpec, PasswordResetPort]
"""Self-service password reset dependency port."""

TokenLifecycleDepPort = ConfigurableDepPort[AuthnSpec, TokenLifecyclePort]
"""Token lifecycle dependency port."""

ReauthenticationDepPort = ConfigurableDepPort[AuthnSpec, ReauthenticationPort]
"""Reauthentication (factor re-check) dependency port."""

ApiKeyLifecycleDepPort = ConfigurableDepPort[AuthnSpec, ApiKeyLifecyclePort]
"""API key lifecycle dependency port."""

PasswordAccountProvisioningDepPort = ConfigurableDepPort[AuthnSpec, PasswordAccountProvisioningPort]
"""Password account provisioning dependency port."""

TotpLifecycleDepPort = ConfigurableDepPort[AuthnSpec, TotpLifecyclePort]
"""TOTP enrolment and management dependency port."""

RecoveryCodesDepPort = ConfigurableDepPort[AuthnSpec, RecoveryCodesPort]
"""Recovery codes dependency port."""

WebAuthnVerifierDepPort = ConfigurableDepPort[AuthnSpec, WebAuthnVerifierPort]
"""Passkey assertion verifier dependency port."""

WebAuthnCeremonyDepPort = ConfigurableDepPort[AuthnSpec, WebAuthnCeremonyPort]
"""Passkey ceremonies dependency port."""

WebAuthnCredentialLifecycleDepPort = ConfigurableDepPort[AuthnSpec, WebAuthnCredentialLifecyclePort]
"""Passkey management dependency port."""

MfaDepPort = ConfigurableDepPort[AuthnSpec, MfaPort]
"""Multi-factor login dependency port."""

# ....................... #

AuthnDepKey = DepKey[AuthnDepPort]("authn")
"""Key used to register the `AuthnPort` builder implementation."""

PasswordVerifierDepKey = DepKey[PasswordVerifierDepPort]("authn_password_verifier")
"""Key used to register a `PasswordVerifierPort` builder implementation."""

TokenVerifierDepKey = DepKey[TokenVerifierDepPort]("authn_token_verifier")
"""Key used to register a `TokenVerifierPort` builder implementation (one per route)."""

ApiKeyVerifierDepKey = DepKey[ApiKeyVerifierDepPort]("authn_api_key_verifier")
"""Key used to register an `ApiKeyVerifierPort` builder implementation."""

PrincipalResolverDepKey = DepKey[PrincipalResolverDepPort]("authn_principal_resolver")
"""Key used to register a `PrincipalResolverPort` builder implementation (one per route)."""

PasswordLifecycleDepKey = DepKey[PasswordLifecycleDepPort]("authn_password_lifecycle")
"""Key used to register the `PasswordLifecyclePort` builder implementation."""

PasswordResetDepKey = DepKey[PasswordResetDepPort]("authn_password_reset")
"""Key used to register the `PasswordResetPort` builder implementation."""

TokenLifecycleDepKey = DepKey[TokenLifecycleDepPort]("authn_token_lifecycle")
"""Key used to register the `TokenLifecyclePort` builder implementation."""

ReauthenticationDepKey = DepKey[ReauthenticationDepPort]("authn_reauthentication")
"""Key used to register the `ReauthenticationPort` builder implementation."""

ApiKeyLifecycleDepKey = DepKey[ApiKeyLifecycleDepPort]("authn_api_key_lifecycle")
"""Key used to register the `ApiKeyLifecyclePort` builder implementation."""

PasswordAccountProvisioningDepKey = DepKey[PasswordAccountProvisioningDepPort](
    "authn_password_account_provisioning"
)
"""Key used to register the `PasswordAccountProvisioningPort` builder implementation."""

TotpLifecycleDepKey = DepKey[TotpLifecycleDepPort]("authn_totp_lifecycle")
"""Key used to register the `TotpLifecyclePort` builder implementation."""

RecoveryCodesDepKey = DepKey[RecoveryCodesDepPort]("authn_recovery_codes")
"""Key used to register the `RecoveryCodesPort` builder implementation."""

WebAuthnVerifierDepKey = DepKey[WebAuthnVerifierDepPort]("authn_webauthn_verifier")
"""Key used to register a `WebAuthnVerifierPort` builder implementation."""

WebAuthnCeremonyDepKey = DepKey[WebAuthnCeremonyDepPort]("authn_webauthn_ceremony")
"""Key used to register the `WebAuthnCeremonyPort` builder implementation."""

WebAuthnCredentialLifecycleDepKey = DepKey[WebAuthnCredentialLifecycleDepPort](
    "authn_webauthn_credential_lifecycle"
)
"""Key used to register the `WebAuthnCredentialLifecyclePort` builder implementation."""

MfaDepKey = DepKey[MfaDepPort]("authn_mfa")
"""Key used to register the `MfaPort` builder implementation."""

PrincipalEligibilityDepPort = ConfigurableDepPort[AuthnSpec, PrincipalEligibilityPort]
"""Principal eligibility dependency port."""

PrincipalDeactivationDepPort = ConfigurableDepPort[AuthnSpec, PrincipalDeactivationPort]
"""Principal deactivation dependency port."""

AuthnEventSinkDepPort = ConfigurableDepPort[AuthnSpec, AuthnEventSink]
"""Authn event sink dependency port (optional observability seam)."""

# ....................... #

PrincipalEligibilityDepKey = DepKey[PrincipalEligibilityDepPort]("authn_principal_eligibility")
"""Key used to register the `PrincipalEligibilityPort` builder implementation."""

PrincipalDeactivationDepKey = DepKey[PrincipalDeactivationDepPort]("authn_principal_deactivation")
"""Key used to register the `PrincipalDeactivationPort` builder implementation."""

RevocationStatesDepPort = ConfigurableDepPort[RevocationStatesSpec, RevocationStatesPort]
"""Revocation states dependency port (the fast path's cache of epochs and states)."""

RevocationStatesDepKey = DepKey[RevocationStatesDepPort]("authn_revocation_states")
"""Key used to register the `RevocationStatesPort` builder, routed by the states route."""

PrincipalEpochDepPort = SimpleDepPort[PrincipalEpochPort]
"""Principal epoch dependency port: one store per deployment, beside the sessions."""

PrincipalEpochDepKey = DepKey[PrincipalEpochDepPort]("authn_principal_epoch")
"""Key used to register the `PrincipalEpochPort` builder."""

SessionPurgeDepPort = SimpleDepPort[SessionPurgePort]
"""Session purge dependency port: one per deployment, for sessions kept outside documents."""

SessionPurgeDepKey = DepKey[SessionPurgeDepPort]("authn_session_purge")
"""Key used to register the `SessionPurgePort` builder; the session purge step also purges
through it when one is registered."""

SourceLimitDepPort = SimpleDepPort[SourceLimitPort]
"""Source limit dependency port: one limiter per deployment, shared by every route."""

SourceLimitDepKey = DepKey[SourceLimitDepPort]("authn_source_limit")
"""Key used to register the `SourceLimitPort` builder; an application resolves it for its own
credential checks, so they share the budget of forze's checks."""

AuthnEventSinkDepKey = DepKey[AuthnEventSinkDepPort]("authn_event_sink")
"""Key used to register an `AuthnEventSink` builder implementation.

The sink is **optional**: flows that find no registration (routed or plain)
simply do not emit. Flow wiring resolves it through
:func:`resolve_authn_event_emitter` rather than failing on a missing key.
"""

# ....................... #


def resolve_authn_event_emitter(
    ctx: "ExecutionContext",
    spec: AuthnSpec,
) -> AuthnEventEmitter | None:
    """Resolve the route's optional event emitter; ``None`` means emission is off.

    Probes the routed registration first, then a plain one (a single shared
    sink), and only then resolves — a missing :data:`AuthnEventSinkDepKey` is a
    feature toggle, not an error. Dependency factories call this and hand the
    emitter to the flow adapters.
    """

    deps = ctx.deps

    if not (
        deps.exists(AuthnEventSinkDepKey, route=spec.name) or deps.exists(AuthnEventSinkDepKey)
    ):
        return None

    sink = deps.resolve_configurable(ctx, AuthnEventSinkDepKey, spec, route=spec.name)

    return AuthnEventEmitter(sink=sink, route=spec.name)


# ....................... #


class AuthnDeps(ConvenientDeps):
    """Convenience wrapper for authentication dependencies."""

    def authn(self, spec: AuthnSpec) -> AuthnPort:
        """Resolve the authentication orchestrator for ``spec``."""

        return self._resolve_configurable(AuthnDepKey, spec, route=spec.name)

    def eligibility(self, spec: AuthnSpec) -> PrincipalEligibilityPort:
        """Resolve principal eligibility checks for ``spec``."""

        return self._resolve_configurable(
            PrincipalEligibilityDepKey,
            spec,
            route=spec.name,
        )

    def token_lifecycle(self, spec: AuthnSpec) -> TokenLifecyclePort:
        """Resolve token lifecycle for ``spec`` (a write — guarded)."""

        return self._resolve_command(TokenLifecycleDepKey, spec, route=spec.name)

    def reauthentication(self, spec: AuthnSpec) -> ReauthenticationPort:
        """Resolve the factor re-check for ``spec`` (a write — guarded: it counts lockouts)."""

        return self._resolve_command(ReauthenticationDepKey, spec, route=spec.name)

    def password_lifecycle(self, spec: AuthnSpec) -> PasswordLifecyclePort:
        """Resolve password lifecycle for ``spec`` (a write — guarded)."""

        return self._resolve_command(
            PasswordLifecycleDepKey,
            spec,
            route=spec.name,
        )

    def password_reset(self, spec: AuthnSpec) -> PasswordResetPort:
        """Resolve self-service password reset for ``spec`` (a write — guarded)."""

        return self._resolve_command(
            PasswordResetDepKey,
            spec,
            route=spec.name,
        )

    def api_key_lifecycle(self, spec: AuthnSpec) -> ApiKeyLifecyclePort:
        """Resolve API key lifecycle for ``spec`` (a write — guarded)."""

        return self._resolve_command(ApiKeyLifecycleDepKey, spec, route=spec.name)

    def password_account_provisioning(
        self,
        spec: AuthnSpec,
    ) -> PasswordAccountProvisioningPort:
        """Resolve password account provisioning for ``spec`` (a write — guarded)."""

        return self._resolve_command(
            PasswordAccountProvisioningDepKey,
            spec,
            route=spec.name,
        )

    def principal_deactivation(self, spec: AuthnSpec) -> PrincipalDeactivationPort:
        """Resolve cascaded principal deactivation for ``spec`` (a write — guarded)."""

        return self._resolve_command(
            PrincipalDeactivationDepKey,
            spec,
            route=spec.name,
        )

    def event_sink(self, spec: AuthnSpec) -> AuthnEventSink:
        """Resolve the authn event sink for ``spec``.

        Raises when no sink is registered for the route; flow wiring that treats
        the sink as optional uses :func:`resolve_authn_event_emitter` instead.
        """

        return self._resolve_configurable(AuthnEventSinkDepKey, spec, route=spec.name)
