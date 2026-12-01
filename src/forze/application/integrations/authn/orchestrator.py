"""Credential-family orchestration over the core authn contracts.

:class:`AuthnOrchestrator` is pure port composition — verifier-per-credential-family
plus a single principal resolver and an eligibility gate, with no crypto or backend
dependencies — so it lives in the integrations layer (the home of port-composition
adapters built only from ``forze.application.contracts``, like the staging outbox
command). Keeping it in core lets every adapter plane (``forze_identity`` and
``forze_mock`` alike) run real authn flows; ``forze_identity.authn`` remains its
user-facing facade and re-exports it permanently.
"""

import hashlib
from collections.abc import Mapping
from typing import Any, Final, cast, final

import attrs

from forze.application.contracts.authn import (
    ACT_CLAIM,
    AccessTokenCredentials,
    ApiKeyCredentials,
    ApiKeyVerifierPort,
    AuthnContext,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    AuthnPort,
    AuthnResult,
    AuthnSpec,
    PasswordCredentials,
    PasswordVerifierPort,
    PrincipalEligibilityPort,
    PrincipalResolverPort,
    TokenVerifierPort,
    VerifiedAssertion,
    WebAuthnAssertionCredentials,
    WebAuthnVerifierPort,
    credential_digest,
    login_digest,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import utcnow

from .lockout import LOCKED_LOGIN_CODE, LOCKED_LOGIN_MSG, LoginLockoutGuard

# ----------------------- #

_MAX_ACTOR_CHAIN_DEPTH: Final = 10
"""Bound on the RFC 8693 ``act`` delegation chain depth (defends against a deeply nested
``act`` claim driving unbounded recursion and resolver/eligibility query amplification)."""

# ----------------------- #


def webauthn_lockout_key(raw_id: str) -> str:
    """The lockout key of passkey logins presenting the credential id *raw_id*.

    Outside the :func:`login_digest` namespace, whose logins are not validated and are folded to
    lowercase: a login spelled ``"webauthn:" + raw_id`` would otherwise share the key, so failed
    password logins could lock a passkey out, and two ids differing in case would share one.
    """

    return hashlib.sha256(f"lockout-webauthn:{raw_id}".encode("utf-8", "surrogatepass")).hexdigest()


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnOrchestrator(AuthnPort):
    """Compose a verifier per credential family and a single principal resolver.

    Built once per authn route by a configurable factory (e.g.
    :class:`~forze_authn.execution.deps.deps.ConfigurableAuthn` for the identity plane,
    or the mock module's authn factory) from the matching dep keys. ``enabled_methods``
    mirrors :attr:`AuthnSpec.enabled_methods` and gates each ``authenticate_with_*``
    method: invoking a disabled method raises :class:`AuthenticationError` instead of
    producing a half-defined identity.

    The resolved identity's :attr:`~AuthnIdentity.context` records the factor check: the
    password path sets the verifier's context, or ``pwd`` at the time it passed; the token and
    passkey paths copy the verifier's (``None`` for one that records none); the API-key path sets
    none, since a key is not an interactive check.
    """

    resolver: PrincipalResolverPort
    """Principal resolver used by all enabled credential families on this route."""

    enabled_methods: frozenset[str]
    """Snapshot of :attr:`AuthnSpec.enabled_methods` for the route."""

    password_verifier: PasswordVerifierPort | None = attrs.field(default=None)
    """Optional password verifier; required when ``"password"`` is enabled."""

    token_verifier: TokenVerifierPort | None = attrs.field(default=None)
    """Optional token verifier; required when ``"token"`` is enabled."""

    api_key_verifier: ApiKeyVerifierPort | None = attrs.field(default=None)
    """Optional API key verifier; required when ``"api_key"`` is enabled."""

    webauthn_verifier: WebAuthnVerifierPort | None = attrs.field(default=None)
    """Optional passkey verifier; required when ``"webauthn"`` is enabled."""

    eligibility: PrincipalEligibilityPort
    """Principal eligibility gate applied after credential verification."""

    actor_claim: str | None = attrs.field(default=None)
    """When set (e.g. ``"act"``), the **token** path reads the claim of this name as an
    RFC 8693 delegation assertion: the on-behalf-of **actor** is resolved through the same
    principal resolver and attached as :attr:`AuthnIdentity.actor`. ``None`` (default)
    ignores token actor claims. This gate applies only to tokens, which are not
    first-party. API-key assertions carry an **intrinsic** actor under the well-known
    ``act`` claim (:data:`ACT_CLAIM`) that the verifier emits and the framework always
    honors — regardless of ``actor_claim`` — still resolving and eligibility-gating the
    actor principal. Password assertions carry no actor."""

    events: AuthnEventEmitter | None = attrs.field(default=None)
    """Optional authn event emitter. ``None`` (default) disables emission.

    The password and passkey paths emit ``LOGIN_SUCCEEDED`` / ``LOGIN_FAILED`` /
    ``LOGIN_LOCKED``. Emission is best-effort (the emitter never raises) and the
    failure emission happens **after** the verifier has produced the uniform
    ``invalid_credentials`` error, so the Argon2 timing parity between
    unknown-login and wrong-password failures is untouched — both failure shapes
    flow through the same post-error accounting branch and pick up the same
    marginal counter/sink latency."""

    lockout: LoginLockoutGuard | None = attrs.field(default=None)
    """Optional fixed-window login lockout guard. ``None`` (default) disables it.

    Checked **before** password verification against the digest of the presented
    login string — regardless of whether the account exists — so nonexistent
    logins lock exactly like real ones (no account enumeration). A locked
    attempt raises ``exc.throttled`` (HTTP 429) with code ``login_locked`` and the
    unlock instant as ``details["retry_at"]``, which the FastAPI edge sends as
    ``Retry-After``. The passkey path is checked the same way, on
    :func:`webauthn_lockout_key` of the presented credential id."""

    completes_login: bool = attrs.field(default=True)
    """Whether a passed first factor, a password or a passkey, completes the login. ``False``
    under a multi-factor policy: either path then still checks the lockout and counts failures,
    but neither resets the window nor emits ``LOGIN_SUCCEEDED``, which the step completing the
    login does, so a right first factor between wrong second factors never clears their
    count."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if "password" in self.enabled_methods and self.password_verifier is None:
            raise exc.internal(
                "AuthnOrchestrator: 'password' is enabled but no PasswordVerifierPort was wired",
            )

        if "token" in self.enabled_methods and self.token_verifier is None:
            raise exc.internal(
                "AuthnOrchestrator: 'token' is enabled but no TokenVerifierPort was wired",
            )

        if "api_key" in self.enabled_methods and self.api_key_verifier is None:
            raise exc.internal(
                "AuthnOrchestrator: 'api_key' is enabled but no ApiKeyVerifierPort was wired",
            )

        if "webauthn" in self.enabled_methods and self.webauthn_verifier is None:
            raise exc.internal(
                "AuthnOrchestrator: 'webauthn' is enabled but no WebAuthnVerifierPort was wired",
            )

    # ....................... #

    @classmethod
    def from_spec(
        cls,
        spec: AuthnSpec,
        *,
        resolver: PrincipalResolverPort,
        eligibility: PrincipalEligibilityPort,
        password_verifier: PasswordVerifierPort | None = None,
        token_verifier: TokenVerifierPort | None = None,
        api_key_verifier: ApiKeyVerifierPort | None = None,
        webauthn_verifier: WebAuthnVerifierPort | None = None,
        actor_claim: str | None = None,
    ) -> "AuthnOrchestrator":
        """Convenience factory mirroring :class:`AuthnSpec` semantics."""

        return cls(
            resolver=resolver,
            eligibility=eligibility,
            enabled_methods=frozenset(spec.enabled_methods),
            password_verifier=password_verifier,
            token_verifier=token_verifier,
            api_key_verifier=api_key_verifier,
            webauthn_verifier=webauthn_verifier,
            actor_claim=actor_claim,
            completes_login=spec.mfa.mode == "off",
        )

    # ....................... #

    async def _refuse_locked(
        self,
        key: str,
        *,
        login: str | None,
        details: Mapping[str, str] | None,
    ) -> None:
        """Raise ``login_locked`` while *key* is locked out, emitting ``LOGIN_LOCKED``."""

        locked_until = await self.lockout.locked_until(key) if self.lockout is not None else None

        if locked_until is None:
            return

        # Throttle-once semantics are not required: every attempt in a
        # locked window re-emits LOGIN_LOCKED.
        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_LOCKED,
                login_digest=login,
                details=details,
            )

        # Throttle details stay out of the body; only ``Retry-After`` leaves the process.
        raise exc.throttled(
            LOCKED_LOGIN_MSG,
            code=LOCKED_LOGIN_CODE,
            details={"retry_at": locked_until},
        )

    async def _record_failure(
        self,
        error: CoreException,
        key: str,
        *,
        login: str | None,
        details: Mapping[str, str] | None,
    ) -> None:
        """Count a credential-shaped failure on *key* and emit ``LOGIN_FAILED``.

        Infrastructure errors count for nothing: an outage must not lock users out. The
        accounting runs after the verifier built the uniform error, so every failure shape takes
        this one branch with the same extra work, and the verifier's timing parity holds.
        """

        if error.kind is not ExceptionKind.AUTHENTICATION:
            return

        if self.lockout is not None:
            await self.lockout.record_failure(key)

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_FAILED,
                login_digest=login,
                details=details,
            )

    async def _record_success(
        self,
        key: str,
        identity: AuthnIdentity,
        *,
        login: str | None,
        details: Mapping[str, str] | None,
    ) -> None:
        """Reset *key*'s window and emit ``LOGIN_SUCCEEDED``."""

        if self.lockout is not None:
            await self.lockout.record_success(key)

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_SUCCEEDED,
                principal_id=identity.principal_id,
                login_digest=login,
                details=details,
            )

    # ....................... #

    async def authenticate_with_password(
        self,
        credentials: PasswordCredentials,
    ) -> AuthnResult:
        if "password" not in self.enabled_methods or self.password_verifier is None:
            raise exc.authentication(
                "Password authentication is not enabled for this route",
                code="method_disabled",
            )

        # One digest serves both collaborators: lockout counter keys and event
        # records carry the pseudonym, never the raw login.
        digest = login_digest(credentials.login)

        # Lockout gates BEFORE verification on the login *string* — nonexistent
        # logins lock identically to real ones (no account enumeration).
        await self._refuse_locked(digest, login=digest, details=None)

        try:
            assertion = await self.password_verifier.verify_password(credentials)
            # Taken now, so the lookups below cannot make the password look newer than it is.
            context = _password_context(assertion)
            identity = await self.resolver.resolve(assertion)
            await self.eligibility.require_authentication_allowed(identity.principal_id)

        except CoreException as e:
            # Unknown-login and wrong-password failures take the identical branch with
            # identical extra work, so the verifier's Argon2 timing parity (the
            # no-enumeration posture) is preserved.
            await self._record_failure(e, digest, login=digest, details=None)
            raise

        identity = attrs.evolve(identity, context=context)

        if not self.completes_login:
            return AuthnResult(
                identity=identity,
                issuer_tenant_hint=assertion.issuer_tenant_hint,
                expires_at=assertion.expires_at,
            )

        await self._record_success(digest, identity, login=digest, details=None)

        return AuthnResult(
            identity=identity,
            issuer_tenant_hint=assertion.issuer_tenant_hint,
            expires_at=assertion.expires_at,
        )

    # ....................... #

    async def authenticate_with_webauthn(
        self,
        credentials: WebAuthnAssertionCredentials,
    ) -> AuthnResult:
        if "webauthn" not in self.enabled_methods or self.webauthn_verifier is None:
            raise exc.authentication(
                "WebAuthn authentication is not enabled for this route",
                code="method_disabled",
            )

        # Read before verification, from the response as presented: the orchestrator never
        # reads a ceremony, and an unknown id locks exactly like a registered one.
        raw = credentials.credential.get("rawId")
        raw_id = raw if isinstance(raw, str) else ""
        key = webauthn_lockout_key(raw_id)
        details = {"method": "webauthn", "credential": credential_digest(raw_id)}

        await self._refuse_locked(key, login=None, details=details)

        try:
            assertion = await self.webauthn_verifier.verify_webauthn(credentials)
            identity = await self.resolver.resolve(assertion)
            await self.eligibility.require_authentication_allowed(identity.principal_id)

        except CoreException as e:
            await self._record_failure(e, key, login=None, details=details)
            raise

        # The verifier knows the check it made: the key's kind, and whether it verified the user.
        identity = attrs.evolve(identity, context=assertion.context)

        if not self.completes_login:
            return AuthnResult(
                identity=identity,
                issuer_tenant_hint=assertion.issuer_tenant_hint,
                expires_at=assertion.expires_at,
            )

        await self._record_success(key, identity, login=None, details=details)

        return AuthnResult(
            identity=identity,
            issuer_tenant_hint=assertion.issuer_tenant_hint,
            expires_at=assertion.expires_at,
        )

    # ....................... #

    async def authenticate_with_token(
        self,
        credentials: AccessTokenCredentials,
    ) -> AuthnResult:
        if "token" not in self.enabled_methods or self.token_verifier is None:
            raise exc.authentication(
                "Token authentication is not enabled for this route",
                code="method_disabled",
            )

        assertion = await self.token_verifier.verify_token(credentials)
        identity = await self.resolver.resolve(assertion)
        await self.eligibility.require_authentication_allowed(identity.principal_id)

        # The token carries the check its holder made at login, as its verifier read it.
        identity = attrs.evolve(identity, context=assertion.context)

        if self.actor_claim is not None:
            act = assertion.claims.get(self.actor_claim)

            if isinstance(act, Mapping):
                identity = attrs.evolve(
                    identity,
                    actor=await self._resolve_actor(assertion, cast("Mapping[str, Any]", act)),
                )

        return AuthnResult(
            identity=identity,
            issuer_tenant_hint=assertion.issuer_tenant_hint,
            expires_at=assertion.expires_at,
        )

    # ....................... #

    async def _resolve_actor(
        self,
        parent: VerifiedAssertion,
        act: Mapping[str, Any],
        depth: int = 0,
    ) -> AuthnIdentity:
        """Resolve a delegation actor from an RFC 8693 ``act`` claim (chainable).

        The actor is asserted in the *same* issuer's namespace, so a derived assertion is
        resolved through the same :class:`PrincipalResolverPort`. A nested ``act`` (multi-hop
        delegation) recurses, building the actor chain on :attr:`AuthnIdentity.actor` — bounded
        by :data:`_MAX_ACTOR_CHAIN_DEPTH` to cap recursion and resolver/eligibility calls.
        """

        if depth >= _MAX_ACTOR_CHAIN_DEPTH:
            raise exc.authentication(
                f"Delegation actor chain exceeds the maximum depth ({_MAX_ACTOR_CHAIN_DEPTH})",
                code="actor_chain_too_deep",
            )

        actor_subject = act.get("sub")

        if not isinstance(actor_subject, str):
            raise exc.authentication(
                "Delegation actor claim is missing a string 'sub'",
                code="invalid_actor_claim",
            )

        actor_assertion = attrs.evolve(
            parent,
            subject=actor_subject,
            claims=act,
        )
        actor = await self.resolver.resolve(actor_assertion)
        await self.eligibility.require_authentication_allowed(actor.principal_id)

        nested = act.get(self.actor_claim) if self.actor_claim is not None else None

        if isinstance(nested, Mapping):
            actor = attrs.evolve(
                actor,
                actor=await self._resolve_actor(
                    actor_assertion, cast("Mapping[str, Any]", nested), depth + 1
                ),
            )

        return actor

    # ....................... #

    async def authenticate_with_api_key(
        self,
        credentials: ApiKeyCredentials,
    ) -> AuthnResult:
        if "api_key" not in self.enabled_methods or self.api_key_verifier is None:
            raise exc.authentication(
                "API key authentication is not enabled for this route",
                code="method_disabled",
            )

        assertion = await self.api_key_verifier.verify_api_key(credentials)
        identity = await self.resolver.resolve(assertion)
        await self.eligibility.require_authentication_allowed(identity.principal_id)

        # API-key delegation is *intrinsic*, not opt-in: a key the framework minted
        # for a user→agent pair carries the agent under the well-known ``act`` claim,
        # which the verifier emits and we always honor (unlike the token path, gated
        # on ``actor_claim`` because external tokens are not first-party). The actor
        # principal is still resolved and eligibility-gated like any other.
        act = assertion.claims.get(ACT_CLAIM)

        if isinstance(act, Mapping):
            identity = attrs.evolve(
                identity,
                actor=await self._resolve_actor(assertion, cast("Mapping[str, Any]", act)),
            )

        return AuthnResult(
            identity=identity,
            issuer_tenant_hint=assertion.issuer_tenant_hint,
            expires_at=assertion.expires_at,
        )


# ....................... #


def _password_context(assertion: VerifiedAssertion) -> AuthnContext:
    """The check a passed password records: the verifier's, or ``pwd`` at this moment."""

    if assertion.context is not None:
        return assertion.context

    return AuthnContext(amr=frozenset({"pwd"}), auth_time=utcnow())
