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
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AsyncExitStack
from ipaddress import IPv4Address, IPv6Address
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
    SourceAttempt,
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
from .source_limit import (
    SOURCE_LIMITED_CODE,
    SourceLimiter,
    backstop_lockout_key,
    is_familiar,
    mark_familiar,
    pair_lockout_key,
)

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


def _no_client_address() -> None:
    return None


@attrs.define(slots=True, frozen=True)
class _LockoutKeys:
    """The keys one first-factor check counts on."""

    count: str
    """Failures count here and a passed check resets it: the bare key, or the pair key."""

    backstop: str | None = None
    """The login alone over every source; set only when the check counts on a pair."""

    familiar: bool = False
    """Whether the pair skips the backstop check (it still counts toward it)."""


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
    count. A pair key (see :attr:`source_limit`) is still reset and marked familiar there, since
    no second factor counts on it."""

    source_limit: SourceLimiter | None = attrs.field(default=None)
    """Optional limit on failed checks per request source. ``None`` (default) disables it.

    The password and passkey paths run inside :meth:`SourceLimiter.attempt` of the client
    address, before the lockout gate, so a source over its limit reads no account counter;
    a refusal raises ``throttled`` with code ``source_limited`` and emits ``SOURCE_LIMITED``.
    With :attr:`lockout` set too, a call with an address counts its lockout per (key, source)
    instead of on the bare key, the key alone counts on the limit's ``login_backstop``, and a
    pair that passed within ``familiar_for`` skips the backstop check. A call without an
    address behaves exactly as without a source limit."""

    client_address: Callable[[], IPv4Address | IPv6Address | None] = attrs.field(
        default=_no_client_address
    )
    """Reads the client address of the current call, once per check and never at construction,
    since a built orchestrator is cached for the process. Only read with :attr:`source_limit`."""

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

    def _backstop(self, lockout: LoginLockoutGuard, limit: SourceLimiter) -> LoginLockoutGuard:
        return attrs.evolve(lockout, config=limit.config.login_backstop)

    # ....................... #

    async def _enter_source(
        self,
        stack: AsyncExitStack,
        address: IPv4Address | IPv6Address | None,
        *,
        login: str | None,
        details: Mapping[str, str] | None,
    ) -> SourceAttempt | None:
        """Reserve the check's failure for *address*'s source, emitting ``SOURCE_LIMITED`` on
        a refusal; the reservation is given back when *stack* closes without ``fail()``."""

        if self.source_limit is None:
            return None

        try:
            return await stack.enter_async_context(self.source_limit.attempt(address))

        except CoreException as error:
            if error.code == SOURCE_LIMITED_CODE and address is not None and self.events:
                await self.events.emit(
                    AuthnEventKind.SOURCE_LIMITED,
                    login_digest=login,
                    details={**(details or {}), "source": self.source_limit.source(address)[:16]},
                )

            raise

    # ....................... #

    async def _lockout_keys(
        self,
        key: str,
        address: IPv4Address | IPv6Address | None,
    ) -> _LockoutKeys:
        """*key* itself, or with a source limit and an address its pair, backstop and
        familiarity. Computed alike for real and unknown logins: the same counter work."""

        if self.lockout is None or self.source_limit is None or address is None:
            return _LockoutKeys(count=key)

        pair = pair_lockout_key(key, self.source_limit.source(address))

        return _LockoutKeys(
            count=pair,
            backstop=backstop_lockout_key(key),
            familiar=await is_familiar(self.lockout.counter, pair),
        )

    # ....................... #

    async def _refuse_locked(
        self,
        keys: _LockoutKeys,
        *,
        login: str | None,
        details: Mapping[str, str] | None,
    ) -> None:
        """Raise ``login_locked`` while *keys* are locked out, emitting ``LOGIN_LOCKED``.

        A familiar pair skips the backstop check.
        """

        if self.lockout is None:
            return

        ends = [await self.lockout.locked_until(keys.count)]

        if keys.backstop is not None and not keys.familiar and self.source_limit is not None:
            backstop = self._backstop(self.lockout, self.source_limit)
            ends.append(await backstop.locked_until(keys.backstop))

        locked = [end for end in ends if end is not None]

        if not locked:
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
            details={"retry_at": max(locked)},
        )

    async def _record_failure(
        self,
        error: CoreException,
        keys: _LockoutKeys,
        attempt: SourceAttempt | None,
        *,
        login: str | None,
        details: Mapping[str, str] | None,
    ) -> None:
        """Count a credential-shaped failure on *keys* and the source, and emit ``LOGIN_FAILED``.

        Infrastructure errors count for nothing: an outage must not lock users out, and the
        source's reservation is given back. The accounting runs after the verifier built the
        uniform error, so every failure shape takes this one branch with the same extra work,
        and the verifier's timing parity holds.
        """

        if error.kind is not ExceptionKind.AUTHENTICATION:
            return

        if attempt is not None:
            attempt.fail()

        if self.lockout is not None:
            await self.lockout.record_failure(keys.count)

            # A familiar pair still counts toward the backstop.
            if keys.backstop is not None and self.source_limit is not None:
                backstop = self._backstop(self.lockout, self.source_limit)
                await backstop.record_failure(keys.backstop)

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_FAILED,
                login_digest=login,
                details=details,
            )

    async def _record_success(
        self,
        keys: _LockoutKeys,
        identity: AuthnIdentity,
        *,
        login: str | None,
        details: Mapping[str, str] | None,
    ) -> None:
        """Reset *keys*' window and emit ``LOGIN_SUCCEEDED`` when the login is complete.

        A pair key is reset and marked familiar on any passed first factor; the backstop is
        never reset, so the owner logging in hands guessers on other sources no fresh budget.
        """

        if self.lockout is not None:
            if keys.backstop is not None and self.source_limit is not None:
                await self.lockout.record_success(keys.count)
                await mark_familiar(
                    self.lockout.counter, keys.count, self.source_limit.config.familiar_for
                )

            elif self.completes_login:
                await self.lockout.record_success(keys.count)

        if self.completes_login and self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGIN_SUCCEEDED,
                principal_id=identity.principal_id,
                login_digest=login,
                details=details,
            )

    # ....................... #

    async def _check_first_factor(
        self,
        key: str,
        check: Callable[[], Awaitable[tuple[VerifiedAssertion, AuthnIdentity]]],
        *,
        login: str | None,
        details: Mapping[str, str] | None,
    ) -> AuthnResult:
        """Run a password or passkey *check* under the source limit and the lockout of *key*.

        Order: the source attempt, then the lockout gate, then the check. A ``login_locked``
        refusal and every error but a credential one leave the attempt without ``fail()``, so
        its reservation comes back.
        """

        address = self.client_address() if self.source_limit is not None else None

        async with AsyncExitStack() as stack:
            attempt = await self._enter_source(stack, address, login=login, details=details)
            keys = await self._lockout_keys(key, address)

            # Lockout gates BEFORE verification on the key — nonexistent logins lock
            # identically to real ones (no account enumeration).
            await self._refuse_locked(keys, login=login, details=details)

            try:
                assertion, identity = await check()

            except CoreException as e:
                # Unknown-login and wrong-password failures take the identical branch with
                # identical extra work, so the verifier's Argon2 timing parity (the
                # no-enumeration posture) is preserved.
                await self._record_failure(e, keys, attempt, login=login, details=details)
                raise

            await self._record_success(keys, identity, login=login, details=details)

        return AuthnResult(
            identity=identity,
            issuer_tenant_hint=assertion.issuer_tenant_hint,
            expires_at=assertion.expires_at,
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

        verifier = self.password_verifier

        async def check() -> tuple[VerifiedAssertion, AuthnIdentity]:
            assertion = await verifier.verify_password(credentials)
            # Taken now, so the lookups below cannot make the password look newer than it is.
            context = _password_context(assertion)
            identity = await self.resolver.resolve(assertion)
            await self.eligibility.require_authentication_allowed(identity.principal_id)

            return assertion, attrs.evolve(identity, context=context)

        # One digest serves both collaborators: lockout counter keys and event
        # records carry the pseudonym, never the raw login.
        digest = login_digest(credentials.login)

        return await self._check_first_factor(digest, check, login=digest, details=None)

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

        verifier = self.webauthn_verifier

        async def check() -> tuple[VerifiedAssertion, AuthnIdentity]:
            assertion = await verifier.verify_webauthn(credentials)
            identity = await self.resolver.resolve(assertion)
            await self.eligibility.require_authentication_allowed(identity.principal_id)

            # The verifier knows the check it made: the key's kind, and whether it verified
            # the user.
            return assertion, attrs.evolve(identity, context=assertion.context)

        # Read before verification, from the response as presented: the orchestrator never
        # reads a ceremony, and an unknown id locks exactly like a registered one.
        raw = credentials.credential.get("rawId")
        raw_id = raw if isinstance(raw, str) else ""
        details = {"method": "webauthn", "credential": credential_digest(raw_id)}

        return await self._check_first_factor(
            webauthn_lockout_key(raw_id), check, login=None, details=details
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
