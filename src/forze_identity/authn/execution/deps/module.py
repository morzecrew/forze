"""Authn dependency module for the application kernel."""

from collections.abc import Collection
from typing import Final, Literal, cast, final

import attrs

from forze.application.contracts.authn import (
    ApiKeyLifecycleDepKey,
    ApiKeyVerifierDepKey,
    ApiKeyVerifierDepPort,
    AuthnDepKey,
    AuthnEventSinkDepKey,
    AuthnEventSinkDepPort,
    AuthnMethod,
    KnowledgeFactorDepPort,
    MfaDepKey,
    PasswordAccountProvisioningDepKey,
    PasswordLifecycleDepKey,
    PasswordResetDepKey,
    PasswordVerifierDepKey,
    PasswordVerifierDepPort,
    PrincipalDeactivationDepKey,
    PrincipalEligibilityDepKey,
    PrincipalEligibilityDepPort,
    PrincipalResolverDepKey,
    PrincipalResolverDepPort,
    ReauthenticationDepKey,
    RecoveryCodesDepKey,
    SourceLimitDepKey,
    TokenLifecycleDepKey,
    TokenVerifierDepKey,
    TokenVerifierDepPort,
    TotpLifecycleDepKey,
    WebAuthnCeremonyDepKey,
    WebAuthnCredentialLifecycleDepKey,
    WebAuthnVerifierDepKey,
)
from forze.application.contracts.crypto import (
    CryptoEvidence,
    CryptoEvidenceSource,
    CryptoPurpose,
    CryptoSecretUse,
    CryptoSuiteUse,
)
from forze.application.contracts.deps import DepKey, Deps, DepsModule
from forze.application.contracts.inventory import SpecRegistry, SpecSource
from forze.application.execution import WiringFinding
from forze.application.execution.deps.registry import (
    _declares,  # pyright: ignore[reportPrivateUsage]
)
from forze.application.integrations.authn import (
    LOCKOUT_COUNTER_ROUTE,
    ConfigurableSourceLimit,
    LockoutConfig,
    SourceLimitConfig,
)
from forze.base.exceptions import exc
from forze.base.primitives import MappingConverter, StrKey, StrKeyMapping
from forze.base.validators import require_bool_flags
from forze_identity._routes import normalize_route_set as _normalize_route_set
from forze_identity._routes import refuse_undeclared_overrides
from forze_identity.authn._logger import logger
from forze_identity.authz.application.specs import policy_principal_spec

from ...services import TotpConfig
from ...services.webauthn import WebAuthnConfig
from .configs import (
    AuthnKernelConfig,
    AuthnSharedServices,
    authn_crypto_evidence,
    authn_secret_uses,
    authn_suite_uses,
    build_authn_shared_services,
    validate_shared_matches_route_sets,
    webauthn_crypto_evidence,
)
from .deps import (
    ALLOW_ALL_RULE,
    ConfigurableAllowAllEligibility,
    ConfigurableApiKeyLifecycle,
    ConfigurableArgon2PasswordVerifier,
    ConfigurableAuthn,
    ConfigurableForzeJwtTokenVerifier,
    ConfigurableHmacApiKeyVerifier,
    ConfigurableJwtNativeUuidResolver,
    ConfigurableMfa,
    ConfigurablePasswordAccountProvisioning,
    ConfigurablePasswordLifecycle,
    ConfigurablePasswordReset,
    ConfigurablePolicyPrincipalEligibility,
    ConfigurablePrincipalDeactivation,
    ConfigurableReauthentication,
    ConfigurableRecoveryCodes,
    ConfigurableTokenLifecycle,
    ConfigurableTotpLifecycle,
    ConfigurableWebAuthn,
    ConfigurableWebAuthnCredentialLifecycle,
)

# ----------------------- #

type EligibilityChoice = Literal["policy_principal", "allow_all"] | PrincipalEligibilityDepPort
"""What :attr:`AuthnDepsModule.eligibility` accepts: one of the two built-in gates by name, or
a gate factory over the principal registry the deployment has."""

_ELIGIBILITY_NAMES = frozenset({"policy_principal", "allow_all"})

_CRYPTO_EVIDENCE: Final = DepKey[CryptoEvidenceSource]("authn_crypto_evidence")
"""Carries a built module's crypto evidence and suite uses to the freeze, which polls every
provider. Nothing resolves it."""

# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class _CryptoEvidence:
    """The crypto evidence of one built :class:`AuthnDepsModule`, registered in the ``Deps`` it
    builds, as a keyring reports its own, so the records and the suites the policy must permit
    reach the freeze however the module is wired."""

    records: tuple[CryptoEvidence, ...]
    uses: tuple[CryptoSuiteUse, ...] = ()
    secrets: tuple[CryptoSecretUse, ...] = ()

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """The records, read from configuration when the module was built."""

        return self.records

    # ....................... #

    def crypto_suite_uses(self) -> tuple[CryptoSuiteUse, ...]:
        """The access token's suites, read from configuration when the module was built."""

        return self.uses

    # ....................... #

    def crypto_secret_uses(self) -> tuple[CryptoSecretUse, ...]:
        """The secrets behind the evidence, for comparison across modules at the freeze."""

        return self.secrets


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class AuthnDepsModule(DepsModule):
    """Register authn dependency factories that resolve document ports via execution context.

    The ``authn`` mapping carries one entry per route, describing which credential families
    that route accepts. For each entry the module registers:

    1. the matching first-party verifier under :class:`PasswordVerifierDepKey` / :class:`TokenVerifierDepKey` / :class:`ApiKeyVerifierDepKey`,
    2. a default :class:`JwtNativeUuidResolver` under :class:`PrincipalResolverDepKey`,
    3. the orchestrator under :class:`AuthnDepKey`.

    A route enabling ``webauthn`` gets the passkey verifier; a route in :attr:`webauthn` gets the
    passkey ceremonies and management.

    External integrations override individual verifiers/resolvers by merging additional
    :class:`Deps` after the module's output, or through the per-route override mappings,
    whose keys must be routes in ``authn`` (in ``reauthentication`` or ``mfa`` for
    :attr:`knowledge_factors`): any other key is refused at construction.
    """

    kernel: AuthnKernelConfig | None = attrs.field(default=None)
    """Secrets and service configs; required when any route registration is non-empty."""

    authn: StrKeyMapping[frozenset[AuthnMethod]] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Per-route enabled credential families. Empty/omitted disables authentication wiring."""

    resolvers: StrKeyMapping[PrincipalResolverDepPort] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Optional per-route principal resolver overrides; routes without an entry get :class:`JwtNativeUuidResolver`."""

    token_verifiers: StrKeyMapping[TokenVerifierDepPort] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Optional per-route token verifier overrides; routes without an entry get :class:`ForzeJwtTokenVerifier`."""

    password_verifiers: StrKeyMapping[PasswordVerifierDepPort] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Optional per-route password verifier overrides; routes without an entry get :class:`Argon2PasswordVerifier`."""

    api_key_verifiers: StrKeyMapping[ApiKeyVerifierDepPort] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Optional per-route API key verifier overrides; routes without an entry get :class:`HmacApiKeyVerifier`."""

    knowledge_factors: StrKeyMapping[KnowledgeFactorDepPort] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Optional per-route knowledge factors for the ``password`` second factor and the
    password re-check; routes without an entry check the password account. A route with an
    entry, and a ``password_verifiers`` entry if it logs in with a password, needs no
    ``kernel.password``."""

    # Route sets are copied at construction: freezing reads posture_findings() before it
    # builds the Deps, and a caller's set changed in between must move neither.
    token_lifecycle: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes that should use first-party token lifecycle management."""

    password_lifecycle: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes that should use first-party password lifecycle management."""

    api_key_lifecycle: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes that should use first-party API key lifecycle management."""

    password_account_provisioning: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes that should use first-party password account provisioning."""

    password_reset: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes that expose self-service password reset (requires
    ``kernel.password`` and ``kernel.reset_token_pepper``)."""

    principal_deactivation: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes that expose cascaded principal deactivation."""

    reauthentication: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes that check a factor again for step-up (``reauthenticate``; requires
    ``kernel.password`` unless the route is in :attr:`knowledge_factors`, and each route in
    :attr:`token_lifecycle`). Re-checks count on :attr:`lockout` per principal and on the
    login keys the password opens, as failed logins do (with :attr:`source_limit` and an
    address, on their backstops); without one the module refuses construction unless
    :attr:`acknowledge_no_lockout`."""
    totp: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes that expose TOTP enrolment (requires ``kernel.challenge_token_pepper`` and
    ``totp_config``; a keyring unless ``totp_config.acknowledge_plaintext``; ``lockout`` unless
    ``totp_config.acknowledge_no_lockout``)."""

    totp_config: TotpConfig | None = attrs.field(default=None)
    """TOTP parameters; required with ``totp`` routes."""

    recovery_codes: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes that expose recovery codes (requires ``kernel.recovery_code_pepper``)."""

    webauthn: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes that expose passkey registration, login ceremonies and management (requires
    ``kernel.challenge_token_pepper``, ``webauthn_config`` and the ``webauthn`` extra)."""

    webauthn_config: WebAuthnConfig | None = attrs.field(default=None)
    """The relying party's passkey configuration; required with ``webauthn`` routes or a route
    enabling the ``webauthn`` method."""

    mfa: Collection[StrKey] | None = attrs.field(
        default=None,
        converter=_normalize_route_set,
    )
    """Authn routes whose login can ask for a second factor (``MfaPolicy.mode`` other than
    ``off``; requires ``kernel.challenge_token_pepper``, and each route in
    :attr:`token_lifecycle`, and in :attr:`totp` or :attr:`webauthn` or enabling the
    ``webauthn`` method). Each factor the route's policy offers needs its own wiring: the route
    in :attr:`totp`, :attr:`webauthn` or :attr:`recovery_codes`, and ``kernel.password`` or a
    :attr:`knowledge_factors` entry for ``password``. The module does not see policies, so a factor offered without its wiring, such
    as ``webauthn`` on a route that only enables the method, is refused
    (``mfa_factor_unwired``) when the route's operations are built. Failed second factors
    count on :attr:`lockout`; without one the module refuses construction unless
    :attr:`acknowledge_no_lockout`."""

    authz_route: StrKey | None = attrs.field(default=None)
    """Authz route name for :class:`PrincipalRegistryPort`: required when deactivation is
    registered, and used by API-key lifecycle routes to require that a delegation key's agent
    is a ``service`` principal (without it only the eligibility gate applies)."""

    actor_claim: str | None = attrs.field(default=None)
    """When set (e.g. ``"act"``), token routes read this claim as an RFC 8693 delegation
    actor and attach it as :attr:`AuthnIdentity.actor`; ``None`` ignores delegation claims."""

    revoke_sessions_on_password_change: bool = attrs.field(default=True)
    """Whether first-party password lifecycle routes revoke ALL of the principal's
    sessions after a successful password change ("log out everywhere"). The caller must
    re-authenticate with the new password; set ``False`` to keep existing sessions alive."""

    revoke_sessions_on_reset: bool = attrs.field(default=True)
    """Whether first-party password reset routes revoke ALL of the principal's
    sessions after a successful reset ("log out everywhere", matching the
    change-password posture). Set ``False`` only when sessions are managed by an
    external lifecycle."""

    password_rehash_on_login: bool = attrs.field(default=False)
    """When ``True``, the default :class:`Argon2PasswordVerifier` upgrades stored hashes
    to the current Argon2 parameters after a successful login (wires the password
    account command port into the verifier). Best-effort; never fails the login."""

    eligibility: EligibilityChoice = attrs.field(default="policy_principal")
    """Which principal-eligibility gate every wired route resolves.

    ``"policy_principal"`` (default): authentication and credential mutations require an
    ACTIVE policy principal document, the authz plane's principal registry. A gate factory
    (:data:`~forze.application.contracts.authn.PrincipalEligibilityDepPort`): the gate reads
    the registry the deployment names, such as the application's own user table, and must
    refuse a principal it does not know. ``"allow_all"``: nobody is checked, every principal
    is eligible; revocation then rests on credential lifecycle (session and API-key revoke)
    alone, and a deactivated principal no longer blocks token issuance. ``"allow_all"`` logs
    a warning when the module is constructed and is a production posture finding
    (:meth:`posture_findings`).

    Only the policy-principal gate skips its read after a fast-path admission; every other
    gate reads on every check. Any other string, or a value that is not callable, is refused
    at construction."""

    events: AuthnEventSinkDepPort | None = attrs.field(default=None)
    """Optional authn event sink factory (e.g.
    :class:`ConfigurableLoggingAuthnEventSink`). ``None`` (default) disables
    emission entirely.

    One **shared** sink registered for every route this module wires — the
    module's cross-cutting policy knobs (``actor_claim``,
    ``revoke_sessions_on_*``) are likewise module-wide, and observability is the
    same kind of concern. For a different sink per route, leave ``events`` unset
    and register :data:`AuthnEventSinkDepKey` for each route yourself. A second
    non-fallback registration for a route the module already wired is refused when
    the deps merge; a fallback one is shadowed by the module's sink."""

    lockout: LockoutConfig | None = attrs.field(default=None)
    """Optional fixed-window login lockout for password routes and the current-password
    check of :attr:`password_lifecycle` routes. ``None`` (default) disables it. Requires a
    registered counter backend resolvable on :attr:`lockout_counter_route`."""

    lockout_counter_route: StrKey = attrs.field(default=LOCKOUT_COUNTER_ROUTE)
    """Counter route the lockout guard resolves its ``CounterPort`` from."""

    acknowledge_no_lockout: bool = attrs.field(default=False)
    """Wire :attr:`reauthentication` and :attr:`mfa` routes without :attr:`lockout`, accepting
    that a stolen session can then guess the password there unthrottled, and a password holder
    can guess second factors bounded only by each ticket's attempts."""

    source_limit: SourceLimitConfig | ConfigurableSourceLimit | None = attrs.field(default=None)
    """Optional limit on failed credential checks per request source (a client address, IPv6
    by /64): password and passkey logins, a password change's current password,
    reauthentication, the TOTP confirmation and second factors. ``None`` (default) disables
    it. Registers ``SourceLimitDepKey`` for the application's own checks, which share the
    budget.

    A :class:`SourceLimitConfig` gives the module a limiter of its own. Pass one
    :class:`ConfigurableSourceLimit` to several modules instead to share its budget: each
    registers it, and the registry keeps it once. Two modules with limiters of their own
    conflict when the registry is built.

    With :attr:`lockout` set too, a login with a client address counts its lockout per (login,
    source), the login alone on ``login_backstop``, and a source the account logged in from
    within ``familiar_for`` skips the backstop. A multi-factor ticket counts on the first
    factor's pair, and the step completing the login resets it and marks it familiar. A
    password checked outside a login, by a password change, a reauthentication or a
    ``password`` second factor, counts its login keys on that backstop too, with no familiar
    skip. A call without an address (no HTTP edge) is counted exactly as without a source
    limit."""

    source_limit_counter_route: StrKey | None = attrs.field(default=None)
    """Counter route of a store shared by the fleet; ``None`` keeps the sources in this process,
    which gives every replica its own budget. The route must not be tenant-aware. Refused
    beside a :class:`ConfigurableSourceLimit`, which names its own."""

    _source_limiter: ConfigurableSourceLimit | None = attrs.field(
        init=False,
        repr=False,
        eq=False,
        default=attrs.Factory(
            lambda self: (
                ConfigurableSourceLimit(
                    config=self.source_limit, counter_route=self.source_limit_counter_route
                )
                if isinstance(self.source_limit, SourceLimitConfig)
                else self.source_limit
            ),
            takes_self=True,
        ),
    )
    """The one limiter every route and ``SourceLimitDepKey`` hand out: :attr:`source_limit`
    when it is one, else built with the module."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(
            self,
            "acknowledge_no_lockout",
            "revoke_sessions_on_password_change",
            "revoke_sessions_on_reset",
            "password_rehash_on_login",
        )

        # The annotation is not enforced at runtime: anything else must fail closed here,
        # never fall through to a permissive gate.
        valid = (
            self.eligibility in _ELIGIBILITY_NAMES
            if isinstance(self.eligibility, str)
            else callable(self.eligibility)
        )

        if not valid:
            raise exc.configuration(
                f"Unknown eligibility {self.eligibility!r}: expected 'policy_principal', "
                "'allow_all' or a gate factory called with (ctx, spec).",
                code="authn_eligibility_invalid",
            )

        # However the module is passed, it is constructed, so built ``Deps`` warn too.
        if self._allows_all:
            logger.warning(
                "authn.eligibility.allow_all",
                routes=sorted(str.__str__(route) for route in self._eligibility_routes()),
                detail=(
                    "eligibility='allow_all' checks nobody, so deactivating a principal does "
                    "not stop its authentication; a production posture refuses it unless an "
                    "Exempt names authn_eligibility:<route>"
                ),
            )

        if self.source_limit_counter_route is not None and self.source_limit is None:
            raise exc.configuration(
                "source_limit_counter_route is set without source_limit, which would wire no "
                "source limit at all: pass source_limit=SourceLimitConfig(...).",
                code="source_limit_route_without_config",
            )

        if self.source_limit_counter_route is not None and isinstance(
            self.source_limit, ConfigurableSourceLimit
        ):
            raise exc.configuration(
                "source_limit_counter_route is set beside a ConfigurableSourceLimit, which names "
                "its own counter route: pass it as ConfigurableSourceLimit(counter_route=...).",
                code="source_limit_route_with_limiter",
            )

        if self.totp:
            if self.totp_config is None:
                raise exc.configuration("totp routes require totp_config")

            if self.lockout is None and not self.totp_config.acknowledge_no_lockout:
                raise exc.configuration(
                    "totp routes need a lockout, since a TOTP code holds about 20 bits: pass "
                    "lockout=LockoutConfig(...), or TotpConfig(acknowledge_no_lockout=True).",
                    code="totp_lockout_missing",
                )
        if self.reauthentication and self.lockout is None and not self.acknowledge_no_lockout:
            raise exc.configuration(
                "reauthentication routes without a lockout let a stolen session guess the "
                "password unthrottled: set lockout=LockoutConfig(...), or pass "
                "acknowledge_no_lockout=True.",
                code="reauthentication_lockout_missing",
            )

        if self.mfa and self.lockout is None and not self.acknowledge_no_lockout:
            raise exc.configuration(
                "mfa routes without a lockout let a password holder guess second factors on "
                "ticket after ticket: set lockout=LockoutConfig(...), or pass "
                "acknowledge_no_lockout=True.",
                code="mfa_lockout_missing",
            )

        # A password login asks and enrols only TOTP or a passkey; a route that verifies
        # passkeys may instead ask its passkey logins for the password alone.
        unwired = sorted(
            str.__str__(route)
            for route in _normalize_route_set(self.mfa)
            - _normalize_route_set(self.totp)
            - self._passkey_routes()
        )

        if unwired:
            raise exc.configuration(
                f"mfa routes {unwired!r} neither offer TOTP nor verify passkeys, but a "
                "password login asks for nothing else: add them to totp=... with a "
                "totp_config, or to webauthn=... with a webauthn_config.",
                code="mfa_factor_unwired",
            )

        # Both operations issue or rotate a session through the route's token lifecycle:
        # without one they would fail on every request instead of here.
        for field, routes, code, reason in (
            (
                "reauthentication",
                self.reauthentication,
                "reauthentication_token_lifecycle_missing",
                "the session it rotates needs the route's token lifecycle.",
            ),
            (
                "mfa",
                self.mfa,
                "mfa_token_lifecycle_missing",
                "a completed login issues its tokens through the route's token lifecycle.",
            ),
        ):
            stranded = sorted(
                str.__str__(route)
                for route in _normalize_route_set(routes)
                - _normalize_route_set(self.token_lifecycle)
            )

            if stranded:
                raise exc.configuration(
                    f"{field} routes {stranded!r} are not token_lifecycle routes: {reason}",
                    code=code,
                )

        if self._passkey_routes():
            if self.webauthn_config is None:
                raise exc.configuration(
                    "webauthn routes, and routes enabling the 'webauthn' method, require "
                    "webauthn_config",
                    code="webauthn_config_missing",
                )

            # Imports fido2, so a missing extra refuses the boot here, as an unknown algorithm does.
            from ...adapters.webauthn import check_algorithms

            check_algorithms(self.webauthn_config.algorithms)

            kernel = self.kernel
            ring = kernel.challenge_token_pepper if kernel is not None else None

            # Without a handle key the decoys are keyed by the challenge ring's active secret,
            # so a rotation would move them.
            if (
                self.webauthn_config.login_hints
                and kernel is not None
                and kernel.webauthn_handle_key is None
                and ring is not None
                and ring.previous
            ):
                raise exc.configuration(
                    "Rotating the challenge pepper with passkey login hints on needs "
                    "AuthnKernelConfig.webauthn_handle_key: set it to the challenge secret the "
                    "decoys were keyed by before the rotation, and keep it.",
                    code="webauthn_handle_key_missing",
                )

        # Every method resolves its principal through the route's one resolver, so a
        # resolver override needs only the route; a verifier override needs its method too.
        refuse_undeclared_overrides(
            self.resolvers, self.authn, field="resolvers", declared_field="authn"
        )
        refuse_undeclared_overrides(
            self.knowledge_factors,
            _normalize_route_set(self.reauthentication) | _normalize_route_set(self.mfa),
            field="knowledge_factors",
            declared_field="reauthentication or mfa",
        )
        verifiers: tuple[tuple[str, AuthnMethod, StrKeyMapping[object] | None], ...] = (
            ("token_verifiers", "token", self.token_verifiers),
            ("password_verifiers", "password", self.password_verifiers),
            ("api_key_verifiers", "api_key", self.api_key_verifiers),
        )

        for field, method, routes in verifiers:
            refuse_undeclared_overrides(routes, self.authn, field=field, declared_field="authn")
            unused = sorted(r for r in routes or () if method not in (self.authn or {})[r])

            if unused:
                raise exc.configuration(
                    f"{field} overrides routes {unused!r} whose authn methods do not include "
                    f"{method!r}; add {method!r} there or the override is never registered.",
                )

    # ....................... #

    def _passkey_routes(self) -> frozenset[StrKey]:
        """Every route that verifies passkeys or runs their ceremonies."""

        enabling = {route for route, methods in (self.authn or {}).items() if "webauthn" in methods}

        return frozenset(enabling | _normalize_route_set(self.webauthn))

    # ....................... #

    def _eligibility_routes(self) -> frozenset[StrKey]:
        """Every route the module registers a principal-eligibility gate for."""

        return frozenset(
            (self.authn or {}).keys()
            | _normalize_route_set(self.token_lifecycle)
            | _normalize_route_set(self.password_lifecycle)
            | _normalize_route_set(self.api_key_lifecycle)
            | _normalize_route_set(self.password_account_provisioning)
            | _normalize_route_set(self.password_reset)
            | _normalize_route_set(self.principal_deactivation)
            | _normalize_route_set(self.reauthentication)
            | _normalize_route_set(self.totp)
            | _normalize_route_set(self.recovery_codes)
            | _normalize_route_set(self.webauthn)
            | _normalize_route_set(self.mfa)
        )

    # ....................... #

    @property
    def _allows_all(self) -> bool:
        """Whether the gate admits everyone: ``"allow_all"``, or the shipped factory for it,
        which one route's instance would otherwise extend to every route. A gate factory of
        the application's own is not inspected."""

        return self.eligibility == "allow_all" or isinstance(
            self.eligibility, ConfigurableAllowAllEligibility
        )

    # ....................... #

    def framework_specs(self) -> SpecRegistry:
        """The identity documents this module may resolve, catalogued as
        :func:`~forze_identity.spec_contributions` catalogues them, for startup validation.

        The authn plane; the second-factor group with :attr:`totp` or :attr:`recovery_codes`
        routes; the passkey group with a passkey route; both with :attr:`principal_deactivation`
        routes, which deactivate TOTP and passkey credentials where they are bound; and the authz
        policy principal, which an epoch raise locks under any gate but one admitting everyone
        and a deactivation writes under any gate.
        """

        # The inventory imports every plane package, and each imports this module.
        from forze_identity.inventory import spec_contributions

        registry = spec_contributions(
            planes=["authn"],
            second_factors=bool(self.totp or self.recovery_codes or self.principal_deactivation),
            webauthn=bool(self._passkey_routes() or self.principal_deactivation),
        )

        if not self._allows_all or self.principal_deactivation:
            registry.register(policy_principal_spec, source=SpecSource.FRAMEWORK, identity=True)

        return registry

    # ....................... #

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """One finding per route whose gate is ``eligibility="allow_all"``.

        The same condition the module warns about when constructed, reported so a production
        posture can refuse it. Exempt a route by its target, ``authn_eligibility:<route>``,
        with the reason the deployment checks nobody.
        """

        if not self._allows_all:
            return ()

        return tuple(
            WiringFinding(
                source="forze_identity",
                target=f"authn_eligibility:{route}",
                rule=ALLOW_ALL_RULE,
            )
            # The value, not str(): a ``(str, Enum)`` route renders as ``Routes.MAIN``.
            for route in sorted(str.__str__(route) for route in self._eligibility_routes())
        )

    # ....................... #

    def _crypto_evidence(self, shared: AuthnSharedServices) -> _CryptoEvidence:
        """Crypto evidence for the kernel's secrets and signers (:func:`authn_crypto_evidence`),
        the passkey algorithms when a route verifies passkeys (:func:`webauthn_crypto_evidence`),
        and each verifier override that reports none of its own, with the access token's suite
        uses (:func:`authn_suite_uses`) and the secrets behind them
        (:func:`authn_secret_uses`).

        Such an override verifies keys, passwords or tokens the module cannot see, so it gets a
        presence record, ``authn.api_key:<route>`` (``bearer_secret``),
        ``authn.password:<route>`` (``password_hash``) or
        ``authn.access_token.verify:<route>`` (``mac``), carrying ``unobservable``: it reads
        ``unknown`` under every requirement it matches, never ``pass``. Read from configuration
        only.
        """

        records = list(authn_crypto_evidence(shared))
        secret_uses = authn_secret_uses(shared, records)

        if self._passkey_routes() and self.webauthn_config is not None:
            records.extend(webauthn_crypto_evidence(self.webauthn_config))

        overrides: tuple[tuple[str, CryptoPurpose, StrKeyMapping[object] | None], ...] = (
            ("authn.api_key", CryptoPurpose.BEARER_SECRET, self.api_key_verifiers),
            ("authn.password", CryptoPurpose.PASSWORD_HASH, self.password_verifiers),
            ("authn.access_token.verify", CryptoPurpose.MAC, self.token_verifiers),
        )

        for surface, purpose, factories in overrides:
            for route, factory in sorted(
                (factories or {}).items(), key=lambda item: str.__str__(item[0])
            ):
                # The freeze's own test: a factory it polls reports for itself.
                if _declares(factory, CryptoEvidenceSource, "crypto_evidence"):
                    continue

                records.append(
                    CryptoEvidence(
                        component=f"{surface}:{str.__str__(route)}",
                        purpose=purpose,
                        implementation=type(factory).__qualname__,
                        limitations=frozenset({"unobservable"}),
                    )
                )

        return _CryptoEvidence(
            records=tuple(records),
            uses=authn_suite_uses(shared),
            secrets=secret_uses,
        )

    # ....................... #

    def __call__(self) -> Deps:
        authn_map = self.authn or {}
        tl = _normalize_route_set(self.token_lifecycle)
        pl = _normalize_route_set(self.password_lifecycle)
        akl = _normalize_route_set(self.api_key_lifecycle)
        pap = _normalize_route_set(self.password_account_provisioning)
        pr = _normalize_route_set(self.password_reset)
        pd = _normalize_route_set(self.principal_deactivation)
        ra = _normalize_route_set(self.reauthentication)
        totp = _normalize_route_set(self.totp)
        rc = _normalize_route_set(self.recovery_codes)
        wa = _normalize_route_set(self.webauthn)
        mfa = _normalize_route_set(self.mfa)

        has_registrations = bool(
            authn_map or tl or pl or akl or pap or pr or pd or ra or totp or rc or wa or mfa
        )

        if not has_registrations:
            # An app may limit only its own checks, such as a key unlock, with no authn route.
            if self._source_limiter is not None:
                return Deps.plain({SourceLimitDepKey: self._source_limiter})

            return Deps()

        if self.kernel is None:
            raise exc.internal("kernel is required when registering authn dependency routes")

        shared = build_authn_shared_services(self.kernel)

        api_key_overrides_keys = frozenset((self.api_key_verifiers or {}).keys())
        token_overrides_keys = frozenset((self.token_verifiers or {}).keys())
        resolver_overrides_keys = frozenset((self.resolvers or {}).keys())
        knowledge_overrides = dict(self.knowledge_factors or {})

        # An external token verifier paired with the default JwtNativeUuidResolver
        # would trust the external IdP's ``sub`` as an internal principal UUID —
        # a UUID-shaped external subject could collide with an internal principal.
        # Scoped to token_verifiers only: api_key/password overrides (e.g. the
        # builtin local wiring) legitimately emit internal principal UUIDs.
        for name in token_overrides_keys - resolver_overrides_keys:
            methods = authn_map.get(name)

            if methods is not None and "token" in methods:
                raise exc.configuration(
                    f"token_verifiers override for route {name!r} requires an "
                    "explicit resolvers override; the default JwtNativeUuidResolver "
                    "trusts the assertion subject as an internal principal UUID, "
                    "which is unsafe for external token verifiers",
                )

        validate_shared_matches_route_sets(
            shared=shared,
            authn=authn_map,
            token_lifecycle=tl,
            password_lifecycle=pl,
            api_key_lifecycle=akl,
            password_account_provisioning=pap,
            password_reset=pr,
            reauthentication=ra,
            totp=totp,
            recovery_codes=rc,
            webauthn=wa,
            mfa=mfa,
            password_verifier_overrides=frozenset((self.password_verifiers or {}).keys()),
            api_key_verifier_overrides=api_key_overrides_keys,
            token_verifier_overrides=token_overrides_keys,
            knowledge_factor_overrides=frozenset(knowledge_overrides),
        )

        merged: Deps = Deps()

        if self._source_limiter is not None:
            merged = merged.merge(Deps.plain({SourceLimitDepKey: self._source_limiter}))

        eligibility_routes = self._eligibility_routes()
        if eligibility_routes:
            # The field is the only way to choose the gate: the routed registration here
            # conflicts with any later one for the same route, so the default is
            # non-overridable rather than merely default, and a gate other than the
            # policy-principal one is passed here or not at all.
            gates: dict[StrKey, PrincipalEligibilityDepPort]

            if self._allows_all:
                # One per route, so its posture finding names the route however it is passed.
                gates = {
                    route: ConfigurableAllowAllEligibility(route=route)
                    for route in eligibility_routes
                }

            else:
                # Neither name is left here: "allow_all" took the branch above.
                factory: PrincipalEligibilityDepPort = (
                    ConfigurablePolicyPrincipalEligibility(shared=shared)
                    if self.eligibility == "policy_principal"
                    else cast(PrincipalEligibilityDepPort, self.eligibility)
                )
                gates = dict.fromkeys(eligibility_routes, factory)

            merged = merged.merge(Deps.routed({PrincipalEligibilityDepKey: gates}))

            # Once, under the first route by name: the freeze polls each registration.
            merged = merged.merge(
                Deps.routed(
                    {
                        _CRYPTO_EVIDENCE: {
                            min(eligibility_routes, key=str.__str__): self._crypto_evidence(shared)
                        },
                    },
                ),
            )

        # One shared sink for every wired route (observability is cross-cutting,
        # like actor_claim); override per route by merging an extra routed
        # AuthnEventSinkDepKey registration after this module's output.
        if self.events is not None and eligibility_routes:
            merged = merged.merge(
                Deps.routed(
                    {
                        AuthnEventSinkDepKey: dict.fromkeys(eligibility_routes, self.events),
                    },
                ),
            )

        if pd:
            if self.authz_route is None:
                raise exc.internal(
                    "authz_route is required when principal_deactivation routes are registered",
                )
            merged = merged.merge(
                Deps.routed(
                    {
                        PrincipalDeactivationDepKey: {
                            name: ConfigurablePrincipalDeactivation(
                                route=name,
                                authz_route=self.authz_route,
                                shared=shared,
                            )
                            for name in pd
                        },
                    },
                ),
            )

        if authn_map:
            password_verifier_routes: dict[StrKey, object] = {}
            token_verifier_routes: dict[StrKey, object] = {}
            api_key_verifier_routes: dict[StrKey, object] = {}
            webauthn_verifier_routes: dict[StrKey, object] = {}
            resolver_routes: dict[StrKey, object] = {}
            authn_routes: dict[StrKey, object] = {}

            password_overrides = dict(self.password_verifiers or {})
            token_overrides = dict(self.token_verifiers or {})
            api_key_overrides = dict(self.api_key_verifiers or {})
            resolver_overrides = dict(self.resolvers or {})

            for name, methods in authn_map.items():
                methods_fs = frozenset(methods)

                if "password" in methods_fs:
                    password_verifier_routes[name] = password_overrides.get(
                        name,
                        ConfigurableArgon2PasswordVerifier(
                            shared=shared,
                            rehash_on_login=self.password_rehash_on_login,
                        ),
                    )

                if "token" in methods_fs:
                    token_verifier_routes[name] = token_overrides.get(
                        name,
                        ConfigurableForzeJwtTokenVerifier(shared=shared),
                    )

                if "api_key" in methods_fs:
                    api_key_verifier_routes[name] = api_key_overrides.get(
                        name,
                        ConfigurableHmacApiKeyVerifier(shared=shared),
                    )

                if "webauthn" in methods_fs and self.webauthn_config is not None:
                    webauthn_verifier_routes[name] = ConfigurableWebAuthn(
                        shared=shared, config=self.webauthn_config
                    )

                resolver_routes[name] = resolver_overrides.get(
                    name,
                    ConfigurableJwtNativeUuidResolver(),
                )

                authn_routes[name] = ConfigurableAuthn(
                    enabled_methods=methods_fs,
                    actor_claim=self.actor_claim,
                    lockout=self.lockout if {"password", "webauthn"} & methods_fs else None,
                    lockout_counter_route=self.lockout_counter_route,
                    source_limit=(
                        self._source_limiter if {"password", "webauthn"} & methods_fs else None
                    ),
                )

            routed_map: dict[object, dict[StrKey, object]] = {AuthnDepKey: authn_routes}

            if password_verifier_routes:
                routed_map[PasswordVerifierDepKey] = password_verifier_routes

            if token_verifier_routes:
                routed_map[TokenVerifierDepKey] = token_verifier_routes

            if api_key_verifier_routes:
                routed_map[ApiKeyVerifierDepKey] = api_key_verifier_routes

            if webauthn_verifier_routes:
                routed_map[WebAuthnVerifierDepKey] = webauthn_verifier_routes

            if resolver_routes:
                routed_map[PrincipalResolverDepKey] = resolver_routes

            merged = merged.merge(Deps.routed(routed_map))  # type: ignore[arg-type]

        if tl:
            merged = merged.merge(
                Deps.routed(
                    {
                        TokenLifecycleDepKey: {
                            name: ConfigurableTokenLifecycle(shared=shared) for name in tl
                        },
                    },
                ),
            )

        if pl:
            merged = merged.merge(
                Deps.routed(
                    {
                        PasswordLifecycleDepKey: {
                            name: ConfigurablePasswordLifecycle(
                                shared=shared,
                                revoke_sessions_on_password_change=(
                                    self.revoke_sessions_on_password_change
                                ),
                                lockout=self.lockout,
                                lockout_counter_route=self.lockout_counter_route,
                                source_limit=self._source_limiter,
                            )
                            for name in pl
                        },
                    },
                ),
            )

        # One factory per TOTP route, shared by its lifecycle and its code re-checks.
        totp_factories = (
            {
                name: ConfigurableTotpLifecycle(
                    route=name,
                    shared=shared,
                    config=self.totp_config,
                    lockout=self.lockout,
                    lockout_counter_route=self.lockout_counter_route,
                    source_limit=self._source_limiter,
                )
                for name in totp
            }
            if self.totp_config is not None
            else {}
        )

        # One factory for every passkey route: its ceremonies, its second factor and re-checks.
        passkeys = (
            ConfigurableWebAuthn(shared=shared, config=self.webauthn_config)
            if wa and self.webauthn_config is not None
            else None
        )

        if ra:
            merged = merged.merge(
                Deps.routed(
                    {
                        ReauthenticationDepKey: {
                            name: ConfigurableReauthentication(
                                shared=shared,
                                lockout=self.lockout,
                                lockout_counter_route=self.lockout_counter_route,
                                acknowledge_no_lockout=self.acknowledge_no_lockout,
                                totp=totp_factories.get(name),
                                webauthn=passkeys if name in wa else None,
                                knowledge=knowledge_overrides.get(name),
                                source_limit=self._source_limiter,
                            )
                            for name in ra
                        },
                    },
                ),
            )

        if akl:
            merged = merged.merge(
                Deps.routed(
                    {
                        ApiKeyLifecycleDepKey: {
                            name: ConfigurableApiKeyLifecycle(
                                shared=shared, authz_route=self.authz_route
                            )
                            for name in akl
                        },
                    },
                ),
            )

        if pap:
            merged = merged.merge(
                Deps.routed(
                    {
                        PasswordAccountProvisioningDepKey: {
                            name: ConfigurablePasswordAccountProvisioning(shared=shared)
                            for name in pap
                        },
                    },
                ),
            )

        if pr:
            merged = merged.merge(
                Deps.routed(
                    {
                        PasswordResetDepKey: {
                            name: ConfigurablePasswordReset(
                                shared=shared,
                                revoke_sessions_on_reset=(self.revoke_sessions_on_reset),
                            )
                            for name in pr
                        },
                    },
                ),
            )

        if totp_factories:
            merged = merged.merge(Deps.routed({TotpLifecycleDepKey: dict(totp_factories)}))

        recovery_factories = {name: ConfigurableRecoveryCodes(shared=shared) for name in rc}

        if recovery_factories:
            merged = merged.merge(Deps.routed({RecoveryCodesDepKey: dict(recovery_factories)}))

        if mfa:
            merged = merged.merge(
                Deps.routed(
                    {
                        MfaDepKey: {
                            name: ConfigurableMfa(
                                shared=shared,
                                lockout=self.lockout,
                                lockout_counter_route=self.lockout_counter_route,
                                acknowledge_no_lockout=self.acknowledge_no_lockout,
                                totp=totp_factories.get(name),
                                recovery_codes=recovery_factories.get(name),
                                webauthn=passkeys if name in wa else None,
                                knowledge=knowledge_overrides.get(name),
                                source_limit=self._source_limiter,
                            )
                            for name in mfa
                        },
                    },
                ),
            )

        if passkeys is not None:
            merged = merged.merge(
                Deps.routed(
                    {
                        WebAuthnCeremonyDepKey: dict.fromkeys(wa, passkeys),
                        WebAuthnCredentialLifecycleDepKey: dict.fromkeys(
                            wa,
                            ConfigurableWebAuthnCredentialLifecycle(
                                primary_rp_id=passkeys.config.rp_id
                            ),
                        ),
                    },
                ),
            )

        return merged
