"""Configurable authn dependency factories resolving document ports from execution context."""

import functools
from collections.abc import Callable
from ipaddress import IPv4Address, IPv6Address
from typing import TYPE_CHECKING, cast, final

import attrs
from pydantic import BaseModel

from forze.application.contracts.authn import (
    ApiKeyLifecyclePort,
    ApiKeyStatesPort,
    ApiKeyVerifierDepKey,
    ApiKeyVerifierPort,
    AuthnEventEmitter,
    AuthnEventSink,
    AuthnPort,
    AuthnSpec,
    KnowledgeFactorDepPort,
    KnowledgeFactorPort,
    MfaPort,
    PasswordAccountProvisioningPort,
    PasswordLifecyclePort,
    PasswordResetPort,
    PasswordVerifierDepKey,
    PasswordVerifierPort,
    PrincipalDeactivationPort,
    PrincipalEligibilityDepKey,
    PrincipalEligibilityPort,
    PrincipalEpochDepKey,
    PrincipalResolverDepKey,
    PrincipalResolverPort,
    ReauthenticationPort,
    RecoveryCodesPort,
    RevocationStatesDepKey,
    RevocationStatesPort,
    RevocationStatesSpec,
    TokenLifecycleDepKey,
    TokenLifecyclePort,
    TokenVerifierDepKey,
    TokenVerifierPort,
    TotpLifecyclePort,
    WebAuthnCredentialLifecyclePort,
    WebAuthnVerifierDepKey,
    WebAuthnVerifierPort,
    resolve_authn_event_emitter,
)
from forze.application.contracts.authz import AuthzSpec, PrincipalRegistryDepKey
from forze.application.contracts.counter import CounterSpec
from forze.application.contracts.crypto import (
    CryptoPolicyDepKey,
    KeyringDepKey,
    SecurityFloorDepKey,
)
from forze.application.contracts.deps import Requirement, backend_of, implements
from forze.application.contracts.document import (
    DocumentCommandDepKey,
    DocumentCommandHookDepKey,
    DocumentCommandPort,
    DocumentQueryDepKey,
    DocumentQueryPort,
    DocumentSpec,
)
from forze.application.execution import ExecutionContext, WiringFinding
from forze.application.execution.context import InvocationSurface
from forze.application.integrations.authn import (
    LOCKOUT_COUNTER_ROUTE,
    ConfigurableSourceLimit,
    LockoutConfig,
    LoggingAuthnEventSink,
    LoginLockoutGuard,
)
from forze.base.exceptions import exc
from forze.base.primitives import StrKey
from forze.base.validators import require_bool_flags
from forze.domain.models import BaseDTO, Document
from forze_identity.authz.application import policy_principal_spec
from forze_identity.authz.domain.models.policy_principal import ReadPolicyPrincipal

from ..._logger import logger
from ...adapters import (
    ApiKeyLifecycleAdapter,
    PasswordAccountProvisioningAdapter,
    PasswordLifecycleAdapter,
    PasswordResetAdapter,
    ReauthenticationAdapter,
    TokenLifecycleAdapter,
)
from ...adapters.challenge_store import AuthnChallengeStore
from ...adapters.credential_deactivation import AuthnCredentialDeactivationHelper
from ...adapters.knowledge_factor import PasswordAccountKnowledgeFactor
from ...adapters.mfa import MfaAdapter
from ...adapters.principal_deactivation import PrincipalDeactivationAdapter
from ...adapters.principal_eligibility import (
    AdmittedTokenEligibilityAdapter,
    AllowAllPrincipalEligibilityAdapter,
    PolicyPrincipalEligibilityAdapter,
)
from ...adapters.recovery_codes import RecoveryCodesAdapter
from ...adapters.totp import TotpAdapter
from ...adapters.webauthn_credentials import WebAuthnCredentialLifecycleAdapter
from ...application.specs import (
    api_key_account_spec,
    challenge_spec,
    identity_mapping_spec,
    password_account_spec,
    password_invite_spec,
    password_reset_spec,
    recovery_code_set_spec,
    session_spec,
    totp_credential_spec,
    webauthn_credential_spec,
)
from ...orchestrator import AuthnOrchestrator
from ...resolvers import (
    DeterministicUuidResolver,
    JwtNativeUuidResolver,
    MappingTableResolver,
)
from ...services import (
    ApiKeyEligibilitySkip,
    ApiKeyRevocation,
    PolicyPrincipalEpochHook,
    RevocationStates,
    SessionRevocation,
    TotpConfig,
)
from ...services.webauthn import WebAuthnConfig
from ...verifiers import (
    Argon2PasswordVerifier,
    ForzeJwtTokenVerifier,
    HmacApiKeyVerifier,
)
from .configs import AuthnSharedServices

if TYPE_CHECKING:
    from ...adapters.webauthn import WebAuthnAdapter

# ----------------------- #

ALLOW_ALL_RULE = "admits every principal: deactivating one does not stop its authentication"
"""The rule an ``eligibility="allow_all"`` finding reports, for every route it covers."""

_POLICY_PRINCIPAL_REMEDY = (
    "Wire the authz plane's policy principal document, pass AuthnDepsModule(eligibility=...) a "
    'gate over your own principal registry, or declare eligibility="allow_all".'
)

# ....................... #


def _resolve_eligibility(
    ctx: ExecutionContext,
    spec: AuthnSpec,
) -> PrincipalEligibilityPort:
    return ctx.deps.provide(PrincipalEligibilityDepKey, route=spec.name)(ctx, spec)


# ....................... #


def _session_revocation(
    ctx: ExecutionContext,
    spec: AuthnSpec,
    shared: AuthnSharedServices | None,
    *,
    raises: bool = True,
) -> SessionRevocation | None:
    """The fast path's reads and writes for this request, or ``None`` when not configured.
    *raises* is ``False`` for a consumer that never raises an epoch, which then resolves no
    policy principals to lock."""

    config = shared.revocation_states if shared is not None else None

    if config is None:
        return None

    return SessionRevocation(
        config=config,
        states=_revocation_states(ctx, config),
        epochs=ctx.deps.provide(PrincipalEpochDepKey)(ctx),
        sessions=ctx.doc.query(session_spec),
        in_transaction=lambda: ctx.tx_ctx.depth() > 0,
        defer=ctx.tx_ctx.run_or_defer,
        principals=_principals_to_lock(ctx, spec) if raises else None,
    )


def _principals_to_lock(
    ctx: ExecutionContext,
    spec: AuthnSpec,
) -> DocumentQueryPort[ReadPolicyPrincipal] | None:
    """The policy principals an epoch raise locks first, or ``None``: where an issue locks no
    principal (``eligibility="allow_all"``), none is registered, or a locking read on their
    backend excludes nothing."""

    # The lookup an issue's provide makes: the route, then the plain fallback.
    eligibility = (
        ctx.deps.provide(PrincipalEligibilityDepKey, route=spec.name)
        if ctx.deps.exists(PrincipalEligibilityDepKey, route=spec.name)
        or ctx.deps.exists(PrincipalEligibilityDepKey)
        else None
    )

    if eligibility is None or isinstance(eligibility, ConfigurableAllowAllEligibility):
        return None

    if not ctx.deps.resolvable(DocumentQueryDepKey, route=policy_principal_spec.name):
        return None

    principals = ctx.doc.query(policy_principal_spec)

    return principals if _locks_exclude(principals) else None


def _api_key_revocation(
    ctx: ExecutionContext,
    shared: AuthnSharedServices | None,
    *,
    spec: AuthnSpec | None = None,
) -> ApiKeyRevocation | None:
    """The API-key fast path's reads and writes, or ``None`` without ``key_mac``. With *spec*,
    the route a verifier runs on: there a key may skip the eligibility read, as a token does."""

    config = shared.revocation_states if shared is not None else None

    if config is None or config.key_mac is None:
        return None

    states = _revocation_states(ctx, config)

    if not implements(states, ApiKeyStatesPort):
        raise exc.configuration(
            f"RevocationStates.key_mac verifies API keys from cached states, but the states "
            f"store on route {config.route!r} does not implement ApiKeyStatesPort.",
            code="authn_api_key_states_unsupported",
        )

    return ApiKeyRevocation(
        config=config,
        states=cast(ApiKeyStatesPort, states),
        accounts=ctx.doc.query(api_key_account_spec),
        in_transaction=lambda: ctx.tx_ctx.depth() > 0,
        defer=ctx.tx_ctx.run_or_defer,
        skip=_api_key_skip(ctx, spec, config, states) if spec is not None else None,
    )


def _api_key_skip(
    ctx: ExecutionContext,
    spec: AuthnSpec,
    config: RevocationStates,
    states: RevocationStatesPort,
) -> ApiKeyEligibilitySkip | None:
    """What lets a key admitted from its state skip the eligibility read on *spec*'s route, or
    ``None`` where that route's eligibility never skips."""

    # The lookup an issue's provide makes: the route, then the plain fallback.
    registered = ctx.deps.exists(PrincipalEligibilityDepKey, route=spec.name) or ctx.deps.exists(
        PrincipalEligibilityDepKey
    )

    if not registered or not isinstance(
        ctx.deps.provide(PrincipalEligibilityDepKey, route=spec.name),
        ConfigurablePolicyPrincipalEligibility,
    ):
        return None

    principals = ctx.doc.query(policy_principal_spec)

    if not _skips_eligibility(ctx, config, principals):
        return None

    return ApiKeyEligibilitySkip(
        states=states,
        epochs=ctx.deps.provide(PrincipalEpochDepKey)(ctx),
        principals=principals,
    )


def _caller_key_revocation(
    ctx: ExecutionContext,
    shared: AuthnSharedServices | None,
) -> ApiKeyRevocation | None:
    """The re-check a mint runs on its caller's API key, or ``None`` when no key can be admitted
    from a state here: without ``key_mac``, or without an API-key store to read.

    It only reads the caller's key row, so the store's query port is enough; without
    ``key_mac`` the store is never probed.
    """

    config = shared.revocation_states if shared is not None else None

    if config is None or config.key_mac is None:
        return None

    if not ctx.deps.resolvable(DocumentQueryDepKey, route=api_key_account_spec.name):
        return None

    return _api_key_revocation(ctx, shared)


def _revocation_states(ctx: ExecutionContext, config: RevocationStates) -> RevocationStatesPort:
    return ctx.deps.resolve_configurable(
        ctx,
        RevocationStatesDepKey,
        RevocationStatesSpec(name=config.route),
        route=config.route,
    )


# ....................... #


def _resolve_events(
    ctx: ExecutionContext,
    spec: AuthnSpec,
) -> AuthnEventEmitter | None:
    """Resolve the route's optional event emitter (``None`` = emission off)."""

    return resolve_authn_event_emitter(ctx, spec)


# ----------------------- #
# Verifier factories


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableArgon2PasswordVerifier:
    """Build :class:`Argon2PasswordVerifier` from the shared password service + ``ctx`` document port."""

    shared: AuthnSharedServices

    rehash_on_login: bool = attrs.field(default=False)
    """When ``True``, wire the password account command port so stored hashes are
    upgraded to current Argon2 parameters after a successful login."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "rehash_on_login")

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> PasswordVerifierPort:
        _ = spec

        if self.shared.password_svc is None:
            raise exc.internal(
                "Password verifier requires kernel.password",
            )

        pa_cmd = ctx.doc.command(password_account_spec) if self.rehash_on_login else None

        return Argon2PasswordVerifier(
            password_svc=self.shared.password_svc,
            pa_qry=ctx.doc.query(password_account_spec),
            pa_cmd=pa_cmd,
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableForzeJwtTokenVerifier:
    """Build :class:`ForzeJwtTokenVerifier` from the shared access-token service.

    Wires :attr:`ForzeJwtTokenVerifier.session_qry` so lifecycle-issued access JWTs
    (``sid`` claim) are invalidated on logout and refresh rotation.
    """

    shared: AuthnSharedServices

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> TokenVerifierPort:
        _ = spec

        if self.shared.access_svc is None:
            raise exc.internal(
                "Forze JWT token verifier requires kernel.access_token_secret",
            )

        policy = (
            ctx.deps.provide(CryptoPolicyDepKey) if ctx.deps.exists(CryptoPolicyDepKey) else None
        )
        floor = (
            ctx.deps.provide(SecurityFloorDepKey) if ctx.deps.exists(SecurityFloorDepKey) else None
        )

        return ForzeJwtTokenVerifier(
            access_svc=self.shared.access_svc,
            session_qry=ctx.doc.query(session_spec),
            revocation=_session_revocation(ctx, spec, self.shared, raises=False),
            policy=policy,
            floor=floor,
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableHmacApiKeyVerifier:
    """Build :class:`HmacApiKeyVerifier` from the shared API key service + ``ctx`` document port."""

    shared: AuthnSharedServices

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> ApiKeyVerifierPort:
        _ = spec

        if self.shared.api_key_svc is None:
            raise exc.internal(
                "API key verifier requires kernel.api_key_pepper",
            )

        return HmacApiKeyVerifier(
            api_key_svc=self.shared.api_key_svc,
            ak_qry=ctx.doc.query(api_key_account_spec),
            revocation=_api_key_revocation(ctx, self.shared, spec=spec),
        )


# ....................... #
# Resolver factories


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableJwtNativeUuidResolver:
    """Build :class:`JwtNativeUuidResolver` (no execution-context dependencies)."""

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> PrincipalResolverPort:
        _ = ctx, spec
        return JwtNativeUuidResolver()


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableDeterministicUuidResolver:
    """Build :class:`DeterministicUuidResolver` (no execution-context dependencies)."""

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> PrincipalResolverPort:
        _ = ctx, spec
        return DeterministicUuidResolver()


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableMappingTableResolver:
    """Build :class:`MappingTableResolver` from the identity-mapping document ports."""

    provision_on_first_sight: bool = False
    """Whether the resolver mints new principal ids on unknown subjects."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "provision_on_first_sight")

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> PrincipalResolverPort:
        _ = spec

        cmd = ctx.doc.command(identity_mapping_spec) if self.provision_on_first_sight else None

        return MappingTableResolver(
            qry=ctx.doc.query(identity_mapping_spec),
            cmd=cmd,
            provision_on_first_sight=self.provision_on_first_sight,
        )


# ....................... #
# Orchestrator factory


@functools.cache
def _warn_http_check_without_address() -> None:
    logger.warning(
        "authn.source_limit.no_client_address",
        detail=(
            "a credential check on the http surface found no client address, so it runs as "
            "without a source limit: it reserves nothing for its source and counts on the bare "
            "lockout keys; bind the address with InvocationMetadataMiddleware"
        ),
    )


def _client_address_reader(
    ctx: ExecutionContext,
) -> Callable[[], IPv4Address | IPv6Address | None]:
    """Read the call's client address per check, warning once per process when a check on the
    ``http`` surface finds none: a middleware order that binds no address would otherwise turn
    the source limit off without saying so."""

    def read() -> IPv4Address | IPv6Address | None:
        address = ctx.inv_ctx.get_client_address()

        if address is None:
            metadata = ctx.inv_ctx.get_metadata()

            if metadata is not None and metadata.surface == InvocationSurface.HTTP:
                _warn_http_check_without_address()

        return address

    return read


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableAuthn:
    """Build :class:`AuthnOrchestrator` by composing per-method verifiers + resolver from deps."""

    enabled_methods: frozenset[str]
    """Snapshot of :attr:`AuthnSpec.enabled_methods`; pre-baked at registration time."""

    actor_claim: str | None = attrs.field(default=None)
    """Token claim carrying the RFC 8693 delegation actor; ``None`` ignores delegation."""

    lockout: LockoutConfig | None = attrs.field(default=None)
    """Optional fixed-window login lockout policy for the password and passkey paths; ``None``
    disables it."""

    lockout_counter_route: StrKey = attrs.field(default=LOCKOUT_COUNTER_ROUTE)
    """Counter route the lockout guard resolves its ``CounterPort`` from (plain
    registrations match any route, so a single app-wide counter backend suffices)."""

    source_limit: ConfigurableSourceLimit | None = attrs.field(default=None)
    """The module's one source limit, shared with every route; ``None`` disables it."""

    # ....................... #

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> AuthnPort:
        # Re-validate against the live spec to guard against route name reuse with
        # mismatched method sets (the registration snapshot wins).
        if frozenset(spec.enabled_methods) != self.enabled_methods:
            raise exc.internal(
                "AuthnSpec.enabled_methods does not match the enabled_methods registered "
                f"for route '{spec.name}'",
            )

        password_v: PasswordVerifierPort | None = None
        token_v: TokenVerifierPort | None = None
        api_key_v: ApiKeyVerifierPort | None = None
        webauthn_v: WebAuthnVerifierPort | None = None

        if "password" in self.enabled_methods:
            password_v = ctx.deps.provide(PasswordVerifierDepKey, route=spec.name)(ctx, spec)

        if "token" in self.enabled_methods:
            token_v = ctx.deps.provide(TokenVerifierDepKey, route=spec.name)(ctx, spec)

        if "api_key" in self.enabled_methods:
            api_key_v = ctx.deps.provide(ApiKeyVerifierDepKey, route=spec.name)(ctx, spec)

        if "webauthn" in self.enabled_methods:
            webauthn_v = ctx.deps.provide(WebAuthnVerifierDepKey, route=spec.name)(ctx, spec)

        resolver = ctx.deps.provide(PrincipalResolverDepKey, route=spec.name)(ctx, spec)
        eligibility = _resolve_eligibility(ctx, spec)

        guard: LoginLockoutGuard | None = None

        if self.lockout is not None:
            guard = LoginLockoutGuard(
                counter=ctx.counter(CounterSpec(name=self.lockout_counter_route)),
                config=self.lockout,
            )

        return AuthnOrchestrator(
            resolver=resolver,
            eligibility=eligibility,
            enabled_methods=self.enabled_methods,
            password_verifier=password_v,
            token_verifier=token_v,
            api_key_verifier=api_key_v,
            webauthn_verifier=webauthn_v,
            actor_claim=self.actor_claim,
            events=_resolve_events(ctx, spec),
            lockout=guard,
            completes_login=spec.mfa.mode == "off",
            source_limit=self.source_limit(ctx) if self.source_limit is not None else None,
            client_address=_client_address_reader(ctx),
        )


# ....................... #


_SKIP_BACKEND = "forze_postgres"
"""The backend whose locking read of the policy principal excludes a concurrent deactivation,
so an issue serializes with it: the skip's precondition, and where an epoch raise takes the
principal's row first. The mock's locking read only claims the row, so on the mock (as on
Mongo) every verification reads."""


def _on_skip_backend(port: object) -> bool:
    """Whether *port*, behind its wrappers, is built by the skip's backend."""

    return type(backend_of(port)).__module__.split(".")[0] == _SKIP_BACKEND


def _locks_exclude(principals: DocumentQueryPort[ReadPolicyPrincipal]) -> bool:
    """Whether a locking read of *principals* excludes a concurrent writer of the row."""

    return _on_skip_backend(principals)


def _skips_eligibility(
    ctx: ExecutionContext,
    config: RevocationStates,
    principals: DocumentQueryPort[ReadPolicyPrincipal],
) -> bool:
    """Whether the eligibility read may be skipped after a fast-path admission: every write that
    may deactivate a policy principal raises its epoch under *config*, signed, in its own
    transaction on the epochs' Postgres store, and a locking read of *principals* excludes a
    concurrent deactivation."""

    return (
        _deactivations_raise_epochs(ctx, config)
        # Unsigned, a cached epoch can be restored by whoever writes the states store. The
        # authz kernel refuses that configuration; a hook registered by hand reaches here.
        and config.key_mac is not None
        and _locks_exclude(principals)
        # Elsewhere a store need not report its enlistment, so a raise may commit on its own.
        and ctx.deps.exists(PrincipalEpochDepKey)
        and _on_skip_backend(ctx.deps.provide(PrincipalEpochDepKey)(ctx))
    )


def _deactivations_raise_epochs(ctx: ExecutionContext, config: RevocationStates) -> bool:
    """Whether every write that may deactivate a policy principal raises its epoch here.

    :raises CoreException: ``configuration`` when the policy principal's hook carries another
        revocation configuration: its raises would be written where this verifier never reads.
    """

    route = policy_principal_spec.name

    if not ctx.deps.exists(DocumentCommandHookDepKey, route=route):
        return False

    hook = ctx.deps.provide(DocumentCommandHookDepKey, route=route)

    if not isinstance(hook, PolicyPrincipalEpochHook):
        return False

    if hook.config != config:
        raise exc.configuration(
            "The authn and authz kernels carry different revocation states. Pass the same "
            "RevocationStates to both: the verifier reads the epochs deactivations raise.",
            code="authn_revocation_states_mismatch",
        )

    return True


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurablePolicyPrincipalEligibility:
    """Build :class:`PolicyPrincipalEligibilityAdapter` from policy principal documents.

    With revocation states on both the authn and the authz kernel, signed under ``key_mac``,
    and the policy principal on Postgres, the read is skipped right after the fast path
    admitted a token of the same principal, or an API key whose state recorded its current epoch
    (:class:`AdmittedTokenEligibilityAdapter`).
    """

    shared: AuthnSharedServices | None = None
    """Shared services; their revocation states enable the skip."""

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> PrincipalEligibilityPort:
        _ = spec
        principal_qry = ctx.doc.query(policy_principal_spec)
        adapter = PolicyPrincipalEligibilityAdapter(
            principal_qry=principal_qry,
            in_transaction=lambda: ctx.tx_ctx.depth() > 0,
        )
        config = self.shared.revocation_states if self.shared is not None else None

        if config is None or not _skips_eligibility(ctx, config, principal_qry):
            return adapter

        return AdmittedTokenEligibilityAdapter(inner=adapter)

    # ....................... #

    def requirements(self) -> tuple[Requirement, ...]:
        """The policy principal document every check reads, so wiring without it is refused
        when the registry is frozen instead of on every authentication."""

        return (
            Requirement(
                key=DocumentQueryDepKey,
                route=policy_principal_spec.name,
                remedy=_POLICY_PRINCIPAL_REMEDY,
            ),
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableAllowAllEligibility:
    """Build :class:`AllowAllPrincipalEligibilityAdapter` — no documents required.

    Built once per route, so the posture finding it reports names that route, whether the
    wiring reaches the registry as a module or as built ``Deps``.
    """

    route: StrKey
    """The route this gate is registered for."""

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> PrincipalEligibilityPort:
        _ = ctx, spec
        return AllowAllPrincipalEligibilityAdapter()

    # ....................... #

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """The route admits every principal, which a production posture refuses unless an
        ``Exempt`` names ``authn_eligibility:<route>``."""

        return (
            WiringFinding(
                source="forze_identity",
                # The value, not str(): a ``(str, Enum)`` route renders as ``Routes.MAIN``.
                target=f"authn_eligibility:{str.__str__(self.route)}",
                rule=ALLOW_ALL_RULE,
            ),
        )


# ....................... #


def _credential_store[R: BaseModel, D: Document, C: BaseDTO, U: BaseDTO](
    ctx: ExecutionContext,
    spec: DocumentSpec[R, D, C, U],
) -> tuple[DocumentQueryPort[R] | None, DocumentCommandPort[R, D, C, U] | None]:
    """The ports of a credential store the application wires, or ``(None, None)``.

    Read from the composed dependencies, not from one module's routes: an application may
    compose several authn modules, or serve a credential family from a store of its own, and a
    key any of them issues must be revoked. A store is wired when the document plane would
    resolve it: a route under the spec's name or the plain fallback, which a declared spec
    inventory also admits.

    :raises CoreException: ``configuration`` for a store whose query port is wired and command
        port is not (or the reverse): deactivation could see its credentials but not close them.
    """

    wired = [
        ctx.deps.resolvable(key, route=spec.name)
        for key in (DocumentQueryDepKey, DocumentCommandDepKey)
    ]

    if not any(wired):
        return None, None

    if not all(wired):
        raise exc.configuration(
            f"Credential store {spec.name!r} has a document query port but no command port, or "
            "the reverse; principal deactivation needs both to close its credentials.",
        )

    return ctx.doc.query(spec), ctx.doc.command(spec)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurablePrincipalDeactivation:
    """Build :class:`PrincipalDeactivationAdapter` for cascaded offboarding."""

    route: StrKey
    """The authn route this deactivation is registered for; it revokes tokens there."""

    authz_route: StrKey
    """Authz route name used to resolve :class:`PrincipalRegistryPort`."""

    shared: AuthnSharedServices | None = None
    """Shared services; their revocation states make deactivation refuse to run outside a
    transaction."""

    def requirements(self) -> tuple[Requirement, ...]:
        """The authz principal registry deactivation writes first, and the token lifecycle on
        its own route that it revokes through, so wiring without either is refused when the
        registry is frozen instead of on the first deactivation."""

        return (
            Requirement(
                key=PrincipalRegistryDepKey,
                route=self.authz_route,
                remedy=(
                    "Wire the authz plane's principal registry on that route "
                    "(AuthzDepsModule(principal_registry=...)), or drop the route from "
                    "AuthnDepsModule(principal_deactivation=...)."
                ),
            ),
            Requirement(
                key=TokenLifecycleDepKey,
                route=self.route,
                remedy=(
                    "Add the route to AuthnDepsModule(token_lifecycle=...), or drop it from "
                    "AuthnDepsModule(principal_deactivation=...)."
                ),
            ),
        )

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> PrincipalDeactivationPort:
        registry = ctx.authz.principal_registry(AuthzSpec(name=self.authz_route))
        token_lifecycle = ctx.deps.provide(TokenLifecycleDepKey, route=spec.name)(
            ctx,
            spec,
        )
        pa_qry, pa_cmd = _credential_store(ctx, password_account_spec)
        ak_qry, ak_cmd = _credential_store(ctx, api_key_account_spec)
        totp_qry, totp_cmd = _credential_store(ctx, totp_credential_spec)
        wa_qry, wa_cmd = _credential_store(ctx, webauthn_credential_spec)
        credentials = AuthnCredentialDeactivationHelper(
            pa_qry=pa_qry,
            pa_cmd=pa_cmd,
            ak_qry=ak_qry,
            ak_cmd=ak_cmd,
            totp_qry=totp_qry,
            totp_cmd=totp_cmd,
            wa_qry=wa_qry,
            wa_cmd=wa_cmd,
            key_revocation=_api_key_revocation(ctx, self.shared) if ak_qry is not None else None,
            principals=_principals_to_lock(ctx, spec),
        )
        revocation = _session_revocation(ctx, spec, self.shared, raises=False)
        stores = (
            (
                pa_cmd,
                ak_cmd,
                totp_cmd,
                wa_cmd,
                ctx.doc.command(policy_principal_spec),
                ctx.doc.command(session_spec),
            )
            if revocation is not None
            else ()
        )

        return PrincipalDeactivationAdapter(
            principal_registry=registry,
            token_lifecycle=token_lifecycle,
            credentials=credentials,
            events=_resolve_events(ctx, spec),
            revocation=revocation,
            stores=tuple(store for store in stores if store is not None),
        )


# ....................... #
# Lifecycle / provisioning factories (unchanged shapes)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableTokenLifecycle:
    """Build :class:`TokenLifecycleAdapter`."""

    shared: AuthnSharedServices

    # ....................... #

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> TokenLifecyclePort:
        _ = spec

        if self.shared.access_svc is None or self.shared.refresh_svc is None:
            raise exc.internal(
                "Token lifecycle requires kernel.access_token_secret and kernel.refresh_token_pepper",
            )

        policy = (
            ctx.deps.provide(CryptoPolicyDepKey) if ctx.deps.exists(CryptoPolicyDepKey) else None
        )
        floor = (
            ctx.deps.provide(SecurityFloorDepKey) if ctx.deps.exists(SecurityFloorDepKey) else None
        )

        return TokenLifecycleAdapter(
            access_svc=self.shared.access_svc,
            refresh_svc=self.shared.refresh_svc,
            session_qry=ctx.doc.query(session_spec),
            session_cmd=ctx.doc.command(session_spec),
            eligibility=_resolve_eligibility(ctx, spec),
            events=_resolve_events(ctx, spec),
            revocation=_session_revocation(ctx, spec, self.shared),
            key_revocation=_caller_key_revocation(ctx, self.shared),
            policy=policy,
            floor=floor,
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurablePasswordLifecycle:
    """Build :class:`PasswordLifecycleAdapter`."""

    shared: AuthnSharedServices

    revoke_sessions_on_password_change: bool = attrs.field(default=True)
    """Whether a successful password change revokes all of the principal's sessions
    ("log out everywhere"); wires the session document ports when enabled."""

    lockout: LockoutConfig | None = attrs.field(default=None)
    """Optional login lockout policy the current-password check counts toward; ``None``
    disables it."""

    lockout_counter_route: StrKey = attrs.field(default=LOCKOUT_COUNTER_ROUTE)
    """Counter route the lockout guard resolves its ``CounterPort`` from; the login's route,
    so both paths count on the same keys."""

    source_limit: ConfigurableSourceLimit | None = attrs.field(default=None)
    """The module's one source limit, the login's; with :attr:`lockout` and a client address
    the check counts on the login backstop. ``None`` without one."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "revoke_sessions_on_password_change")

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> PasswordLifecyclePort:
        _ = spec

        if self.shared.password_svc is None:
            raise exc.internal("Password lifecycle requires kernel.password")

        revoke = self.revoke_sessions_on_password_change

        return PasswordLifecycleAdapter(
            password_svc=self.shared.password_svc,
            pa_qry=ctx.doc.query(password_account_spec),
            pa_cmd=ctx.doc.command(password_account_spec),
            eligibility=_resolve_eligibility(ctx, spec),
            session_qry=ctx.doc.query(session_spec) if revoke else None,
            session_cmd=ctx.doc.command(session_spec) if revoke else None,
            revoke_sessions_on_password_change=revoke,
            events=_resolve_events(ctx, spec),
            revocation=_session_revocation(ctx, spec, self.shared) if revoke else None,
            lockout=(
                LoginLockoutGuard(
                    counter=ctx.counter(CounterSpec(name=self.lockout_counter_route)),
                    config=self.lockout,
                )
                if self.lockout is not None
                else None
            ),
            source_limit=self.source_limit(ctx) if self.source_limit is not None else None,
            client_address=_client_address_reader(ctx),
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurablePasswordAccountKnowledgeFactor:
    """Build :class:`PasswordAccountKnowledgeFactor` from the shared password service."""

    shared: AuthnSharedServices

    # ....................... #

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> KnowledgeFactorPort:
        _ = spec

        if self.shared.password_svc is None:
            raise exc.internal(
                "The password account knowledge factor requires kernel.password; or give the "
                "route a knowledge_factors entry"
            )

        return PasswordAccountKnowledgeFactor(
            password_svc=self.shared.password_svc,
            pa_qry=ctx.doc.query(password_account_spec),
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableReauthentication:
    """Build :class:`ReauthenticationAdapter`."""

    shared: AuthnSharedServices

    knowledge: KnowledgeFactorDepPort | None = attrs.field(default=None)
    """The route's knowledge factor; ``None`` checks the password account."""

    lockout: LockoutConfig | None = attrs.field(default=None)
    """Lockout policy the re-checks count on; ``None`` needs :attr:`acknowledge_no_lockout`."""

    lockout_counter_route: StrKey = attrs.field(default=LOCKOUT_COUNTER_ROUTE)
    """Counter route the lockout guard resolves its ``CounterPort`` from."""

    acknowledge_no_lockout: bool = attrs.field(default=False)
    """Accept re-checks without a lockout guard."""

    totp: "ConfigurableTotpLifecycle | None" = attrs.field(default=None)
    """The route's TOTP, so a code can be checked again; ``None``, or a spec whose
    ``mfa.factors`` lacks ``totp``, refuses codes."""

    webauthn: "ConfigurableWebAuthn | None" = attrs.field(default=None)
    """The route's passkeys, so one can be checked again; ``None``, or a spec that neither
    enables nor offers ``webauthn``, refuses passkeys."""

    source_limit: ConfigurableSourceLimit | None = attrs.field(default=None)
    """The module's one source limit, the login's; with :attr:`lockout` and a client address a
    password re-check counts on the login keys' backstops. ``None`` without one."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "acknowledge_no_lockout")

    # ....................... #

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> ReauthenticationPort:
        knowledge = (
            self.knowledge
            if self.knowledge is not None
            else ConfigurablePasswordAccountKnowledgeFactor(shared=self.shared)
        )

        return ReauthenticationAdapter(
            knowledge=knowledge(ctx, spec),
            lockout=(
                LoginLockoutGuard(
                    counter=ctx.counter(CounterSpec(name=self.lockout_counter_route)),
                    config=self.lockout,
                )
                if self.lockout is not None
                else None
            ),
            acknowledge_no_lockout=self.acknowledge_no_lockout,
            events=_resolve_events(ctx, spec),
            # Only a route that offers TOTP takes codes for a re-check.
            totp=(
                self.totp.build(ctx, spec)
                if self.totp is not None and "totp" in spec.mfa.factors
                else None
            ),
            # A route that logs in with passkeys, or offers them, checks them again.
            webauthn=(
                self.webauthn(ctx, spec)
                if self.webauthn is not None
                and "webauthn" in spec.enabled_methods | spec.mfa.factors
                else None
            ),
            source_limit=self.source_limit(ctx) if self.source_limit is not None else None,
            client_address=_client_address_reader(ctx),
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurablePasswordReset:
    """Build :class:`PasswordResetAdapter`."""

    shared: AuthnSharedServices

    revoke_sessions_on_reset: bool = attrs.field(default=True)
    """Whether a successful reset revokes all of the principal's sessions
    ("log out everywhere"); wires the session document ports when enabled."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "revoke_sessions_on_reset")

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> PasswordResetPort:
        _ = spec

        if self.shared.password_svc is None:
            raise exc.internal("Password reset requires kernel.password")

        if self.shared.reset_svc is None:
            raise exc.internal("Password reset requires kernel.reset_token_pepper")

        revoke = self.revoke_sessions_on_reset

        return PasswordResetAdapter(
            password_svc=self.shared.password_svc,
            reset_svc=self.shared.reset_svc,
            pa_qry=ctx.doc.query(password_account_spec),
            pa_cmd=ctx.doc.command(password_account_spec),
            reset_qry=ctx.doc.query(password_reset_spec),
            reset_cmd=ctx.doc.command(password_reset_spec),
            eligibility=_resolve_eligibility(ctx, spec),
            session_qry=ctx.doc.query(session_spec) if revoke else None,
            session_cmd=ctx.doc.command(session_spec) if revoke else None,
            revoke_sessions_on_reset=revoke,
            events=_resolve_events(ctx, spec),
            revocation=_session_revocation(ctx, spec, self.shared) if revoke else None,
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableApiKeyLifecycle:
    """Build :class:`ApiKeyLifecycleAdapter`."""

    shared: AuthnSharedServices

    authz_route: StrKey | None = None
    """Authz route whose principal registry checks a delegation key's agent is a service
    principal; ``None`` leaves only the eligibility gate."""

    # ....................... #

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> ApiKeyLifecyclePort:
        if self.shared.api_key_svc is None:
            raise exc.internal("API key lifecycle requires kernel.api_key_pepper")

        return ApiKeyLifecycleAdapter(
            api_key_svc=self.shared.api_key_svc,
            ak_qry=ctx.doc.query(api_key_account_spec),
            ak_cmd=ctx.doc.command(api_key_account_spec),
            eligibility=_resolve_eligibility(ctx, spec),
            principal_registry=(
                ctx.authz.principal_registry(AuthzSpec(name=self.authz_route))
                if self.authz_route is not None
                else None
            ),
            events=_resolve_events(ctx, spec),
            caller=ctx.inv_ctx.get_authn,
            revocation=_session_revocation(ctx, spec, self.shared, raises=False),
            key_revocation=_api_key_revocation(ctx, self.shared),
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurablePasswordAccountProvisioning:
    """Build :class:`PasswordAccountProvisioningAdapter`."""

    shared: AuthnSharedServices

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> PasswordAccountProvisioningPort:
        _ = spec

        if self.shared.password_svc is None:
            raise exc.internal("Password provisioning requires kernel.password")

        invite_svc = self.shared.invite_svc
        invite_qry = ctx.doc.query(password_invite_spec) if invite_svc is not None else None
        invite_cmd = ctx.doc.command(password_invite_spec) if invite_svc is not None else None

        return PasswordAccountProvisioningAdapter(
            password_svc=self.shared.password_svc,
            password_account_qry=ctx.doc.query(password_account_spec),
            password_account_cmd=ctx.doc.command(password_account_spec),
            eligibility=_resolve_eligibility(ctx, spec),
            invite_svc=invite_svc,
            invite_qry=invite_qry,
            invite_cmd=invite_cmd,
            revocation=_session_revocation(ctx, spec, self.shared, raises=False),
            key_revocation=_caller_key_revocation(ctx, self.shared),
        )


# ....................... #


def _challenge_store(ctx: ExecutionContext, shared: AuthnSharedServices) -> AuthnChallengeStore:
    if shared.challenge_svc is None:
        raise exc.internal(
            "TOTP, passkeys and multi-factor login require kernel.challenge_token_pepper"
        )

    return AuthnChallengeStore(
        token_svc=shared.challenge_svc,
        qry=ctx.doc.query(challenge_spec),
        cmd=ctx.doc.command(challenge_spec),
    )


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableTotpLifecycle:
    """Build :class:`TotpAdapter`, sealing with the keyring and counting failed codes on the
    module's lockout."""

    route: StrKey
    """The authn route this factory is registered for."""

    shared: AuthnSharedServices

    config: TotpConfig
    """TOTP parameters and acknowledgements."""

    lockout: LockoutConfig | None = None
    """Lockout policy; ``None`` only with ``config.acknowledge_no_lockout``."""

    lockout_counter_route: StrKey = attrs.field(default=LOCKOUT_COUNTER_ROUTE)
    """Counter route the lockout guard resolves its ``CounterPort`` from."""

    source_limit: ConfigurableSourceLimit | None = None
    """The module's one source limit, which a confirmation reserves a failure from; ``None``
    without one."""

    # ....................... #

    def requirements(self) -> tuple[Requirement, ...]:
        """The keyring that seals the secrets, unless plaintext is acknowledged, so wiring
        without one refuses the boot."""

        if self.config.acknowledge_plaintext:
            return ()

        return (
            Requirement(
                key=KeyringDepKey,
                route=self.route,
                remedy=(
                    "Wire a keyring (CryptoDepsModule) to seal TOTP secrets, or pass "
                    "TotpConfig(acknowledge_plaintext=True) to store them in the clear."
                ),
            ),
        )

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> TotpLifecyclePort:
        return self.build(ctx, spec)

    def build(self, ctx: ExecutionContext, spec: AuthnSpec) -> TotpAdapter:
        """The adapter, which also verifies codes for the route's other flows."""

        pa_qry = (
            ctx.doc.query(password_account_spec)
            if ctx.deps.resolvable(DocumentQueryDepKey, route=password_account_spec.name)
            else None
        )

        return TotpAdapter(
            config=self.config,
            challenges=_challenge_store(ctx, self.shared),
            qry=ctx.doc.query(totp_credential_spec),
            cmd=ctx.doc.command(totp_credential_spec),
            # A keyring seals whenever one is wired; without one the adapter refuses unless
            # plaintext is acknowledged.
            cipher=ctx.deps.provide(KeyringDepKey, route=self.route)
            if ctx.deps.exists(KeyringDepKey, route=self.route) or ctx.deps.exists(KeyringDepKey)
            else None,
            lockout=LoginLockoutGuard(
                counter=ctx.counter(CounterSpec(name=self.lockout_counter_route)),
                config=self.lockout,
            )
            if self.lockout is not None
            else None,
            pa_qry=pa_qry,
            events=_resolve_events(ctx, spec),
            source_limit=self.source_limit(ctx) if self.source_limit is not None else None,
            client_address=_client_address_reader(ctx),
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableRecoveryCodes:
    """Build :class:`RecoveryCodesAdapter`."""

    shared: AuthnSharedServices

    # ....................... #

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> RecoveryCodesPort:
        if self.shared.recovery_code_svc is None:
            raise exc.internal("Recovery codes require kernel.recovery_code_pepper")

        return RecoveryCodesAdapter(
            codes_svc=self.shared.recovery_code_svc,
            qry=ctx.doc.query(recovery_code_set_spec),
            cmd=ctx.doc.command(recovery_code_set_spec),
            events=_resolve_events(ctx, spec),
        )


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableMfa:
    """Build :class:`MfaAdapter` for the route's policy, over the route's TOTP, recovery codes,
    passkeys and knowledge factor, counting failed second factors on the module's lockout."""

    shared: AuthnSharedServices

    lockout: LockoutConfig | None = None
    """Lockout policy; ``None`` needs :attr:`acknowledge_no_lockout`."""

    lockout_counter_route: StrKey = attrs.field(default=LOCKOUT_COUNTER_ROUTE)
    """Counter route the lockout guard resolves its ``CounterPort`` from; the login's route,
    so second factors count on the login's keys."""

    acknowledge_no_lockout: bool = False
    """Accept second factors without a lockout guard."""

    totp: ConfigurableTotpLifecycle | None = None
    """The route's TOTP factory; ``None`` when the route wires no TOTP."""

    recovery_codes: ConfigurableRecoveryCodes | None = None
    """The route's recovery codes factory; ``None`` when the route wires none."""

    webauthn: "ConfigurableWebAuthn | None" = None
    """The route's passkeys factory; ``None`` when the route runs no passkey ceremonies."""

    knowledge: KnowledgeFactorDepPort | None = None
    """The route's knowledge factor; ``None`` checks the password account when
    ``kernel.password`` is set and its document is wired, and otherwise wires no ``password``
    factor."""

    source_limit: ConfigurableSourceLimit | None = None
    """The module's one source limit, the login's; with :attr:`lockout` and a client address a
    ``password`` factor counts on the login keys' backstops. ``None`` without one."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "acknowledge_no_lockout")

    # ....................... #

    def _knowledge(self, ctx: ExecutionContext, spec: AuthnSpec) -> KnowledgeFactorPort | None:
        if self.knowledge is not None:
            return self.knowledge(ctx, spec)

        if self.shared.password_svc is None or not ctx.deps.resolvable(
            DocumentQueryDepKey, route=password_account_spec.name
        ):
            return None

        return ConfigurablePasswordAccountKnowledgeFactor(shared=self.shared)(ctx, spec)

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> MfaPort:
        return MfaAdapter(
            route=str.__str__(spec.name),
            policy=spec.mfa,
            challenges=_challenge_store(ctx, self.shared),
            totp=self.totp.build(ctx, spec) if self.totp is not None else None,
            recovery_codes=(
                self.recovery_codes(ctx, spec) if self.recovery_codes is not None else None
            ),
            webauthn=self.webauthn(ctx, spec) if self.webauthn is not None else None,
            knowledge=self._knowledge(ctx, spec),
            lockout=(
                LoginLockoutGuard(
                    counter=ctx.counter(CounterSpec(name=self.lockout_counter_route)),
                    config=self.lockout,
                )
                if self.lockout is not None
                else None
            ),
            acknowledge_no_lockout=self.acknowledge_no_lockout,
            events=_resolve_events(ctx, spec),
            source_limit=self.source_limit(ctx) if self.source_limit is not None else None,
            client_address=_client_address_reader(ctx),
        )


# ....................... #

_HINTS_REMEDY = (
    "Passkey login hints resolve a login through the password accounts: wire the password "
    "account document, or turn WebAuthnConfig.login_hints off."
)

_PASSKEY_STORE_REMEDY = (
    "Wire the passkey documents (catalogue them with spec_contributions(webauthn=True)), or "
    "drop the passkey routes from AuthnDepsModule."
)


def _document_requirements(*names: StrKey) -> tuple[Requirement, ...]:
    """Both document ports of each spec in *names*, so wiring without them refuses the boot
    rather than the first passkey call."""

    return tuple(
        Requirement(key=key, route=name, remedy=_PASSKEY_STORE_REMEDY)
        for name in names
        for key in (DocumentQueryDepKey, DocumentCommandDepKey)
    )


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableWebAuthn:
    """Build :class:`~forze_identity.authn.adapters.webauthn.WebAuthnAdapter`, registered both as
    the route's passkey verifier and as its ceremonies.

    fido2 is imported when the adapter is first built, so an application without passkeys
    never needs the ``webauthn`` extra.
    """

    shared: AuthnSharedServices

    config: WebAuthnConfig
    """The relying party's configuration."""

    # ....................... #

    def requirements(self) -> tuple[Requirement, ...]:
        """The ceremonies and passkeys, and the password accounts a hinted login resolves
        through when hints are on, so wiring without them refuses the boot."""

        stores = _document_requirements(challenge_spec.name, webauthn_credential_spec.name)

        if not self.config.login_hints:
            return stores

        return (
            *stores,
            Requirement(
                key=DocumentQueryDepKey,
                route=password_account_spec.name,
                remedy=_HINTS_REMEDY,
            ),
        )

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> "WebAuthnAdapter":
        from ...adapters.webauthn import WebAuthnAdapter  # fido2, behind the webauthn extra

        pa_qry = (
            ctx.doc.query(password_account_spec)
            if ctx.deps.resolvable(DocumentQueryDepKey, route=password_account_spec.name)
            else None
        )

        return WebAuthnAdapter(
            config=self.config,
            challenges=_challenge_store(ctx, self.shared),
            qry=ctx.doc.query(webauthn_credential_spec),
            cmd=ctx.doc.command(webauthn_credential_spec),
            pa_qry=pa_qry,
            events=_resolve_events(ctx, spec),
            eligibility=_resolve_eligibility(ctx, spec),
            handle_key=self.shared.webauthn_handle_key,
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableWebAuthnCredentialLifecycle:
    """Build :class:`WebAuthnCredentialLifecycleAdapter`."""

    primary_rp_id: str | None = None
    """The primary relying party's id, which a passkey stored without one belongs to."""

    def requirements(self) -> tuple[Requirement, ...]:
        """The passkeys it manages, so wiring without them refuses the boot."""

        return _document_requirements(webauthn_credential_spec.name)

    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> WebAuthnCredentialLifecyclePort:
        return WebAuthnCredentialLifecycleAdapter(
            qry=ctx.doc.query(webauthn_credential_spec),
            cmd=ctx.doc.command(webauthn_credential_spec),
            events=_resolve_events(ctx, spec),
            primary_rp_id=self.primary_rp_id,
        )


# ....................... #
# Event sink factory


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConfigurableLoggingAuthnEventSink:
    """Build the core :class:`LoggingAuthnEventSink` (no execution-context dependencies).

    Pass as ``AuthnDepsModule(events=ConfigurableLoggingAuthnEventSink())`` for
    one structured log line per authn event.
    """

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> AuthnEventSink:
        _ = ctx, spec
        return LoggingAuthnEventSink()
