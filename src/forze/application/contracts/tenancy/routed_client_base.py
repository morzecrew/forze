"""Shared tenant-routed client pooling for integration packages."""

from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any, Generic, Protocol, TypeVar
from uuid import UUID

import attrs
from pydantic import BaseModel

from forze.application._logger import logger
from forze.application.contracts.secrets import (
    SecretRef,
    SecretsPort,
    TenantSecretResolver,
)
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TRANSPORT_REFUSED,
    TransportGuard,
    TransportLeg,
    building_tenant_client,
)
from forze.base.exceptions import CoreException, exc
from forze.base.primitives.fingerprint import stable_fingerprint

from .fingerprint import ensure_dsn_fingerprint, ensure_structured_fingerprint
from .registry import TenantClientRegistry, TenantPoolStats
from .tenant_hint import require_tenant_id
from .value_objects import TenantIdentity

# ----------------------- #


class _CloseableClient(Protocol):
    def close(self) -> Awaitable[None]: ...


C = TypeVar("C", bound=_CloseableClient)


# ....................... #


@attrs.define(slots=True, kw_only=True)
class RoutedTenantClientBase(Generic[C]):
    """LRU tenant pool with fingerprint dedup and optional guarded eviction.

    **Credential rotation.** A tenant's access fingerprint covers *all* credential
    fields, including secrets (see :meth:`credential_fingerprint` /
    :func:`~forze.base.primitives.build_routing_fingerprint`), so rotated credentials
    produce a different fingerprint. The fingerprint and pooled client are cached until
    explicitly invalidated, so rotation is **signal-driven** by default: wire your
    secret store's rotation notification to :meth:`evict_tenant`, which drops both the
    cached fingerprint and the client so the next access rebuilds with fresh
    credentials. For deployments without such a signal, set :attr:`fingerprint_ttl`
    (seconds) to periodically re-resolve credentials and rebuild only when the
    fingerprint actually changed.

    "Next access rebuilds" cuts both ways for anything still *using* the evicted
    client: unguarded (the default), eviction disposes it immediately, failing whatever
    is in flight on it; ``guarded=True`` drains it only after in-flight scopes exit.
    Long-lived streaming facades (a queue consumer) must therefore not pin one pooled
    client for the stream's lifetime — re-acquire per poll so a rotation swaps the
    stream onto fresh credentials at a poll boundary (see ``RoutedSQSClient.consume``)
    instead of tearing the consumer down.

    **Auto-rotating / short-lived credentials.** A fingerprint change is a *rebuild*
    trigger, so the fingerprint must cover exactly the fields the client captures at
    build time. A provider that mints short-lived tokens (an STS-style token
    service) must **not** feed the token into the fingerprint — every mint would
    read as a rotation and tear down a healthy pooled client. Fingerprint the stable
    identity instead (endpoint, account/workspace, key id) and build the inner
    client around a dynamic credential callback that fetches the current token per
    connection or request; the pooled client then refreshes itself, and eviction
    stays reserved for changes that genuinely require a rebuild.
    """

    secrets: SecretsPort
    """Backend used to resolve connection strings."""

    secret_ref_for_tenant: Callable[[UUID], SecretRef] | Mapping[UUID, SecretRef]
    """Build a :class:`SecretRef` for a tenant's database DSN."""

    tenant_provider: Callable[[], UUID | TenantIdentity | None]
    """Return the current tenant id (or ``None`` if unauthenticated)."""

    max_cached_tenants: int = 100
    """Maximum number of tenant pools to retain; LRU eviction closes overflow pools."""

    guarded: bool = False
    """Whether to use a guarded LRU registry underneath."""

    tenant_required_message: str = "Tenant ID is required for routed access"
    """Message to raise when a tenant ID is required but not provided."""

    fingerprint_ttl: timedelta | None = None
    """Optional TTL for credential-rotation refresh.

    When set, a tenant's cached fingerprint is re-resolved on first access after it ages
    past *fingerprint_ttl*; if the credentials changed, the pooled client is evicted and
    rebuilt. ``None`` (default) keeps fingerprints cached until :meth:`evict_tenant`
    (signal-driven rotation). Adds periodic secret-store load per active tenant, so
    prefer the signal-driven path when a rotation notification is available.
    """

    transport_guard: TransportGuard | None = None
    """The guard each tenant's leg is admitted with when its client is built. The lifecycle step
    that starts this client binds the runtime's; ``None`` until then reports and never refuses."""

    transport_target: str | None = None
    """The target this client's legs are judged and exempted under. ``None`` takes
    ``<package>:<lifecycle step id>`` from the step that starts it, or
    ``<package>:<class name>`` without one."""

    _pool: TenantClientRegistry[C, str] = attrs.field(init=False)

    _stale: bool = attrs.field(default=False, init=False)
    """Whether tenant clients admitted under a replaced guard or target may still be cached,
    until an eviction of them all completes."""

    _sources: dict[int, tuple[TransportGuard, tuple[int, UUID, object]]] = attrs.field(
        factory=dict[int, tuple[TransportGuard, tuple[int, UUID, object]]], init=False
    )
    """Each live tenant client's guard and evidence source, which the guard forgets when the
    pool drops the client."""

    _generation: int = attrs.field(default=0, init=False)
    """Publication generation, incremented whenever a guard or target replaces the one in
    force; a build is publishable only while it was confirmed under the generation in force."""

    _publication: dict[int, int] = attrs.field(factory=dict[int, int], init=False)
    """Each live tenant client's publication generation, which the pool checks before caching
    it and drops when it lets the client go."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        self._pool = TenantClientRegistry(
            max_entries=self.max_cached_tenants,
            create=self._create_client,
            dispose=self._release_client,
            guarded=self.guarded,
            current_token=lambda: self._generation,
            token_of=lambda client: self._publication.get(id(client)),
        )

        if self.fingerprint_ttl is not None and self.fingerprint_ttl.total_seconds() <= 0:
            raise exc.configuration("Fingerprint TTL must be positive")

    # ....................... #

    async def startup(
        self,
        *,
        transport_guard: TransportGuard | None = None,
        transport_target: str | None = None,
    ) -> None:
        """Mark the pool started, binding the guard and target its lifecycle step passes, as
        :meth:`adopt_transport` does.
        """

        await self.adopt_transport(
            transport_guard=transport_guard, transport_target=transport_target
        )
        await self._pool.startup()

    async def adopt_transport(
        self,
        *,
        transport_guard: TransportGuard | None = None,
        transport_target: str | None = None,
    ) -> None:
        """Bind the guard and target tenant clients are admitted with, without starting the pool.

        :param transport_guard: The runtime's guard, which replaces any held. A tenant client
            built under another guard is dropped, so its next access builds it under this one;
            where dropping them fails, the call raises and a retry drops the rest. One still
            being built is admitted under this guard before the pool caches it.
        :param transport_target: Used only when the client was built without a target. A
            tenant client built under the class's target is then dropped too.
        """

        before = self.leg_target
        changed = False

        if transport_guard is not None and transport_guard is not self.transport_guard:
            self.transport_guard = transport_guard
            changed = True

        if self.transport_target is None and transport_target is not None:
            self.transport_target = transport_target

        if self.leg_target != before:
            changed = True

        if changed:
            self._generation += 1
            self._stale = True

        if self._stale:
            # Each was admitted by the guard, and under the target, it was built with.
            await self._pool.evict_all()
            self._stale = False

    # ....................... #

    async def close(self) -> None:
        await self._pool.close()

    # ....................... #

    async def evict_tenant(self, tenant_id: UUID) -> None:
        """Drop the cached client and fingerprint for *tenant_id*.

        The credential-rotation hook: call this when a tenant's credentials change so
        the next access re-resolves the secret and rebuilds the client (see the class
        rotation contract).
        """

        await self._pool.evict(tenant_id)

    # ....................... #

    def cached_tenant_ids(self) -> tuple[UUID, ...]:
        """Best-effort snapshot of tenants with cached credentials (no lock).

        The hot-reload binder's seam: on a secret-change event it recomputes each
        cached tenant's ref via :attr:`secret_ref_for_tenant`, matches against the
        changed ref, and calls :meth:`evict_tenant` for the hits.
        """

        return self._pool.cached_tenant_ids()

    # ....................... #

    def pool_stats(self) -> TenantPoolStats:
        """Snapshot of the tenant pool's churn counters (see :class:`TenantPoolStats`).

        Feed this to ``instrument_tenant_pools`` for OpenTelemetry gauges — a
        sustained creation rate while the pool sits at capacity means LRU
        thrash, and each rebuild pays full connection establishment.
        """

        return self._pool.stats()

    # ....................... #

    async def resolve_credentials(self, tenant_id: UUID) -> Any:
        raise NotImplementedError

    async def initialize_client(self, tenant_id: UUID, creds: Any) -> C:
        raise NotImplementedError

    async def ensure_access_fingerprint(self, tenant_id: UUID) -> None:
        raise NotImplementedError

    # ....................... #

    @property
    def leg_target(self) -> str:
        """The target this client's legs are judged under (see :attr:`transport_target`)."""

        if self.transport_target is not None:
            return self.transport_target

        return f"{type(self).__module__.split('.')[0]}:{type(self).__name__}"

    def transport_leg(self, creds: Any) -> TransportLeg | None:
        """The leg a client built from *creds* will open, read without I/O.

        ``None``, the default, means this package has no adapter yet: the leg is reported as
        ``transport not judged``, refused under an enforcing production posture unless its
        target is exempt.
        """

        return None

    def transport_legs(self, tenant_id: UUID, creds: Any) -> tuple[TransportLeg, ...] | None:
        """Every leg a client built for *tenant_id* from *creds* will open, read without I/O.

        Override it for a client that opens more than one leg, or reads one from outside the
        secret. The default is :meth:`transport_leg`'s leg alone, and ``None`` where that is.
        """

        leg = self.transport_leg(creds)

        return None if leg is None else (leg,)

    def _admitted_legs(self, client: C, legs: tuple[TransportLeg, ...]) -> tuple[TransportLeg, ...]:
        """The legs the pool confirms once *client* is built: *legs*, by default.

        Override it for a client admitted on one of several alternatives, such as the first
        bootstrap server that passes, to confirm the one it was admitted on. Each must be a leg
        the build admitted, or the build fails with an ``internal`` error.
        """

        return legs

    async def _rebind_client(
        self,
        client: C,
        tenant_id: UUID,
        creds: Any,
        guard: TransportGuard,
        target: str,
    ) -> C:
        """Bring an already-built *client* onto *guard* and *target* after a mid-build
        replacement, returning the client to publish.

        The default leaves *client* as it is; an adapter whose client holds the guard or a
        connection it cannot reconfigure overrides this to rebind or rebuild it.
        """

        return client

    # ....................... #

    async def _create_client(self, tenant_id: UUID) -> C:
        creds = await self.resolve_credentials(tenant_id)
        # This build's evidence source, held by the guard in memory and never exported: a
        # tenant's next client, built while this one lives on, is a source of its own.
        source = (id(self), tenant_id, object())
        client, guard, target, saved = await self._admit_legs(tenant_id, creds, source)
        in_force = self.transport_guard or DEFAULT_TRANSPORT_GUARD
        now_target = self.leg_target
        generation = self._generation

        # A guard or target adopted while the client was built judges the facts this build
        # actually opened, not a fresh description of a connection under the new policy, with
        # nothing awaited between this and the pool caching it.
        if guard is not in_force or target != now_target:
            contexts = self._recorded_contexts(guard, source, saved or ())
            guard.forget(source)

            try:
                self._refuse_changed_ca_file(guard, in_force, now_target)
                self._re_admit_legs(
                    saved,
                    in_force,
                    now_target,
                    source,
                    contexts,
                    previous_target=target,
                )
                rebound = await self._rebind_client(client, tenant_id, creds, in_force, now_target)

                if rebound is not client:
                    replaced = client
                    client = rebound

                    # A failed close of the predecessor must not discard the successor.
                    try:
                        await self._dispose_client(replaced)

                    except Exception:
                        logger.exception(
                            "transport.tenant.dispose_failed",
                            tenant_id=str(tenant_id),
                            target=now_target,
                        )

            except BaseException as error:
                in_force.forget(source)

                # The refusal is what the caller hears, whatever closing the client raises.
                try:
                    await self._dispose_client(client)

                except Exception:
                    logger.exception(
                        "transport.tenant.dispose_failed",
                        tenant_id=str(tenant_id),
                        target=now_target,
                    )

                if isinstance(error, CoreException) and error.code == TRANSPORT_REFUSED:
                    logger.warning(
                        "transport.tenant.refused",
                        tenant_id=str(tenant_id),
                        target=now_target,
                    )

                raise

            guard = in_force

        self._publication[id(client)] = generation

        if saved is not None:
            self._sources[id(client)] = (guard, source)

        return client

    async def _admit_legs(
        self, tenant_id: UUID, creds: Any, source: tuple[int, UUID, object]
    ) -> tuple[C, TransportGuard, str, tuple[TransportLeg, ...] | None]:
        """Build the tenant's client under the guard and target in force, admit the legs it
        opens, and return it with the guard, target and confirmed legs (``None`` unjudged)."""

        guard = self.transport_guard or DEFAULT_TRANSPORT_GUARD
        target = self.leg_target
        legs = self.transport_legs(tenant_id, creds)
        admitted: tuple[TransportLeg, ...] = ()

        try:
            if legs is None:
                guard.admit_unjudged(target)

            for leg in legs or ():
                guard.admit(leg, tenant=source)

            # A strict leg is settled by the client's own admission, on its own context.
            with building_tenant_client(source):
                client = await self.initialize_client(tenant_id, creds)

            try:
                # Admitted again: a strict leg the client's own admission never settled is
                # refused here.
                admitted = self._admitted_legs(client, legs or ())

                for leg in admitted:
                    if guard.strict_groups(leg.target) is None:
                        continue

                    if guard.evidence is not None and not guard.evidence.holds(source, leg):
                        raise exc.internal(
                            f"{type(self).__name__}._admitted_legs returned a leg this build "
                            "never admitted, so the pool cannot confirm it."
                        )

                    guard.admit(leg, tenant=source)

            except BaseException:
                # The refusal is what the caller hears, whatever closing the client raises.
                try:
                    await self._dispose_client(client)

                except Exception:
                    logger.exception(
                        "transport.tenant.dispose_failed",
                        tenant_id=str(tenant_id),
                        target=target,
                    )

                raise

        except BaseException as error:
            # What legs admitted before the failure showed goes with the build.
            guard.forget(source)

            # Not cached: the pool keeps nothing for a refused build, so the next call
            # re-resolves the tenant's secret, and a corrected one recovers without a restart.
            if isinstance(error, CoreException) and error.code == TRANSPORT_REFUSED:
                logger.warning(
                    "transport.tenant.refused",
                    tenant_id=str(tenant_id),
                    target=target,
                )

            raise

        return client, guard, target, (None if legs is None else admitted)

    def _refuse_changed_ca_file(
        self,
        previous: TransportGuard,
        successor: TransportGuard,
        target: str,
    ) -> None:
        """Refuse re-admission when *successor* asks for a different CA file than the one
        the already-built client was built under, so a replacement CA never silently leaves
        that client on the old anchors."""

        if previous.policy.ca_file == successor.policy.ca_file:
            return

        raise exc.configuration(
            f"Transport to {target!r} refused: replacement policy changes ca_file, so a "
            "client built under the previous policy cannot be re-admitted under it. The "
            "next access builds and admits a new client under the replacement policy.",
            code=TRANSPORT_REFUSED,
            details={"target": target, "rules": ["CA file changed"]},
        )

    def _recorded_contexts(
        self,
        guard: TransportGuard,
        source: tuple[int, UUID, object],
        legs: tuple[TransportLeg, ...],
    ) -> tuple[Any, ...]:
        """The driver contexts *guard* recorded for *source*'s built legs, where a source
        confirms *enforced* — its context is the one the driver connected on — so a replacing
        guard probes on the client's actual connections, never a background probe's context."""

        evidence = guard.evidence
        targets = getattr(evidence, "_targets", None) if evidence is not None else None
        contexts: list[Any] = []

        for leg in legs:
            context = None
            target = targets.get(leg.target) if isinstance(targets, dict) else None
            sources = getattr(target, "sources", None) if target is not None else None

            if isinstance(sources, dict):
                held = sources.get((source, "leg", (leg.host or "", leg.port)))

                if held is not None and getattr(held, "enforced", False):
                    context = getattr(held, "context", None)

            contexts.append(context)

        return tuple(contexts)

    def _re_admit_legs(
        self,
        saved: tuple[TransportLeg, ...] | None,
        guard: TransportGuard,
        target: str,
        source: tuple[int, UUID, object],
        contexts: tuple[Any, ...] = (),
        previous_target: str | None = None,
    ) -> None:
        """Judge the legs a built client actually opened under the guard and target in force
        now, refusing it where they do not meet that guard."""

        if saved is None:
            guard.admit_unjudged(target)

            return

        legs = tuple(
            attrs.evolve(leg, target=target)
            if previous_target is not None and leg.target == previous_target
            else leg
            for leg in saved
        )

        if len(contexts) != len(legs):
            contexts = (None,) * len(legs)

        for leg, context in zip(legs, contexts, strict=True):
            guard.admit(leg, tenant=source, context=context)

        for leg, context in zip(legs, contexts, strict=True):
            if guard.strict_groups(leg.target) is None:
                continue

            if guard.evidence is not None and not guard.evidence.holds(source, leg):
                raise exc.internal(
                    f"{type(self).__name__}._admitted_legs returned a leg this build never "
                    "admitted, so the pool cannot confirm it."
                )

            guard.admit(leg, tenant=source, context=context)

    # ....................... #

    async def _release_client(self, client: C) -> None:
        """Forget what the tenant's leg showed, then dispose of its client."""

        self._publication.pop(id(client), None)

        if (held := self._sources.pop(id(client), None)) is not None:
            guard, source = held
            guard.forget(source)

        await self._dispose_client(client)

    async def _dispose_client(self, client: C) -> None:
        """Close a client the pool evicted or drained. A subclass may defer the close."""

        await client.close()

    # ....................... #

    def _require_tenant_id(self) -> UUID:
        return require_tenant_id(
            self.tenant_provider,
            message=self.tenant_required_message,
        )

    # ....................... #

    def _fingerprint_expiry_check(self) -> Callable[[UUID], bool] | None:
        """Return a per-tenant staleness predicate when :attr:`fingerprint_ttl` is set."""

        ttl = self.fingerprint_ttl

        if ttl is None:
            return None

        return lambda tenant_id: self._pool.is_fingerprint_expired(tenant_id, ttl)

    # ....................... #

    @asynccontextmanager
    async def client_scope(self, tenant_id: UUID | None = None) -> AsyncGenerator[C]:
        """Scoped access to a tenant's inner client — the public seam.

        Resolves the ambient tenant, refreshes the access fingerprint (rotation
        detection), and yields the pooled backend client. This is the supported way
        to run backend calls the routed facade does not wrap; it works in both
        registry modes, and ``guarded=True`` additionally holds an eviction lease
        for the scope's lifetime (a concurrent rotation disposes the client only
        after the scope exits).

        *tenant_id* names the tenant instead of the ambient one, for a caller acting on a
        tenant it is not bound to — a provisioner onboarding it.
        """

        if tenant_id is None:
            tenant_id = self._require_tenant_id()

        await self.ensure_access_fingerprint(tenant_id)

        async with self._pool.use(tenant_id) as client:
            yield client

    # ....................... #

    async def _get_client(self) -> C:
        tenant_id = self._require_tenant_id()
        await self.ensure_access_fingerprint(tenant_id)

        return await self._pool.get(tenant_id)

    # ....................... #

    def _peek_client(self, tenant_id: UUID | None = None) -> C | None:
        if tenant_id is not None:
            return self._pool.peek(tenant_id)

        value = self.tenant_provider()

        if value is None:
            return None

        tid = value.tenant_id if isinstance(value, TenantIdentity) else value

        return self._pool.peek(tid)


# ....................... #


@attrs.define(slots=True, kw_only=True)
class DsnRoutedTenantClientBase(RoutedTenantClientBase[C]):
    """DSN-backed routed client."""

    dsn_backend: str
    """The backend used to resolve the DSN."""

    # ....................... #

    @property
    def _resolver(self) -> TenantSecretResolver:
        """The per-tenant DSN resolver bound to this client's secrets/ref/backend."""

        return TenantSecretResolver(
            secrets=self.secrets,
            ref_for_tenant=self.secret_ref_for_tenant,
            backend=self.dsn_backend,
        )

    # ....................... #

    async def resolve_credentials(self, tenant_id: UUID) -> str:
        return await self._resolver.resolve_str(tenant_id)

    # ....................... #

    def access_fingerprint_extra_parts(self, tenant_id: UUID) -> Sequence[str]:
        """Extra fingerprint parts beyond the resolved DSN (e.g. database/namespace).

        Override this — not :meth:`ensure_access_fingerprint` — to fold per-tenant
        connection facets into the access fingerprint, so the base keeps its TTL
        refresh (``is_expired``) and rotation eviction (``on_change``) wiring. Default none.
        """

        return ()

    # ....................... #

    async def ensure_access_fingerprint(self, tenant_id: UUID) -> None:
        await ensure_dsn_fingerprint(
            self._pool.get_fingerprint,
            self._pool.set_fingerprint,
            tenant_id=tenant_id,
            resolver=self._resolver,
            extra_parts=self.access_fingerprint_extra_parts(tenant_id),
            is_expired=self._fingerprint_expiry_check(),
            on_change=self._pool.evict,
        )


# ....................... #


@attrs.define(slots=True, kw_only=True)
class StructuredSecretRoutedTenantClientBase(RoutedTenantClientBase[C]):
    """Structured-secret routed client (JSON credentials resolved per tenant).

    Integration packages implement :meth:`credential_fingerprint` for their secret
    shape (workspace id, key file path, inline key material, etc.).
    """

    creds_type: type[BaseModel]
    """The type of credentials to resolve."""

    backend: str
    """The backend used to resolve the credentials."""

    # ....................... #

    @property
    def _resolver(self) -> TenantSecretResolver:
        """The per-tenant structured-secret resolver bound to this client's secrets/ref/backend."""

        return TenantSecretResolver(
            secrets=self.secrets,
            ref_for_tenant=self.secret_ref_for_tenant,
            backend=self.backend,
        )

    # ....................... #

    async def resolve_credentials(self, tenant_id: UUID) -> BaseModel:
        return await self._resolver.resolve_structured(self.creds_type, tenant_id)

    # ....................... #

    def credential_fingerprint(self, creds: BaseModel) -> str:
        """Return the LRU pool dedup key for *creds*.

        Build it with :func:`~forze.base.primitives.build_routing_fingerprint`,
        declaring every credential field **the client captures at build time** —
        including secrets — so that rotating any captured field changes the key and
        evicts the stale client. Omitting a captured secret silently defeats
        rotation detection: the pool would keep serving the stale client.

        The inverse holds for auto-rotating credentials: a field the client re-reads
        dynamically (a token callback consulted per connection or request) must stay
        **out** of the fingerprint, or every mint reads as a rotation and rebuilds a
        healthy client (see the class rotation contract).
        """

        raise NotImplementedError

    # ....................... #

    def access_fingerprint_extra_parts(self, tenant_id: UUID) -> Sequence[str]:
        """Per-tenant facets the client captures at build time from outside the secret.

        The structured counterpart of the DSN base's hook: override it, not
        :meth:`ensure_access_fingerprint`, so a change to one of them evicts the client as a
        credential rotation does. Default none, which leaves the fingerprint as it was.
        """

        return ()

    # ....................... #

    async def ensure_access_fingerprint(self, tenant_id: UUID) -> None:
        async def _fingerprint() -> str:
            resolved = await self.resolve_credentials(tenant_id)
            fingerprint = self.credential_fingerprint(resolved)
            extra = self.access_fingerprint_extra_parts(tenant_id)

            return stable_fingerprint(fingerprint, *extra) if extra else fingerprint

        await ensure_structured_fingerprint(
            self._pool.get_fingerprint,
            self._pool.set_fingerprint,
            tenant_id=tenant_id,
            fingerprint=_fingerprint,
            is_expired=self._fingerprint_expiry_check(),
            on_change=self._pool.evict,
        )
