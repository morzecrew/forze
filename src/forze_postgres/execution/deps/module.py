"""Postgres dependency module for the application kernel."""

from collections.abc import Callable, Mapping
from datetime import timedelta
from functools import partial
from typing import Any, cast, final

import attrs

from forze.application.contracts.analytics import (
    AnalyticsIngestDepKey,
    AnalyticsQueryDepKey,
)
from forze.application.contracts.authn import PrincipalEpochDepKey
from forze.application.contracts.counter import CounterAdminDepKey, CounterDepKey
from forze.application.contracts.crypto import EncryptionTier
from forze.application.contracts.deps import (
    DepKey,
    Deps,
    DepsModule,
    merge_deps,
    routed_from_mapping,
)
from forze.application.contracts.dlock import (
    DistributedLockCommandDepKey,
    DistributedLockQueryDepKey,
)
from forze.application.contracts.document import (
    DocumentCommandDepKey,
    DocumentQueryDepKey,
)
from forze.application.contracts.durable.function import (
    DurableFunctionStepDepKey,
    DurableRunAdminDepKey,
    DurableRunStoreDepKey,
    DurableScheduleStoreDepKey,
)
from forze.application.contracts.dynamic_read import DynamicReadDepKey
from forze.application.contracts.execution import LifecycleStep
from forze.application.contracts.hlc import HlcCheckpointDepKey
from forze.application.contracts.idempotency import IdempotencyDepKey
from forze.application.contracts.inbox import InboxDepKey
from forze.application.contracts.inventory import FrozenSpecRegistry, SpecRegistry
from forze.application.contracts.outbox import (
    OutboxAdminDepKey,
    OutboxCommandDepKey,
    OutboxQueryDepKey,
)
from forze.application.contracts.procedure import ProcedureCommandDepKey
from forze.application.contracts.search import (
    FederatedSearchQueryDepKey,
    HubSearchQueryDepKey,
    SearchQueryDepKey,
)
from forze.application.contracts.secrets import (
    RotatingCredentialsAdminDepKey,
    RotatingCredentialsDepKey,
)
from forze.application.contracts.tenancy import resolves_per_tenant
from forze.application.contracts.transaction import TransactionManagerDepKey
from forze.application.execution.lifecycle import FrozenLifecyclePlan
from forze.application.execution.posture import WiringFinding
from forze.base.exceptions import exc
from forze.base.primitives import MappingConverter, StrKey, StrKeyMapping

from ...kernel.catalog.introspect import PostgresIntrospector
from ...kernel.catalog.validation.validate_relation_specs import (
    warn_dynamic_relation_with_tenant_aware,
)
from ...kernel.catalog.validation.validate_tenancy import (
    PostgresTenancyRouteKind,
    PostgresTenancyRouteSpec,
    PostgresTenantIsolationMode,
    validate_postgres_tenancy_wiring,
)
from ...kernel.client import PostgresClientPort, RoutedPostgresClient
from ...kernel.relation import is_static_relation
from .configs import (
    PostgresAnalyticsConfig,
    PostgresCounterConfig,
    PostgresDistributedLockConfig,
    PostgresDocumentConfig,
    PostgresDurableRunConfig,
    PostgresDurableScheduleConfig,
    PostgresDurableStepConfig,
    PostgresDynamicReadConfig,
    PostgresFederatedSearchConfig,
    PostgresFederatedSearchLegHub,
    PostgresHlcCheckpointConfig,
    PostgresHubSearchConfig,
    PostgresIdempotencyConfig,
    PostgresInboxConfig,
    PostgresOutboxConfig,
    PostgresPrincipalEpochConfig,
    PostgresProcedureConfig,
    PostgresReadOnlyDocumentConfig,
    PostgresRotatingCredentialsConfig,
    PostgresSearchConfig,
)
from .document_binding import postgres_document_target
from .factories import (
    ConfigurablePostgresAnalytics,
    ConfigurablePostgresCounter,
    ConfigurablePostgresCounterAdmin,
    ConfigurablePostgresDistributedLock,
    ConfigurablePostgresDocument,
    ConfigurablePostgresDurableRun,
    ConfigurablePostgresDurableSchedule,
    ConfigurablePostgresDurableStep,
    ConfigurablePostgresDynamicRead,
    ConfigurablePostgresFederatedSearch,
    ConfigurablePostgresHlcCheckpoint,
    ConfigurablePostgresHubSearch,
    ConfigurablePostgresIdempotency,
    ConfigurablePostgresInbox,
    ConfigurablePostgresOutboxAdmin,
    ConfigurablePostgresOutboxCommand,
    ConfigurablePostgresOutboxQuery,
    ConfigurablePostgresPrincipalEpoch,
    ConfigurablePostgresProcedure,
    ConfigurablePostgresReadOnlyDocument,
    ConfigurablePostgresRotatingCredentials,
    ConfigurablePostgresRotatingCredentialsAdmin,
    ConfigurablePostgresSearch,
    postgres_txmanager,
)
from .keys import (
    PostgresClientDepKey,
    PostgresIntrospectorDepKey,
    PostgresSessionSettingsDepKey,
    PostgresStartupChecksDepKey,
)
from .session_settings import (
    PostgresSessionSettings,
    SessionSource,
    normalize_session_settings,
    refuse_settings_under_namespaces,
)

# ----------------------- #


def _validate_dynamic_read_route(
    *,
    route: str,
    config: PostgresDynamicReadConfig,
    client_is_routed: bool,
) -> None:
    """Refuse a dynamic-read route whose confinement cannot carry its declared threat tier.

    Only the *trust* axis is checked here. The container axis — that a route running text the
    framework did not build needs a name boundary rather than a predicate — is the shared
    statement-origin floor, declared by tagging these routes ``origin="compiled"`` where they
    are collected. That check is strictly wider than the per-route guard this plane shipped
    with, which only fired when a route said ``tenant_aware=True``: a route that scoped itself
    *not at all* asserted nothing for the guard to contradict, and read every tenant's rows.

    This one stays local because it needs something only the module knows — whether the client
    is routed. A dedicated-tier deployment answers it with credentials, and a config that could
    not see the client would demand a role it does not need.
    """

    if (
        callable(config.query_schema)
        and config.role is not None
        and not callable(config.role)
        and not client_is_routed
    ):
        raise exc.configuration(
            f"Postgres dynamic-read route {route!r} resolves a per-tenant query_schema but a "
            "single shared role. PostgresSchemaTenantProvisioner resolves the role per tenant "
            "and grants it USAGE + SELECT on that tenant's schema, so a static name collects "
            "read access to every schema it is onboarded with — and search_path is routing, "
            "not a boundary, so a statement reaches the others by naming them. The role that "
            "was meant to stop a cross-schema reference is then the thing permitting it. "
            "Resolve the role per tenant as well (tenant_id -> str), or route the client per "
            "tenant so credentials draw the boundary instead.",
            code="dynamic_read_shared_role_across_tenants",
            details={"route": route},
        )

    # Anything but the exact "trusted" takes the untrusted guard; the config refuses other values.
    if config.provenance != "trusted" and not (config.role is not None or client_is_routed):
        raise exc.configuration(
            f"Postgres dynamic-read route {route!r} declares untrusted provenance with no "
            "confinement. Statements produced by a program nobody reviews per-statement need "
            "a schema-confined role (SET LOCAL ROLE) or a routed per-tenant client; the "
            "read-only transaction alone bounds what they can write, not what they can read.",
            code="dynamic_read_untrusted_unconfined",
            details={"route": route},
        )


# ....................... #
# The rules of a document route no startup step validates, one per cause.

_UNVALIDATED = "not validated at startup; wire PostgresLifecycleModule(documents=, specs=)"
_UNVALIDATED_NO_REGISTRY = (
    "not validated at startup: the runtime has no spec registry; wire "
    "PostgresLifecycleModule(documents=, specs=), which reconciles no inventory, with specs "
    "cataloguing every bound route"
)
_UNVALIDATED_PARTITIONED = (
    "not validated at startup: the introspector is partitioned, so only an Exempt accepts it"
)
_UNVALIDATED_PER_REQUEST = (
    "not validated at startup: its relation is resolved per request, so only an Exempt accepts it"
)
_UNVALIDATED_NO_CLIENT = "not validated at startup: no startup step provides postgres.client"


def _covered(plan: FrozenLifecyclePlan) -> frozenset[str]:
    return frozenset(target for step in plan.graph.steps.values() for target in step.covers)


def _provided(plan: FrozenLifecyclePlan) -> frozenset[str]:
    return frozenset(str(cap) for step in plan.graph.steps.values() for cap in step.provides)


def _with_framework(
    specs: FrozenSpecRegistry | None, framework: FrozenSpecRegistry
) -> FrozenSpecRegistry:
    """*specs* with the framework catalogue merged in, by
    :meth:`~forze.application.contracts.inventory.SpecRegistry.register_entry`'s rules: an equal
    spec folds and stays ``FRAMEWORK``, and a different spec under a framework spec's name is
    refused. Only document entries are read from the result, so edges are not carried."""

    if specs is None:
        return framework

    if not framework.entries:
        return specs

    merged = SpecRegistry()

    for entry in (*specs.entries, *framework.entries):
        merged.register_entry(entry)

    return merged.freeze()


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class PostgresDepsModule(DepsModule):
    """Dependency module that registers Postgres clients and adapters.

    It contributes startup steps and checks (:meth:`lifecycle_steps`,
    :meth:`startup_expectations`), and registers itself so the ``Deps`` it builds carry them
    when the runtime is given those instead of the module."""

    client: PostgresClientPort
    """Pre-constructed Postgres client (single-DSN or routed). For :class:`~forze_postgres.kernel.client.RoutedPostgresClient`, set :attr:`introspector_cache_partition_key` to match tenant routing."""

    introspector_cache_partition_key: Callable[[], str | None] | None = attrs.field(
        default=None,
    )
    """When set, :class:`PostgresIntrospector` cache keys include this partition (e.g. tenant id).

    Required for correct catalog caching with database-per-tenant routing.
    """

    introspector_cache_ttl: timedelta | None = attrs.field(default=None)
    """Optional TTL for :class:`PostgresIntrospector` catalog caches (``None`` = no expiry)."""

    required_tenant_isolation: PostgresTenantIsolationMode | None = attrs.field(
        default=None,
    )
    """Declared minimum tenant isolation for this deployment (``None`` = no floor).

    When set, wiring fails closed if the derived isolation (routed client / per-route
    ``tenant_aware`` / relation resolvers) is weaker than the requirement. Set to
    ``"dedicated"`` to refuse any shared-store (``tagged``/``namespace``) wiring — the only
    model safe for untrusted callers.
    """

    required_encryption: EncryptionTier | None = attrs.field(default=None)
    """Declared minimum document field-encryption coverage (``None`` = no floor).

    When set, a document spec served by this module whose derived coverage is weaker
    is refused at resolution: ``"field"`` requires every document to declare a non-empty
    ``encryption`` policy (``FieldEncryption.encrypted``/``searchable``) and have a keyring
    wired. Documents can only ever provide per-``field`` coverage.
    """

    session_settings: Mapping[str, SessionSource] = attrs.field(
        factory=dict, converter=normalize_session_settings
    )
    """Transaction-local settings every statement on an ``rls`` route carries, by name:
    ``{"app.tenant_id": "tenant_id", "app.user_id": "principal_id"}``. A source is
    ``"tenant_id"``, ``"principal_id"``, or a callable of the execution context returning
    text or ``None``. A name is a custom ``<prefix>.<name>`` setting outside every route's
    ``param_namespace``. A call whose value cannot be resolved is refused before any
    statement."""

    ro_documents: StrKeyMapping[PostgresReadOnlyDocumentConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from read-only document names to their Postgres-specific configurations."""

    rw_documents: StrKeyMapping[PostgresDocumentConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from read-write document names to their Postgres-specific configurations."""

    searches: StrKeyMapping[PostgresSearchConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from search names to their Postgres-specific configurations."""

    hub_searches: StrKeyMapping[PostgresHubSearchConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from hub search names to their Postgres-specific configurations."""

    federated_searches: StrKeyMapping[PostgresFederatedSearchConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from federated search names to their Postgres-specific configurations."""

    tx: set[StrKey] | None = attrs.field(default=None)
    """Set of transaction routes to register."""

    analytics: StrKeyMapping[PostgresAnalyticsConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from analytics route names to their Postgres-specific configurations."""

    procedures: StrKeyMapping[PostgresProcedureConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from procedure route names to their Postgres-specific configurations."""

    dynamic_reads: StrKeyMapping[PostgresDynamicReadConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from governed dynamic-read route names to their Postgres configurations.

    The plane that executes statements the framework cannot inspect. Wiring one is the
    greppable moment a reviewer looks for — which is the whole reason it is a separate mapping
    and not a method on the analytics routes above."""

    outboxes: StrKeyMapping[PostgresOutboxConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from outbox route names to their Postgres-specific configurations."""

    inboxes: StrKeyMapping[PostgresInboxConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from inbox route names to their Postgres-specific configurations."""

    idempotencies: StrKeyMapping[PostgresIdempotencyConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from idempotency route names to their Postgres-specific configurations.

    Co-located store: the result record commits inside the business transaction, so a
    duplicate cannot re-execute after a crash between the business commit and the record."""

    counters: StrKeyMapping[PostgresCounterConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from counter route names to their Postgres-specific configurations.

    Monotonic sequence allocation over an application-provided counters table; every
    operation is one atomic upsert-increment statement. The admin (enumeration) port is
    registered from the same config, so a wired counter is always exportable."""

    dlocks: StrKeyMapping[PostgresDistributedLockConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from distributed lock spec names to their Postgres-specific configurations.

    A lease row per key on an application-provided table, with a fencing counter that
    survives releases and restarts; both lock ports are registered from the same config."""

    hlc_checkpoint: PostgresHlcCheckpointConfig | None = attrs.field(default=None)
    """Optional Postgres HLC high-water-mark store (node-global; default unwired).

    When set, the outbox flush persists the runtime's clock mark in the business
    transaction so ``hlc_checkpoint_recovery_lifecycle_step`` can resume the clock above its
    prior emissions after a restart, keeping HLC monotonicity across process boundaries.
    Unset leaves the clock resuming from ``(0, 0)`` (the prior behavior)."""

    principal_epochs: PostgresPrincipalEpochConfig | None = attrs.field(default=None)
    """Optional store of principal epochs (principal-global; default unwired), which
    verifying sessions from cached revocation states needs beside the sessions."""

    durable_step: PostgresDurableStepConfig | None = attrs.field(default=None)
    """Optional Postgres durable-function step-memo journal (execution-scoped).

    When set, registers the ``DurableFunctionStepPort`` over a ``durable_step`` table so
    steps memoize their results (exactly-once effect on replay), enabling the self-hosted
    durable saga executor. Unset leaves durability delegated to Temporal/Inngest."""

    durable_run: PostgresDurableRunConfig | None = attrs.field(default=None)
    """Optional Postgres durable-run store (execution-scoped).

    When set, registers the ``DurableRunStorePort`` over a ``durable_run`` table so run
    instances persist and a crashed run can be re-claimed and resumed. Pairs with
    :attr:`durable_step` and the ``forze_kits`` durable-function runner / recovery scanner."""

    durable_schedule: PostgresDurableScheduleConfig | None = attrs.field(default=None)
    """Optional Postgres durable-schedule store (execution-scoped).

    When set, registers the ``DurableScheduleStorePort`` over a ``durable_schedule`` table
    so recurring cron triggers fire runs on a cadence (driven by the ``forze_kits`` durable
    scheduler lifecycle step)."""

    rotating_credentials: PostgresRotatingCredentialsConfig | None = attrs.field(default=None)
    """Optional store for credentials a counterparty rotates on use (execution-scoped).

    When set, registers the ``RotatingCredentialStorePort`` over a table holding one grant
    per ``(tenant_id, ref)``, so single-use refresh tokens survive concurrent use and
    crashes. Requires the config's ``exchanger`` — the call to the provider's token
    endpoint — because no default for someone else's provider could exist. Unset leaves
    the key unregistered."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        routes: list[PostgresTenancyRouteSpec] = []
        documents = {**(self.ro_documents or {}), **(self.rw_documents or {})}

        if not self.session_settings and (
            rls := sorted(str(name) for name, cfg in documents.items() if cfg.rls)
        ):
            raise exc.configuration(
                f"Document routes {', '.join(rls)} have row level security but the module "
                "declares no session_settings for their statements to carry."
            )

        refuse_settings_under_namespaces(
            self.session_settings, (cfg.param_namespace for cfg in documents.values())
        )

        if (
            self.introspector_cache_ttl is not None
            and self.introspector_cache_ttl.total_seconds() <= 0
        ):
            raise exc.configuration("Introspector cache TTL must be positive")

        if self.hlc_checkpoint is not None and isinstance(self.client, RoutedPostgresClient):
            # The mark is node-global — one clock per runtime, spanning every tenant — and a
            # routed client resolves its backend *from* the bound tenant. Startup recovery
            # runs unbound, so ``load`` would refuse with ``tenant_required`` and the node
            # would never start; worse, the flush's advance may have a tenant bound,
            # scattering one clock's mark across tenant databases. Refused here rather than
            # at the first read, because there is no binding under which this wiring works.
            raise exc.configuration(
                "Postgres HLC checkpoint cannot use a routed client: the mark is "
                "node-global and a routed client resolves its backend from the bound "
                "tenant, which startup recovery does not have. Wire the checkpoint on a "
                "direct PostgresClient.",
            )

        if self.principal_epochs is not None and isinstance(self.client, RoutedPostgresClient):
            # A principal spans tenants, and a token is verified before a tenant is bound.
            raise exc.configuration(
                "Postgres principal epochs cannot use a routed client: a principal spans "
                "tenants, and a token is verified before a tenant is bound. Wire the epochs "
                "on a direct PostgresClient.",
            )

        if self.ro_documents:
            for name, cfg in self.ro_documents.items():
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=cfg.tenant_aware,
                        kind="document",
                        has_namespace_routing=callable(cfg.read),
                    ),
                )
                warn_dynamic_relation_with_tenant_aware(
                    route_name=str(name),
                    kind="document",
                    tenant_aware=cfg.tenant_aware,
                    fields=[("read", cfg.read)],
                )

        if self.rw_documents:
            for name, cfg in self.rw_documents.items():
                document_fields = [
                    ("read", cfg.read),
                    ("write", cfg.write),
                    ("history", cfg.history),
                ]
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=cfg.tenant_aware,
                        kind="document",
                        has_namespace_routing=resolves_per_tenant(
                            *(spec for _, spec in document_fields)
                        ),
                    ),
                )
                warn_dynamic_relation_with_tenant_aware(
                    route_name=str(name),
                    kind="document",
                    tenant_aware=cfg.tenant_aware,
                    fields=document_fields,
                )

        if self.searches:
            for name, search_cfg in self.searches.items():
                # The index is a name on the heap, not a store of its own. It counts all the
                # same: an index lives in its table's schema, so a static one beside a
                # per-tenant heap names some other table's index.
                search_fields = [
                    ("index", search_cfg.index),
                    ("read", search_cfg.read),
                    ("heap", search_cfg.heap_relation),
                ]
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=search_cfg.tenant_aware,
                        kind="search",
                        has_namespace_routing=resolves_per_tenant(
                            *(spec for _, spec in search_fields)
                        ),
                    ),
                )
                warn_dynamic_relation_with_tenant_aware(
                    route_name=str(name),
                    kind="search",
                    tenant_aware=search_cfg.tenant_aware,
                    fields=search_fields,
                )

        if self.hub_searches:
            for name, hub_search_cfg in self.hub_searches.items():
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=hub_search_cfg.tenant_aware,
                        kind="hub_search",
                    ),
                )
                warn_dynamic_relation_with_tenant_aware(
                    route_name=str(name),
                    kind="hub_search",
                    tenant_aware=hub_search_cfg.tenant_aware,
                    fields=[("hub", hub_search_cfg.hub)],
                )

                for member_name, leg in hub_search_cfg.members.items():
                    warn_dynamic_relation_with_tenant_aware(
                        route_name=f"{name}.{member_name}",
                        kind="hub_search",
                        tenant_aware=hub_search_cfg.tenant_aware,
                        fields=[
                            ("index", leg.index),
                            ("read", leg.read),
                            ("heap", leg.heap_relation),
                        ],
                    )

        if self.federated_searches:
            for name, federated_search_cfg in self.federated_searches.items():
                # A plain leg runs under its own flag, so the federation is only as scoped as
                # its least-scoped leg. A hub leg takes the federation's flag for every leg
                # it runs.
                legs_scoped = all(
                    isinstance(fed_leg, PostgresFederatedSearchLegHub)
                    or fed_leg.search.tenant_aware
                    or resolves_per_tenant(
                        fed_leg.search.index,
                        fed_leg.search.read,
                        fed_leg.search.heap_relation,
                    )
                    for fed_leg in federated_search_cfg.members.values()
                )
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=federated_search_cfg.tenant_aware and legs_scoped,
                        kind="federated_search",
                    ),
                )

                for member_name, fed_leg in federated_search_cfg.members.items():
                    if isinstance(fed_leg, PostgresFederatedSearchLegHub):
                        hub_cfg = fed_leg.hub
                        warn_dynamic_relation_with_tenant_aware(
                            route_name=f"{name}.{member_name}",
                            kind="federated_search",
                            tenant_aware=federated_search_cfg.tenant_aware,
                            fields=[("hub", hub_cfg.hub)],
                        )

                        for hub_member_name, hub_leg in hub_cfg.members.items():
                            warn_dynamic_relation_with_tenant_aware(
                                route_name=f"{name}.{member_name}.{hub_member_name}",
                                kind="federated_search",
                                tenant_aware=federated_search_cfg.tenant_aware,
                                fields=[
                                    ("index", hub_leg.index),
                                    ("read", hub_leg.read),
                                    ("heap", hub_leg.heap_relation),
                                ],
                            )

                    else:
                        search_cfg = fed_leg.search

                        warn_dynamic_relation_with_tenant_aware(
                            route_name=f"{name}.{member_name}",
                            kind="federated_search",
                            tenant_aware=federated_search_cfg.tenant_aware,
                            fields=[
                                ("index", search_cfg.index),
                                ("read", search_cfg.read),
                                ("heap", search_cfg.heap_relation),
                            ],
                        )

        if self.analytics:
            for name, analytics_cfg in self.analytics.items():
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=analytics_cfg.tenant_aware,
                        kind="analytics",
                        has_namespace_routing=resolves_per_tenant(
                            analytics_cfg.query_schema,
                            analytics_cfg.resolved_ingest_relation(),
                        ),
                    ),
                )

        if self.procedures:
            for name, procedure_cfg in self.procedures.items():
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=procedure_cfg.tenant_aware,
                        kind="procedures",
                        has_namespace_routing=callable(procedure_cfg.query_schema),
                    ),
                )

        if self.dynamic_reads:
            client_is_routed = isinstance(self.client, RoutedPostgresClient)

            for name, dynamic_read_cfg in self.dynamic_reads.items():
                _validate_dynamic_read_route(
                    route=str(name),
                    config=dynamic_read_cfg,
                    client_is_routed=client_is_routed,
                )
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=dynamic_read_cfg.tenant_aware,
                        kind="dynamic_read",
                        has_namespace_routing=callable(dynamic_read_cfg.query_schema),
                        # The whole plane, unconditionally: its statements are authored at
                        # runtime by definition, which is what `compiled` names. Deriving it
                        # from the config instead would put the plane's own definition behind
                        # a wiring flag an author could get wrong.
                        origin="compiled",
                    ),
                )

        if self.outboxes:
            for name, outbox_cfg in self.outboxes.items():
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=outbox_cfg.tenant_aware,
                        kind="outbox",
                        # The weaker of its two relations: a shared delivery log holds every
                        # tenant's records, however the outbox itself is split. A store that is
                        # not tenant-aware resolves both with no tenant, so it splits nothing.
                        has_namespace_routing=outbox_cfg.tenant_aware
                        and callable(outbox_cfg.relation)
                        and (outbox_cfg.delivery_log is None or callable(outbox_cfg.delivery_log)),
                    ),
                )

        # The inbox and idempotency stores pass their resolver the tenant only when they are
        # tenant-aware; otherwise it gets none, and every tenant lands in the one table it
        # returns. So a per-tenant table counts only on a tenant-aware store, and a static
        # one takes the tier the flag gives.
        keyed_stores: tuple[
            tuple[PostgresTenancyRouteKind, StrKeyMapping[Any] | None],
            ...,
        ] = (
            ("inbox", self.inboxes),
            ("idempotency", self.idempotencies),
        )

        for kind, store_cfgs in keyed_stores:
            for name, store_cfg in (store_cfgs or {}).items():
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=store_cfg.tenant_aware,
                        kind=kind,
                        has_namespace_routing=(
                            store_cfg.tenant_aware and callable(store_cfg.relation)
                        ),
                    ),
                )

        if self.counters:
            for name, counter_cfg in self.counters.items():
                routes.append(
                    PostgresTenancyRouteSpec(
                        name=str(name),
                        tenant_aware=counter_cfg.tenant_aware,
                        kind="counter",
                        has_namespace_routing=callable(counter_cfg.relation),
                    ),
                )
                warn_dynamic_relation_with_tenant_aware(
                    route_name=str(name),
                    kind="counter",
                    tenant_aware=counter_cfg.tenant_aware,
                    fields=[("relation", counter_cfg.relation)],
                )

        for name, lock_cfg in (self.dlocks or {}).items():
            per_tenant = callable(lock_cfg.relation)
            routes.append(
                PostgresTenancyRouteSpec(
                    name=str(name),
                    tenant_aware=lock_cfg.tenant_aware,
                    kind="dlock",
                    has_namespace_routing=per_tenant,
                    has_per_tenant_relation=per_tenant,
                    tenant_global=lock_cfg.tenant_global,
                ),
            )
            warn_dynamic_relation_with_tenant_aware(
                route_name=str(name),
                kind="dlock",
                tenant_aware=lock_cfg.tenant_aware,
                fields=[("relation", lock_cfg.relation)],
            )

        if self.rotating_credentials is not None:
            # The store holding third-party credentials must clear the same isolation floor
            # as any other route — leaving it out would let a deployment declare
            # ``dedicated`` and still serve every tenant's grants from one shared table.
            routes.append(
                PostgresTenancyRouteSpec(
                    name="rotating_credentials",
                    tenant_aware=self.rotating_credentials.tenant_aware,
                    kind="rotating_credentials",
                    has_namespace_routing=callable(self.rotating_credentials.relation),
                ),
            )
            warn_dynamic_relation_with_tenant_aware(
                route_name="rotating_credentials",
                kind="rotating_credentials",
                tenant_aware=self.rotating_credentials.tenant_aware,
                fields=[("relation", self.rotating_credentials.relation)],
            )

        # The durable routes are single optional fields rather than route maps, like
        # ``rotating_credentials`` above, and belong here for the same reason: a declared
        # floor describes the module, and a route the validator cannot see makes that
        # description narrower than it reads. The step journal's key already carries its
        # tenant, so its route adds no enforcement — it is here so a floor covers every
        # durable route or none of them.
        durable_routes: tuple[tuple[PostgresTenancyRouteKind, Any], ...] = (
            ("durable_step", self.durable_step),
            ("durable_run", self.durable_run),
            ("durable_schedule", self.durable_schedule),
        )

        for kind, durable_cfg in durable_routes:
            if durable_cfg is None:
                continue

            routes.append(
                PostgresTenancyRouteSpec(
                    name=kind,
                    tenant_aware=durable_cfg.tenant_aware,
                    kind=kind,
                    has_namespace_routing=callable(durable_cfg.relation),
                ),
            )
            warn_dynamic_relation_with_tenant_aware(
                route_name=kind,
                kind=kind,
                tenant_aware=durable_cfg.tenant_aware,
                fields=[("relation", durable_cfg.relation)],
            )

        # Namespace tier is now tracked per route (a DYNAMIC per-tenant relation /
        # query_schema resolver on that route) so a declared floor is enforced route by route.
        validate_postgres_tenancy_wiring(
            client_is_routed=isinstance(self.client, RoutedPostgresClient),
            introspector_cache_partition_key_set=(
                self.introspector_cache_partition_key is not None
            ),
            routes=routes,
            required_isolation=self.required_tenant_isolation,
        )

    # ....................... #

    def __call__(self) -> Deps:
        """Build a dependency container with Postgres-backed ports."""

        plain_deps = Deps.plain(
            {
                PostgresClientDepKey: self.client,
                PostgresIntrospectorDepKey: PostgresIntrospector(
                    client=self.client,
                    cache_partition_key=self.introspector_cache_partition_key,
                    cache_ttl=self.introspector_cache_ttl,
                ),
                # Built ``Deps`` carry no module, so the module registers itself to carry its
                # startup steps and checks there; wired as a module too, it counts once.
                PostgresStartupChecksDepKey: self,
            }
        )

        if self.session_settings:
            plain_deps = plain_deps.merge(
                Deps.plain(
                    {PostgresSessionSettingsDepKey: PostgresSessionSettings(self.session_settings)}
                )
            )

        search_deps = Deps()
        hub_search_deps = Deps()
        federated_search_deps = Deps()
        tx_deps = Deps()
        analytics_deps = Deps()
        procedures_deps = Deps()
        outbox_deps = Deps()

        # ``cast`` erases the factories' generic parameters (``partial`` would otherwise
        # leak them as Unknown); the encryption floor is partial-applied so the route
        # builder only deals in plain ``factory(config=...)`` callables. A read-write
        # config is also a read-only config, so the query side reuses the RO factory.
        ro_query_factory = cast(
            Callable[..., Any],
            partial(
                ConfigurablePostgresReadOnlyDocument,
                required_encryption=self.required_encryption,
            ),
        )
        rw_command_factory = cast(
            Callable[..., Any],
            partial(
                ConfigurablePostgresDocument,
                required_encryption=self.required_encryption,
            ),
        )

        doc_deps = merge_deps(
            routed_from_mapping(
                self.ro_documents,
                bindings=[(DocumentQueryDepKey, ro_query_factory)],
            ),
            routed_from_mapping(
                self.rw_documents,
                bindings=[
                    (DocumentQueryDepKey, ro_query_factory),
                    (DocumentCommandDepKey, rw_command_factory),
                ],
            ),
        )

        if self.searches:
            search_deps = search_deps.merge(
                Deps.routed(
                    {
                        SearchQueryDepKey: {
                            name: ConfigurablePostgresSearch(config=config)
                            for name, config in self.searches.items()
                        }
                    }
                )
            )

        if self.hub_searches:
            hub_search_deps = hub_search_deps.merge(
                Deps.routed(
                    {
                        HubSearchQueryDepKey: {
                            name: ConfigurablePostgresHubSearch(config=config)
                            for name, config in self.hub_searches.items()
                        }
                    }
                )
            )

        if self.federated_searches:
            federated_search_deps = federated_search_deps.merge(
                Deps.routed(
                    {
                        FederatedSearchQueryDepKey: {
                            name: ConfigurablePostgresFederatedSearch(config=config)
                            for name, config in self.federated_searches.items()
                        }
                    }
                )
            )

        if self.tx:
            tx_deps = tx_deps.merge(
                Deps.routed({TransactionManagerDepKey: dict.fromkeys(self.tx, postgres_txmanager)})
            )

        if self.analytics:
            factory = ConfigurablePostgresAnalytics
            analytics_deps = analytics_deps.merge(
                Deps.routed(
                    {
                        AnalyticsQueryDepKey: {
                            name: factory(config=config) for name, config in self.analytics.items()
                        },
                        AnalyticsIngestDepKey: {
                            name: factory(config=config) for name, config in self.analytics.items()
                        },
                    }
                )
            )

        if self.procedures:
            procedures_deps = procedures_deps.merge(
                Deps.routed(
                    {
                        ProcedureCommandDepKey: {
                            name: ConfigurablePostgresProcedure(config=config)
                            for name, config in self.procedures.items()
                        },
                    }
                )
            )

        dynamic_read_deps = Deps()

        if self.dynamic_reads:
            dynamic_read_deps = Deps.routed(
                {
                    DynamicReadDepKey: {
                        name: ConfigurablePostgresDynamicRead(config=config)
                        for name, config in self.dynamic_reads.items()
                    },
                }
            )

        if self.outboxes:
            outbox_deps = outbox_deps.merge(
                Deps.routed(
                    {
                        OutboxCommandDepKey: {
                            name: ConfigurablePostgresOutboxCommand(config=config)
                            for name, config in self.outboxes.items()
                        },
                        OutboxQueryDepKey: {
                            name: ConfigurablePostgresOutboxQuery(config=config)
                            for name, config in self.outboxes.items()
                        },
                        # Always registered, unlike the opt-in durable-run admin: quiesce and
                        # the relay's own drain depend on it, and a flag would fail them
                        # closed in every deployment that forgot to set it. It is read-only.
                        OutboxAdminDepKey: {
                            name: ConfigurablePostgresOutboxAdmin(config=config)
                            for name, config in self.outboxes.items()
                        },
                    }
                )
            )

        inbox_deps = Deps()

        if self.inboxes:
            inbox_deps = Deps.routed(
                {
                    InboxDepKey: {
                        name: ConfigurablePostgresInbox(config=config)
                        for name, config in self.inboxes.items()
                    },
                }
            )

        idempotency_deps = Deps()

        if self.idempotencies:
            idempotency_deps = Deps.routed(
                {
                    IdempotencyDepKey: {
                        name: ConfigurablePostgresIdempotency(config=config)
                        for name, config in self.idempotencies.items()
                    },
                }
            )

        counter_deps = Deps()

        if self.counters:
            counter_deps = Deps.routed(
                {
                    CounterDepKey: {
                        name: ConfigurablePostgresCounter(config=config)
                        for name, config in self.counters.items()
                    },
                    # Always registered alongside the allocation port (read-only): an
                    # export needs the enumeration exactly where counters are wired.
                    CounterAdminDepKey: {
                        name: ConfigurablePostgresCounterAdmin(config=config)
                        for name, config in self.counters.items()
                    },
                }
            )

        dlock_deps = Deps()

        if self.dlocks:
            lock_factories = {
                name: ConfigurablePostgresDistributedLock(config=config)
                for name, config in self.dlocks.items()
            }
            dlock_deps = Deps.routed(
                {
                    DistributedLockQueryDepKey: lock_factories,
                    DistributedLockCommandDepKey: lock_factories,
                }
            )

        hlc_checkpoint_deps = Deps()

        if self.hlc_checkpoint is not None:
            # Node-global singleton (SimpleDepPort), so a plain registration — not routed.
            hlc_checkpoint_deps = Deps.plain(
                {
                    HlcCheckpointDepKey: ConfigurablePostgresHlcCheckpoint(
                        config=self.hlc_checkpoint
                    ),
                }
            )

        principal_epoch_deps = Deps()

        if self.principal_epochs is not None:
            principal_epoch_deps = Deps.plain(
                {
                    PrincipalEpochDepKey: ConfigurablePostgresPrincipalEpoch(
                        config=self.principal_epochs
                    ),
                }
            )

        rotating_credentials_deps = Deps()

        if self.rotating_credentials is not None:
            # Execution-scoped store (SimpleDepPort): plain registration, resolved per
            # invocation so the ambient tenant scopes the row it reads.
            rotating_credentials_deps = Deps.plain(
                {
                    RotatingCredentialsDepKey: ConfigurablePostgresRotatingCredentials(
                        config=self.rotating_credentials
                    ),
                    # The control-plane scan rides on the same config: one wiring decision
                    # covers both planes, and the sweep can never see a different table
                    # than the store writes.
                    RotatingCredentialsAdminDepKey: ConfigurablePostgresRotatingCredentialsAdmin(
                        config=self.rotating_credentials
                    ),
                }
            )

        durable_step_deps = Deps()

        if self.durable_step is not None:
            # Execution-scoped step port (SimpleDepPort): plain registration, resolved per
            # scope; the active run is read from the ambient DurableRunContext, not a route.
            durable_step_deps = Deps.plain(
                {
                    DurableFunctionStepDepKey: ConfigurablePostgresDurableStep(
                        config=self.durable_step
                    ),
                }
            )

        durable_run_deps = Deps()

        if self.durable_run is not None:
            # The dual-port store implements both the run store and the admin/list port; the
            # same factory registers under both keys when admin listing is opted in.
            run_factory = ConfigurablePostgresDurableRun(
                config=self.durable_run,
                step_config=self.durable_step,
                journal=self.durable_step is not None,
            )
            run_registrations: dict[DepKey[Any], Any] = {DurableRunStoreDepKey: run_factory}

            if self.durable_run.admin:
                run_registrations[DurableRunAdminDepKey] = run_factory

            durable_run_deps = Deps.plain(run_registrations)

        durable_schedule_deps = Deps()

        if self.durable_schedule is not None:
            durable_schedule_deps = Deps.plain(
                {
                    DurableScheduleStoreDepKey: ConfigurablePostgresDurableSchedule(
                        config=self.durable_schedule
                    ),
                }
            )

        return plain_deps.merge(
            doc_deps,
            search_deps,
            tx_deps,
            hub_search_deps,
            federated_search_deps,
            analytics_deps,
            procedures_deps,
            dynamic_read_deps,
            outbox_deps,
            inbox_deps,
            idempotency_deps,
            counter_deps,
            dlock_deps,
            hlc_checkpoint_deps,
            principal_epoch_deps,
            rotating_credentials_deps,
            durable_step_deps,
            durable_run_deps,
            durable_schedule_deps,
        )

    # ....................... #

    def lifecycle_steps(
        self,
        specs: FrozenSpecRegistry | None,
        plan: FrozenLifecyclePlan,
        framework: FrozenSpecRegistry,
    ) -> tuple[LifecycleStep, ...]:
        """Validation of the framework-owned document routes *plan* leaves unchecked, run at
        startup after the pool.

        A route counts when *specs* merged with *framework* catalogues its spec as
        ``FRAMEWORK``: forze ships the model, so it knows the table a release needs, with or
        without the application's registry. Nothing is added with a partitioned introspector,
        which cannot read a catalog before a tenant is bound, or when no step of *plan* provides
        ``postgres.client``, which the check needs to run. :meth:`startup_expectations` reports
        those routes instead.

        A route a :class:`~forze_postgres.PostgresLifecycleModule` registry omits is covered
        here when it is framework-owned, and refused otherwise, whatever the introspector.

        :raises CoreException: ``configuration`` when *specs* catalogues a different spec under
            a framework spec's name; code ``postgres_schema_spec_uncatalogued`` naming each
            route a lifecycle module's registry omits that is not framework-owned.
        """

        # The lifecycle package builds on this module, so it is imported on use.
        from ..lifecycle.capabilities import POSTGRES_CLIENT_CAPABILITY
        from ..lifecycle.document_schema import (
            framework_document_schema_step,
            refuse_uncatalogued_application_routes,
        )

        registry = _with_framework(specs, framework)
        refuse_uncatalogued_application_routes(registry, self, plan)

        if (
            self.introspector_cache_partition_key is not None
            or POSTGRES_CLIENT_CAPABILITY not in _provided(plan)
        ):
            return ()

        step = framework_document_schema_step(registry, self, covered=_covered(plan))

        return () if step is None else (step,)

    def startup_expectations(
        self,
        specs: FrozenSpecRegistry | None,
        plan: FrozenLifecyclePlan,
        framework: FrozenSpecRegistry,
    ) -> tuple[WiringFinding, ...]:
        """One finding per bound document route no step of *plan* validates,
        ``postgres_document:<route>``, its rule naming why and, where wiring cannot fix it, that
        only an :class:`~forze.application.execution.Exempt` accepts it.

        Behind a partitioned introspector every route is a finding, whatever a step covers:
        no step can read a catalog before a tenant is bound. A route on a dynamic relation is
        known only per request, so no startup step checks it either, and it too is a finding
        whatever a step covers.
        """

        from ..lifecycle.capabilities import POSTGRES_CLIENT_CAPABILITY
        from ..lifecycle.document_schema import framework_document_routes

        partitioned = self.introspector_cache_partition_key is not None
        covered = _covered(plan)
        framework_routes = framework_document_routes(_with_framework(specs, framework), self)
        no_client = POSTGRES_CLIENT_CAPABILITY not in _provided(plan)
        bound: dict[str, PostgresReadOnlyDocumentConfig | PostgresDocumentConfig] = {
            str(name): config
            for mapping in (self.ro_documents, self.rw_documents)
            for name, config in (mapping or {}).items()
        }
        findings: list[WiringFinding] = []

        for route, config in sorted(bound.items()):
            target = postgres_document_target(route)

            if partitioned:
                rule = _UNVALIDATED_PARTITIONED

            elif not all(
                is_static_relation(relation)
                for relation in (
                    (config.read, config.write, config.history)
                    if isinstance(config, PostgresDocumentConfig)
                    else (config.read,)
                )
                if relation is not None
            ):
                rule = _UNVALIDATED_PER_REQUEST

            elif target in covered:
                continue

            elif route in framework_routes and no_client:
                rule = _UNVALIDATED_NO_CLIENT

            elif specs is None:
                rule = _UNVALIDATED_NO_REGISTRY

            else:
                rule = _UNVALIDATED

            findings.append(WiringFinding(source="forze_postgres", target=target, rule=rule))

        return tuple(findings)
