"""Configurable per-spec factories that build mock adapters for MockDepsModule."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from datetime import timedelta
from functools import partial
from typing import TYPE_CHECKING, Any, final
from uuid import UUID

import attrs

from forze.application.contracts.analytics import AnalyticsSpec
from forze.application.contracts.authn import (
    ApiKeyVerifierDepKey,
    AuthnSpec,
    PasswordVerifierDepKey,
    PrincipalEligibilityDepKey,
    PrincipalResolverDepKey,
    RevocationStatesSpec,
    TokenLifecycleDepKey,
    TokenVerifierDepKey,
    refuse_tenant_scoped_revocation_states,
    resolve_authn_event_emitter,
)
from forze.application.contracts.authz import PermissionProvider
from forze.application.contracts.cache import CachePort, CacheSpec
from forze.application.contracts.counter import (
    CounterAdminPort,
    CounterPort,
    CounterSpec,
)
from forze.application.contracts.crypto import (
    DeterministicCipherDepKey,
    KeyringDepKey,
    plaintext_gate,
)
from forze.application.contracts.deps import DepKey
from forze.application.contracts.dlock import DistributedLockSpec
from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.durable.function import DurableFunctionEventSpec
from forze.application.contracts.durable.workflow import DurableWorkflowSpec
from forze.application.contracts.dynamic_read import DynamicReadSpec
from forze.application.contracts.embeddings import EmbeddingsSpec
from forze.application.contracts.fleet import FleetSpec, refuse_tenant_scoped_route
from forze.application.contracts.graph import GraphModuleSpec
from forze.application.contracts.http import HttpServiceSpec
from forze.application.contracts.idempotency import IdempotencyPort, IdempotencySpec
from forze.application.contracts.inbox import InboxPort, InboxSpec
from forze.application.contracts.inference import InferenceSpec
from forze.application.contracts.outbox import OutboxSpec
from forze.application.contracts.procedure import ProcedureSpec
from forze.application.contracts.pubsub import PubSubCommandPort, PubSubSpec
from forze.application.contracts.queue import QueueCommandPort, QueueSpec
from forze.application.contracts.rerank import RerankSpec
from forze.application.contracts.sandbox import (
    FULL_SANDBOX_CAPABILITIES,
    SandboxSpec,
    validate_provenance,
)
from forze.application.contracts.search import (
    FederatedSearchSpec,
    HubSearchSpec,
    SearchResultSnapshotDepKey,
    SearchResultSnapshotSpec,
    SearchSpec,
)
from forze.application.contracts.series import SeriesSpec
from forze.application.contracts.storage import (
    StorageCommandPort,
    StorageQueryPort,
    StorageSpec,
    StorageUploadSessionPort,
)
from forze.application.contracts.stream import StreamCommandPort
from forze.application.contracts.stream.specs import StreamSpec
from forze.application.contracts.tenancy import TenancyMixin, TenantProviderPort
from forze.application.contracts.transaction import TransactionManagerPort
from forze.application.execution import ExecutionContext
from forze.application.execution.crypto import enforce_required_reach
from forze.application.execution.domain import domain_dispatcher_provider
from forze.application.execution.outbox import build_staging_outbox_command_for_store
from forze.application.execution.series import series_engine
from forze.application.integrations.analytics import resolve_analytics_codecs_spec
from forze.application.integrations.authn import (
    LOCKOUT_COUNTER_ROUTE,
    AuthnOrchestrator,
    LoginLockoutGuard,
)
from forze.application.integrations.crypto import resolve_document_codecs
from forze.application.integrations.graph import resolve_graph_codecs
from forze.application.integrations.outbox import StagingOutboxCommand
from forze.application.integrations.procedure import resolve_procedure_codecs_spec
from forze.application.integrations.pubsub import encrypting_pubsub_command
from forze.application.integrations.queue import encrypting_queue_command
from forze.application.integrations.search import (
    SearchResultSnapshot,
    refuse_index_sealed_by,
    resolve_search_read_codec_spec,
    resolve_snapshot_cipher,
    search_spec_encrypts,
)
from forze.application.integrations.series import SeriesEngine
from forze.application.integrations.stream import encrypting_stream_command
from forze.base.exceptions import exc
from forze.base.primitives import StrKey
from forze_mock.adapters import (
    MOCK_SANDBOX_BACKEND,
    MockAckStreamGroupAdapter,
    MockAckStreamGroupAdminAdapter,
    MockAnalyticsAdapter,
    MockCacheAdapter,
    MockCommitStreamGroupAdapter,
    MockCommitStreamGroupAdminAdapter,
    MockCounterAdapter,
    MockCounterAdminAdapter,
    MockDistributedLockAdapter,
    MockDocumentAdapter,
    MockDurableFunctionEventAdapter,
    MockDurableFunctionStepAdapter,
    MockDurableRunStore,
    MockDurableScheduleStore,
    MockDurableWorkflowCommandAdapter,
    MockDurableWorkflowQueryAdapter,
    MockDurableWorkflowScheduleCommandAdapter,
    MockDurableWorkflowScheduleQueryAdapter,
    MockDynamicReadAdapter,
    MockDynamicReadRegistry,
    MockFederatedSearchAdapter,
    MockFleetAdapter,
    MockGraphAdapter,
    MockGraphManagementAdapter,
    MockHttpRegistry,
    MockHttpServiceAdapter,
    MockHubSearchAdapter,
    MockIdempotencyAdapter,
    MockInboxAdapter,
    MockInferenceAdapter,
    MockInferenceRegistry,
    MockJournalTxManagerAdapter,
    MockProcedureAdapter,
    MockProcedureRegistry,
    MockPubSubAdapter,
    MockQueueAdapter,
    MockRerank,
    MockRerankRegistry,
    MockSandbox,
    MockSandboxRegistry,
    MockSearchAdapter,
    MockSearchCommandAdapter,
    MockSearchManagementAdapter,
    MockSearchResultSnapshotAdapter,
    MockState,
    MockStorageAdapter,
    MockStreamAdapter,
    MockStrictTxManagerAdapter,
    MockTxManagerAdapter,
)
from forze_mock.adapters._derived import ResolvedDerivedRead
from forze_mock.adapters.analytics_resolvers import MockAnalyticsView
from forze_mock.adapters.embeddings import MockHashEmbeddingsProvider
from forze_mock.adapters.identity import (
    MockAuthzDecisionPort,
    MockPasswordLifecyclePort,
    MockPasswordResetPort,
    MockPrincipalDeactivationPort,
    MockReauthenticationPort,
    MockTokenLifecyclePort,
)
from forze_mock.adapters.outbox import MockOutboxStore
from forze_mock.adapters.revocation import MockRevocationStates
from forze_mock.adapters.series import MockSeriesRows
from forze_mock.tenancy import partition_namespace, resolve_mock_namespace_sync

from .configs import MockRouteConfig
from .keys import MockStateDepKey

if TYPE_CHECKING:
    from forze_mock.execution.module import MockDepsModule

# ----------------------- #

DocSpec = DocumentSpec[Any, Any, Any, Any]

MOCK_DYNAMIC_READ_STATEMENT_TIMEOUT = timedelta(seconds=5)
"""Statement timeout a mock-wired dynamic-read route clamps per-call options against.

Pinned to :class:`~forze_postgres.execution.deps.configs.PostgresDynamicReadConfig`'s default
rather than to something arbitrary: the mock has no statement to time out, so the only thing
worth reproducing is *where the clamp lands*, and a differential comparing two different
ceilings would pass for the wrong reason."""

# ....................... #


def mock_txmanager(context: ExecutionContext) -> TransactionManagerPort:
    return MockTxManagerAdapter(state=context.deps.provide(MockStateDepKey))


# ....................... #


def mock_strict_txmanager(context: ExecutionContext) -> TransactionManagerPort:
    return MockStrictTxManagerAdapter(state=context.deps.provide(MockStateDepKey))


# ....................... #


def mock_journal_txmanager(context: ExecutionContext) -> TransactionManagerPort:
    return MockJournalTxManagerAdapter(state=context.deps.provide(MockStateDepKey))


# ....................... #


def mock_blocking_journal_txmanager(context: ExecutionContext) -> TransactionManagerPort:
    return MockJournalTxManagerAdapter(
        state=context.deps.provide(MockStateDepKey), row_locks="block"
    )


# ....................... #


def _statically_namespaced(cfg: MockRouteConfig) -> bool:
    """Whether a route's namespace resolves without an await.

    Mirrors what :func:`resolve_mock_namespace_sync` can actually answer: a relation
    pair or a plain string. Anything else is a resolver it silently replaces with the
    default.
    """

    if cfg.relation is not None:
        return isinstance(cfg.relation, tuple | str)

    return cfg.namespace is None or isinstance(cfg.namespace, str)


# ....................... #


def _tenant_provider(ctx: ExecutionContext) -> TenantProviderPort:
    return ctx.inv_ctx.get_tenant


# ....................... #


def _require_session_values(
    ctx: ExecutionContext, settings: Mapping[str, str | Callable[..., str | None]]
) -> None:
    """Refuse as a Postgres route with row-level security does when a value is missing."""

    for name, source in settings.items():
        value: object
        if source == "tenant_id":
            value = ctx.inv_ctx.get_tenant()
        elif source == "principal_id":
            value = ctx.inv_ctx.get_authn()
        else:
            value = source(ctx)  # type: ignore[operator]

            if value is not None and not isinstance(value, str):
                raise exc.configuration(
                    f"A session setting source returned {type(value).__name__}; it must return "
                    "text or None."
                )

        if value is None:
            raise exc.authentication(
                f"Session setting {name!r} has no value for this call, so a route with row "
                "level security cannot run it.",
                code="postgres_session_value_missing",
            )


# ....................... #


def _field_ciphers(
    context: ExecutionContext,
) -> tuple[Any | None, Any | None]:
    """The ``(keyring, deterministic)`` pair for field-encryption resolution.

    Resolved as optionals (``None`` when unregistered) so the shared per-plane
    resolvers can fail closed with a precise error instead of the generic
    dependency lookup raising — the same contract every real factory uses.
    """

    return (
        context.deps.provide(KeyringDepKey) if context.deps.exists(KeyringDepKey) else None,
        (
            context.deps.provide(DeterministicCipherDepKey)
            if context.deps.exists(DeterministicCipherDepKey)
            else None
        ),
    )


# ....................... #


@attrs.define(slots=True, kw_only=True)
class _MockFactoryBase:
    module: MockDepsModule

    # ....................... #

    def _state(self, ctx: ExecutionContext) -> MockState:
        return ctx.deps.provide(MockStateDepKey)

    def _route(self, spec_name: StrKey) -> MockRouteConfig | None:
        routes = self.module.routes

        return None if routes is None else routes.get(spec_name)

    def _route_tenant(self, ctx: ExecutionContext, spec_name: StrKey) -> UUID | None:
        """The tenant bound for *spec_name*'s route, refusing a tenant-aware route with none.

        :raises CoreException: ``tenant_required`` when the route is tenant-aware and the
            caller has no tenant bound.
        """

        cfg = self._route(spec_name)

        return TenancyMixin(
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(ctx),
        ).require_tenant_if_aware()

    def _snapshot(
        self,
        context: ExecutionContext,
        snapshot_spec: SearchResultSnapshotSpec | None,
        *,
        search: str,
        encrypted: bool,
    ) -> SearchResultSnapshot | None:
        """Result-snapshot wrapper for a search route, sealed when the route encrypts.

        A route that decrypts confidential fields into its result models must not
        re-expose them plaintext in the snapshot store — the same fail-closed rule
        the Meilisearch factories apply via ``resolve_snapshot_cipher``.
        """

        if snapshot_spec is None:
            return None

        port = context.deps.provide(SearchResultSnapshotDepKey)(context, snapshot_spec)
        cipher = resolve_snapshot_cipher(
            encrypted=encrypted,
            keyring=(
                context.deps.provide(KeyringDepKey) if context.deps.exists(KeyringDepKey) else None
            ),
        )
        return SearchResultSnapshot(
            store=port,
            cipher=cipher,
            cipher_tenant=context.inv_ctx.get_tenant,
            accept=plaintext_gate(context.deps, f"snapshot:{search}"),
        )

    def _derived_for(
        self,
        ctx: ExecutionContext,
        spec: DocSpec,
    ) -> dict[str, ResolvedDerivedRead]:
        """Locate each derived field's source, using the module's own route table.

        Resolution happens here rather than in the adapter because this is where the
        routes live: the source's namespace and its tenant-awareness are wiring facts,
        and an adapter re-deriving them per read would be guessing at what freezing
        already settled.
        """

        reader_cfg = self._route(spec.name)
        reader_tenant_aware = reader_cfg.tenant_aware if reader_cfg else False
        resolved: dict[str, ResolvedDerivedRead] = {}

        for name, declared in spec.derived_read_fields.items():
            if not declared.resolved:
                # Marked only: the relation produces it, and in the mock that means the
                # stored row carries it. Nothing to locate, so nothing is passed on.
                continue

            source = str(declared.source)
            source_cfg = self._route(source)
            source_tenant_aware = source_cfg.tenant_aware if source_cfg else False

            if source_tenant_aware and not reader_tenant_aware:
                # The reading adapter has no bound tenant to partition the source's
                # namespace with, so the join would reach the unpartitioned namespace —
                # finding nothing, or another tenant's row. Refused rather than resolved:
                # either outcome is a cross-tenant read wearing a missing-data symptom.
                raise exc.configuration(
                    f"Derived read field {name!r} on spec {str(spec.name)!r} reads "
                    f"tenant-aware source {source!r}, but {str(spec.name)!r} is not "
                    f"tenant-aware, so no tenant is bound to resolve the source with.",
                    code="mock.document.derived_tenant_mismatch",
                )

            if source_cfg is not None and not _statically_namespaced(source_cfg):
                # `_namespace_for` resolves synchronously and falls through to the
                # default for a dynamic namespace or relation resolver, so the join
                # would silently read the fallback namespace — the wrong rows, or
                # none. Refused for the same reason as the tenancy mismatch below:
                # the failure would present as missing data.
                raise exc.configuration(
                    f"Derived read field {name!r} on spec {str(spec.name)!r} reads "
                    f"source {source!r}, whose route resolves its namespace "
                    f"dynamically; a derived join needs a statically named source.",
                    code="mock.document.derived_dynamic_source",
                )

            resolved[name] = ResolvedDerivedRead(
                namespace=self._namespace_for(ctx, source, default=source),
                via=str(declared.via),
                field=declared.fields if declared.fields is not None else str(declared.field),
                optional=declared.optional,
                tenant_scoped=source_tenant_aware,
            )

        return resolved

    # ....................... #

    def _namespace_for(
        self,
        ctx: ExecutionContext,
        spec_name: StrKey,
        *,
        default: str,
    ) -> str:
        cfg = self._route(spec_name)
        if cfg is None:
            return default

        tenant = ctx.inv_ctx.get_tenant()
        tenant_id = tenant.tenant_id if tenant is not None else None

        return resolve_mock_namespace_sync(
            default=default,
            relation=cfg.relation,
            namespace=cfg.namespace,
            tenant_id=tenant_id,
        )

    # ....................... #

    def _document_scope(self, ctx: ExecutionContext, spec_name: str) -> tuple[str, UUID | None]:
        """The namespace the document adapter for *spec_name* keeps this caller's rows in, and
        the tenant it narrows them to.

        Resolved the way :class:`ConfigurableMockDocument` resolves its own, tenant partition
        and row filter included, so a view reads the rows a document read would — and a
        tenant-aware document route with no tenant bound refuses here, as it refuses there.
        """

        tenant_id = self._route_tenant(ctx, spec_name)

        return (
            partition_namespace(tenant_id, self._namespace_for(ctx, spec_name, default=spec_name)),
            tenant_id,
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDocument(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: DocSpec,
    ) -> MockDocumentAdapter[Any, Any, Any, Any]:
        state = self._state(context)
        cfg = self._route(spec.name)
        domain_model = spec.write["domain"] if spec.write is not None else None
        sources = self.module.query_param_sources
        query_params_source = sources.source_for(str(spec.name)) if sources is not None else None
        derived_sources = self.module.derived_values
        derived_source = (
            derived_sources.source_for(str(spec.name)) if derived_sources is not None else None
        )

        # The same fail-closed encryption resolution every real document factory runs:
        # a spec that declares encrypted fields gets its codecs wrapped (the module's
        # keyring fills synchronously, so no adapter pre-pass is needed); one that
        # declares nothing gets the bundle back unchanged.
        keyring, deterministic = _field_ciphers(context)
        codecs = resolve_document_codecs(
            spec.resolved_codecs,
            spec_name=str(spec.name),
            encryption=spec.encryption,
            keyring=keyring,
            deterministic=deterministic,
            tenant_provider=_tenant_provider(context),
            accept=plaintext_gate(context.deps, f"fields:{spec.name}"),
            integration="mock",
            code="mock.document.encryption_wiring",
        )

        return MockDocumentAdapter[Any, Any, Any, Any](
            spec=spec,
            state=state,
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            read_model=spec.read,
            codecs=codecs,
            domain_model=domain_model,
            dispatcher_provider=domain_dispatcher_provider(context),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
            query_params_source=query_params_source,
            derived=self._derived_for(context, spec),
            derived_marked=frozenset(
                name for name, declared in spec.derived_read_fields.items() if not declared.resolved
            ),
            derived_source=derived_source,
            derived_view=MockAnalyticsView(
                state=state,
                scope_for=lambda name: self._document_scope(context, name),
            ),
            block_rows=self.module.row_locks == "block",
            require_session=(
                partial(_require_session_values, context, self.module.session_settings)
                if cfg is not None and cfg.rls
                else None
            ),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockHttpService(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: HttpServiceSpec,
    ) -> MockHttpServiceAdapter:
        # Stateless except the programmable handler registry on the module; an
        # absent registry yields an empty one, so every op is "unprogrammed"
        # (loud error) until a handler is registered.
        return MockHttpServiceAdapter(
            spec=spec,
            registry=self.module.http or MockHttpRegistry(),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockAnalytics(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: AnalyticsSpec[Any, Any],
    ) -> MockAnalyticsAdapter[Any, Any]:
        cfg = self._route(spec.name)
        state = self._state(context)
        keyring, deterministic = _field_ciphers(context)
        return MockAnalyticsAdapter(
            state=state,
            # Wrap read & ingest codecs for field encryption (shared, fail-closed),
            # exactly as the ClickHouse/BigQuery/Postgres analytics factories do.
            spec=resolve_analytics_codecs_spec(
                spec,
                keyring=keyring,
                deterministic=deterministic,
                tenant_provider=_tenant_provider(context),
                accept=plaintext_gate(context.deps, f"fields:{spec.name}"),
            ),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
            resolvers=self.module.analytics,
            view=MockAnalyticsView(
                state=state,
                scope_for=lambda name: self._document_scope(context, name),
            ),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockInference(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: InferenceSpec[Any, Any],
    ) -> MockInferenceAdapter[Any, Any]:
        # The HTTP adapters resolve their model per tenant and refuse a tenant-aware route
        # with no tenant bound; so do the model mocks.
        self._route_tenant(context, spec.name)

        return MockInferenceAdapter(
            spec=spec,
            registry=self.module.inference or MockInferenceRegistry(),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockRerank(_MockFactoryBase):
    def __call__(self, context: ExecutionContext, spec: RerankSpec) -> MockRerank:
        self._route_tenant(context, spec.name)

        return MockRerank(spec=spec, registry=self.module.rerank or MockRerankRegistry())


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockSandbox(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: SandboxSpec,
    ) -> MockSandbox:
        _ = context
        registry = self.module.sandboxes or MockSandboxRegistry()

        # The same refusal the real adapters make when the port resolves. A mock that skips
        # it is laxer than production, so an untrusted spec wired to a route standing in for
        # a non-isolating backend passes every simulation and fails only once deployed —
        # the divergence a mock exists to catch, pointed the wrong way.
        validate_provenance(
            provenance=spec.provenance,
            capabilities=registry.capabilities_for(str(spec.name)) or FULL_SANDBOX_CAPABILITIES,
            backend=MOCK_SANDBOX_BACKEND,
            route=str(spec.name),
        )

        return MockSandbox(spec=spec, registry=registry)


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockProcedure(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: ProcedureSpec[Any, Any],
    ) -> MockProcedureAdapter[Any, Any]:
        cfg = self._route(spec.name)
        keyring, deterministic = _field_ciphers(context)
        return MockProcedureAdapter(
            state=self._state(context),
            # The mock hands the *model* to a programmed handler and never binds encoded
            # params, so the wrap changes no behavior here — but the fail-closed wiring
            # check (encryption declared, no cipher) must fire like on Postgres.
            spec=resolve_procedure_codecs_spec(
                spec,
                keyring=keyring,
                deterministic=deterministic,
                tenant_provider=_tenant_provider(context),
                accept=plaintext_gate(context.deps, f"fields:{spec.name}"),
            ),
            registry=self.module.procedures or MockProcedureRegistry(),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDynamicRead(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: DynamicReadSpec,
    ) -> MockDynamicReadAdapter:
        cfg = self._route(spec.name)
        return MockDynamicReadAdapter(
            state=self._state(context),
            spec=spec,
            registry=self.module.dynamic_reads or MockDynamicReadRegistry(),
            # Same default as PostgresDynamicReadConfig, so a route wired against the mock
            # clamps a per-call timeout at the same boundary the real adapter does — the
            # clamping itself is what the differential compares.
            statement_timeout=MOCK_DYNAMIC_READ_STATEMENT_TIMEOUT,
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockSearch(_MockFactoryBase):
    """Mock search query port: stands in for an external index *and* an in-place search.

    So it accepts ``sealed_by`` (only the index write side refuses it, as Meilisearch does).
    shortcut: a ``sealed_by`` that does not match how the rows were written (document port
    vs. search upsert) fails at read time with ``aead_auth_failed``, not at wiring; a mock
    split into index and in-place query factories would catch it earlier.
    """

    def __call__(
        self,
        context: ExecutionContext,
        spec: SearchSpec[Any],
    ) -> MockSearchAdapter[Any]:
        cfg = self._route(spec.name)
        keyring, deterministic = _field_ciphers(context)
        snap = self._snapshot(
            context,
            spec.snapshot,
            search=str(spec.name),
            encrypted=search_spec_encrypts(spec),
        )
        return MockSearchAdapter(
            state=self._state(context),
            # Wrap the read codec for field encryption (shared, fail-closed) so declared
            # fields are sealed in the mock index and decrypted out of results — the same
            # resolution the Meilisearch factories run.
            spec=resolve_search_read_codec_spec(
                spec,
                keyring=keyring,
                deterministic=deterministic,
                tenant_provider=_tenant_provider(context),
                accept=plaintext_gate(context.deps, f"fields:{spec.name}"),
            ),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
            result_snapshot=snap,
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockSearchCommand(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: SearchSpec[Any],
    ) -> MockSearchCommandAdapter:
        refuse_index_sealed_by(spec, backend="Mock")
        cfg = self._route(spec.name)
        keyring, deterministic = _field_ciphers(context)
        return MockSearchCommandAdapter(
            state=self._state(context),
            # The command side writes through the same wrapped codec, so upserts seal
            # declared fields in the mock index exactly as Meilisearch's do.
            spec=resolve_search_read_codec_spec(
                spec,
                keyring=keyring,
                deterministic=deterministic,
                tenant_provider=_tenant_provider(context),
                accept=plaintext_gate(context.deps, f"fields:{spec.name}"),
            ),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockSearchManagement(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: SearchSpec[Any],
    ) -> MockSearchManagementAdapter:
        refuse_index_sealed_by(spec, backend="Mock")
        cfg = self._route(spec.name)
        keyring, deterministic = _field_ciphers(context)
        return MockSearchManagementAdapter(
            state=self._state(context),
            spec=resolve_search_read_codec_spec(
                spec,
                keyring=keyring,
                deterministic=deterministic,
                tenant_provider=_tenant_provider(context),
                accept=plaintext_gate(context.deps, f"fields:{spec.name}"),
            ),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockSearchSnapshot(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: SearchResultSnapshotSpec,
    ) -> MockSearchResultSnapshotAdapter:
        cfg = self._route(spec.name)
        return MockSearchResultSnapshotAdapter(
            state=self._state(context),
            spec=spec,
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockHubSearch(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: HubSearchSpec[Any],
    ) -> MockHubSearchAdapter[Any]:
        legs: list[tuple[str, MockSearchAdapter[Any]]] = []
        search_factory = ConfigurableMockSearch(module=self.module)

        # Member legs get their own encrypting wrap through the member factory.
        legs.extend((member.name, search_factory(context, member)) for member in spec.members)

        keyring, deterministic = _field_ciphers(context)
        snap = self._snapshot(
            context,
            spec.snapshot,
            search=str(spec.name),
            encrypted=search_spec_encrypts(spec),
        )
        return MockHubSearchAdapter(
            hub_spec=resolve_search_read_codec_spec(
                spec,
                keyring=keyring,
                deterministic=deterministic,
                tenant_provider=_tenant_provider(context),
                accept=plaintext_gate(context.deps, f"fields:{spec.name}"),
            ),
            legs=legs,
            result_snapshot=snap,
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockFederatedSearch(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: FederatedSearchSpec[Any],
    ) -> MockFederatedSearchAdapter[Any]:
        legs: list[tuple[str, MockSearchAdapter[Any]]] = []
        search_factory = ConfigurableMockSearch(module=self.module)
        for member in spec.members:
            if isinstance(member, HubSearchSpec):
                raise exc.configuration(
                    "Mock federated search supports SearchSpec legs only",
                )
            legs.append((member.name, search_factory(context, member)))
        # A federated route seals its snapshot when ANY member decrypts into it.
        snap = self._snapshot(
            context,
            spec.snapshot,
            search=str(spec.name),
            encrypted=any(search_spec_encrypts(member) for member in spec.members),
        )
        return MockFederatedSearchAdapter(
            federated_spec=spec,
            legs=legs,
            result_snapshot=snap,
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockCounter(_MockFactoryBase):
    def __call__(self, context: ExecutionContext, spec: CounterSpec) -> CounterPort:
        cfg = self._route(spec.name)
        return MockCounterAdapter(
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockCounterAdmin(_MockFactoryBase):
    def __call__(self, context: ExecutionContext, spec: CounterSpec) -> CounterAdminPort:
        cfg = self._route(spec.name)
        return MockCounterAdminAdapter(
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockSeries(_MockFactoryBase):
    def __call__(self, context: ExecutionContext, spec: SeriesSpec) -> SeriesEngine:
        rows = MockSeriesRows(state_store=self._state(context), name=str(spec.name))

        return series_engine(context, spec, rows)


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockCache(_MockFactoryBase):
    def __call__(self, context: ExecutionContext, spec: CacheSpec) -> CachePort:
        cfg = self._route(spec.name)
        return MockCacheAdapter(
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            invalidation_push=cfg.invalidation_push if cfg else False,
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockIdempotency(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: IdempotencySpec,
    ) -> IdempotencyPort:
        cfg = self._route(spec.name)
        return MockIdempotencyAdapter(
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            ttl=spec.ttl,
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
            owner_provider=context.inv_ctx.get_execution_id,
            principal_provider=context.inv_ctx.get_authn,
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockInbox(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: InboxSpec,
    ) -> InboxPort:
        cfg = self._route(spec.name)
        return MockInboxAdapter(
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockStorageQuery(_MockFactoryBase):
    def __call__(self, context: ExecutionContext, spec: StorageSpec) -> StorageQueryPort:
        cfg = self._route(spec.name)
        return MockStorageAdapter(
            state=self._state(context),
            bucket=self._namespace_for(context, spec.name, default=str(spec.name)),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockStorageCommand(_MockFactoryBase):
    def __call__(self, context: ExecutionContext, spec: StorageSpec) -> StorageCommandPort:
        cfg = self._route(spec.name)
        return MockStorageAdapter(
            state=self._state(context),
            bucket=self._namespace_for(context, spec.name, default=str(spec.name)),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockStorageUploads(_MockFactoryBase):
    def __call__(self, context: ExecutionContext, spec: StorageSpec) -> StorageUploadSessionPort:
        cfg = self._route(spec.name)
        return MockStorageAdapter(
            state=self._state(context),
            bucket=self._namespace_for(context, spec.name, default=str(spec.name)),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockGraph(_MockFactoryBase):
    def __call__(self, context: ExecutionContext, spec: GraphModuleSpec) -> MockGraphAdapter:
        cfg = self._route(spec.name)
        # Same fail-closed per-kind cipher resolution the Neo4j factory runs.
        keyring, deterministic = _field_ciphers(context)
        codecs = resolve_graph_codecs(
            spec,
            keyring=keyring,
            deterministic=deterministic,
            tenant_provider=_tenant_provider(context),
            accept=plaintext_gate(context.deps, f"fields:{spec.name}"),
        )
        return MockGraphAdapter(
            spec=spec,
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            codecs=codecs,
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockGraphManagement(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: GraphModuleSpec,
    ) -> MockGraphManagementAdapter:
        # No state and no per-route config: the in-memory store's key uniqueness is
        # intrinsic, so provisioning has nothing to build (see the adapter's docstring).
        _ = context

        return MockGraphManagementAdapter(spec=spec)


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockQueue(_MockFactoryBase):
    command: bool = False
    """When ``True`` (the command-side registration), wrap writes with payload encryption
    for an ``end_to_end`` route; the query-side registration stays unwrapped so consumers
    keep the full receive/consume surface."""

    def __call__(
        self,
        context: ExecutionContext,
        spec: QueueSpec[Any],
    ) -> MockQueueAdapter[Any] | QueueCommandPort[Any]:
        cfg = self._route(spec.name)
        adapter = MockQueueAdapter(
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            codec=spec.codec,
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )

        enforce_required_reach(
            context.deps,
            route=str(spec.name),
            declared=spec.encryption,
            kind="queue",
            supports_at_rest=False,
        )

        if not self.command:
            return adapter

        cipher = context.deps.provide(KeyringDepKey) if context.deps.exists(KeyringDepKey) else None
        return encrypting_queue_command(
            adapter, spec, cipher=cipher, tenant_provider=_tenant_provider(context)
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockPubSub(_MockFactoryBase):
    command: bool = False
    """When ``True`` (the command-side registration), wrap publishes with encryption for an
    ``end_to_end`` route; the query-side registration stays unwrapped."""

    def __call__(
        self,
        context: ExecutionContext,
        spec: PubSubSpec[Any],
    ) -> MockPubSubAdapter[Any] | PubSubCommandPort[Any]:
        cfg = self._route(spec.name)
        adapter = MockPubSubAdapter(
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            codec=spec.codec,
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )

        enforce_required_reach(
            context.deps,
            route=str(spec.name),
            declared=spec.encryption,
            kind="pubsub",
            supports_at_rest=False,
        )

        if not self.command:
            return adapter

        cipher = context.deps.provide(KeyringDepKey) if context.deps.exists(KeyringDepKey) else None
        return encrypting_pubsub_command(
            adapter, spec, cipher=cipher, tenant_provider=_tenant_provider(context)
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockStream(_MockFactoryBase):
    command: bool = False
    """When ``True`` (the command-side registration), wrap appends with encryption for an
    ``end_to_end`` route; the query/group-side registrations stay unwrapped."""

    def _adapter(self, context: ExecutionContext, spec: StreamSpec[Any]) -> MockStreamAdapter[Any]:
        cfg = self._route(spec.name)
        return MockStreamAdapter(
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            codec=spec.codec,
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
            max_entries=cfg.stream_retention_max_entries if cfg else None,
        )

    def __call__(
        self,
        context: ExecutionContext,
        spec: StreamSpec[Any],
    ) -> MockStreamAdapter[Any] | StreamCommandPort[Any]:
        adapter = self._adapter(context, spec)

        enforce_required_reach(
            context.deps,
            route=str(spec.name),
            declared=spec.encryption,
            kind="stream",
            supports_at_rest=False,
        )

        if not self.command:
            return adapter

        cipher = context.deps.provide(KeyringDepKey) if context.deps.exists(KeyringDepKey) else None
        return encrypting_stream_command(
            adapter, spec, cipher=cipher, tenant_provider=_tenant_provider(context)
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockAckStreamGroup(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: StreamSpec[Any],
    ) -> MockAckStreamGroupAdapter[Any]:
        enforce_required_reach(
            context.deps,
            route=str(spec.name),
            declared=spec.encryption,
            kind="stream",
            supports_at_rest=False,
        )
        stream = ConfigurableMockStream(module=self.module)._adapter(  # pyright: ignore[reportPrivateUsage]
            context, spec
        )
        return MockAckStreamGroupAdapter(
            stream=stream,
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockAckStreamGroupAdmin(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: StreamSpec[Any],
    ) -> MockAckStreamGroupAdminAdapter[Any]:
        stream = ConfigurableMockStream(module=self.module)._adapter(  # pyright: ignore[reportPrivateUsage]
            context, spec
        )
        return MockAckStreamGroupAdminAdapter(stream=stream, state=self._state(context))


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockCommitStreamGroup(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: StreamSpec[Any],
    ) -> MockCommitStreamGroupAdapter[Any]:
        enforce_required_reach(
            context.deps,
            route=str(spec.name),
            declared=spec.encryption,
            kind="stream",
            supports_at_rest=False,
        )
        stream = ConfigurableMockStream(module=self.module)._adapter(  # pyright: ignore[reportPrivateUsage]
            context, spec
        )
        return MockCommitStreamGroupAdapter(
            stream=stream,
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockCommitStreamGroupAdmin(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: StreamSpec[Any],
    ) -> MockCommitStreamGroupAdminAdapter[Any]:
        stream = ConfigurableMockStream(module=self.module)._adapter(  # pyright: ignore[reportPrivateUsage]
            context, spec
        )
        return MockCommitStreamGroupAdminAdapter(stream=stream, state=self._state(context))


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockOutboxQuery(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: OutboxSpec[Any],
    ) -> MockOutboxStore[Any]:
        cfg = self._route(spec.name)
        return MockOutboxStore(
            spec=spec,
            state=self._state(context),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockOutboxCommand(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: OutboxSpec[Any],
    ) -> StagingOutboxCommand[Any]:
        cfg = self._route(spec.name)
        store = MockOutboxStore(
            spec=spec,
            state=self._state(context),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )
        return build_staging_outbox_command_for_store(context, spec, store)


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDistributedLock(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: DistributedLockSpec,
    ) -> MockDistributedLockAdapter:
        cfg = self._route(spec.name)
        return MockDistributedLockAdapter(
            spec=spec,
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockFleet(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: FleetSpec,
    ) -> MockFleetAdapter:
        cfg = self._route(spec.name)

        if cfg is not None:
            # As on Redis: a fleet is the deployment's, never a tenant's.
            refuse_tenant_scoped_route(
                str(spec.name),
                tenant_aware=cfg.tenant_aware,
                per_tenant=callable(cfg.namespace) or callable(cfg.relation),
            )

        return MockFleetAdapter(
            spec=spec,
            state=self._state(context),
            namespace=self._namespace_for(context, spec.name, default=str(spec.name)),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockRevocationStates(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: RevocationStatesSpec,
    ) -> MockRevocationStates:
        cfg = self._route(spec.name)

        if cfg is not None:
            # As on Redis: the states are a principal's, across tenants, so never tenant-scoped.
            refuse_tenant_scoped_revocation_states(
                tenant_aware=cfg.tenant_aware,
                per_tenant=callable(cfg.namespace) or callable(cfg.relation),
            )

        return MockRevocationStates(state=self._state(context), namespace=str(spec.name))


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockEmbeddings(_MockFactoryBase):
    dimensions: int = 8

    def __call__(
        self,
        context: ExecutionContext,
        spec: EmbeddingsSpec,
    ) -> MockHashEmbeddingsProvider:
        self._route_tenant(context, spec.name)

        return MockHashEmbeddingsProvider(dimensions=self.dimensions)


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDurableWorkflowCommand(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: DurableWorkflowSpec[Any, Any],
    ) -> MockDurableWorkflowCommandAdapter[Any, Any]:
        cfg = self._route(spec.name)
        return MockDurableWorkflowCommandAdapter(
            spec=spec,
            state=self._state(context),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDurableWorkflowQuery(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: DurableWorkflowSpec[Any, Any],
    ) -> MockDurableWorkflowQueryAdapter[Any, Any]:
        cfg = self._route(spec.name)
        return MockDurableWorkflowQueryAdapter(
            spec=spec,
            state=self._state(context),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDurableWorkflowScheduleCommand(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: DurableWorkflowSpec[Any, Any],
    ) -> MockDurableWorkflowScheduleCommandAdapter[Any]:
        cfg = self._route(spec.name)
        return MockDurableWorkflowScheduleCommandAdapter(
            spec=spec,
            state=self._state(context),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDurableWorkflowScheduleQuery(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: DurableWorkflowSpec[Any, Any],
    ) -> MockDurableWorkflowScheduleQueryAdapter[Any]:
        cfg = self._route(spec.name)
        return MockDurableWorkflowScheduleQueryAdapter(
            spec=spec,
            state=self._state(context),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDurableFunctionEvent(_MockFactoryBase):
    def __call__(
        self,
        context: ExecutionContext,
        spec: DurableFunctionEventSpec[Any],
    ) -> MockDurableFunctionEventAdapter[Any]:
        cfg = self._route(spec.name)
        return MockDurableFunctionEventAdapter(
            spec=spec,
            state=self._state(context),
            tenant_aware=cfg.tenant_aware if cfg else False,
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDurableFunctionStep(_MockFactoryBase):
    """Build the mock durable step port (a ``SimpleDepPort``: ``ctx`` only, no spec).

    Resolves state per scope via ``MockStateDepKey`` like every other mock factory, so it
    is coherent under DST — a shared instance would bypass ``resolve_simple``'s per-scope
    resolution and tracing.
    """

    def __call__(
        self,
        context: ExecutionContext,
    ) -> MockDurableFunctionStepAdapter:
        return MockDurableFunctionStepAdapter(state=self._state(context))


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDurableRunStore(_MockFactoryBase):
    """Build the mock durable run store (a ``SimpleDepPort``: ``ctx`` only, no spec)."""

    def __call__(
        self,
        context: ExecutionContext,
    ) -> MockDurableRunStore:
        return MockDurableRunStore(
            state=self._state(context),
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockDurableSchedule(_MockFactoryBase):
    """Build the mock durable schedule store (a ``SimpleDepPort``: ``ctx`` only, no spec)."""

    def __call__(
        self,
        context: ExecutionContext,
    ) -> MockDurableScheduleStore:
        return MockDurableScheduleStore(
            state=self._state(context),
            tenant_provider=_tenant_provider(context),
        )


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class MockAuthzDecisionFactory:
    """Build a :class:`MockAuthzDecisionPort` bound to the resolving context, so its permission
    providers read through it, as the identity plane's do."""

    state: MockState
    route: str
    providers: tuple[PermissionProvider, ...]
    provider_timeout: timedelta | None

    def __call__(self, context: ExecutionContext, spec: Any) -> MockAuthzDecisionPort:
        _ = spec

        return MockAuthzDecisionPort(
            state=self.state,
            route=self.route,
            providers=self.providers,
            provider_timeout=self.provider_timeout,
            ctx=context,
        )


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ConstantMockPortFactory:
    """Adapt a pre-built mock identity port to the configurable-factory protocol.

    Identity deps are registered route-keyed as ``(ctx, spec) -> port`` factories —
    the same shape the real identity modules use — so they resolve through
    ``Deps.resolve_configurable`` (``ctx.authn`` / ``ctx.authz`` convenience
    accessors and the kit handler factories). The mock stubs are pre-built per
    route, so this factory simply hands the instance back.
    """

    port: Any
    """Pre-built mock port returned for every resolution on this route."""

    def __call__(self, context: ExecutionContext, spec: Any) -> Any:
        _ = context, spec
        return self.port


# ....................... #


def _route_eligibility(
    context: ExecutionContext,
    spec: AuthnSpec,
) -> Any:
    """Resolve the route's eligibility port (mirrors the identity-plane helper)."""

    return context.deps.provide(PrincipalEligibilityDepKey, route=spec.name)(
        context,
        spec,
    )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockAuthn(_MockFactoryBase):
    """Compose the core :class:`AuthnOrchestrator` over the route's mock ports.

    Replaces the old raising ``MockAuthnPort`` stub under ``AuthnDepKey``:
    password/token/API-key authentication runs for real against the seeded mock
    verifiers, principal resolver, and eligibility gate of the same route, with
    the spec's ``enabled_methods`` gating each credential family — exactly like
    the identity plane's ``ConfigurableAuthn``, minus the crypto. The optional
    event emitter and login lockout guard wire in the same way the identity
    factory wires them (events resolve from ``AuthnEventSinkDepKey``; lockout
    comes from the module's ``lockout`` config over the mock counter).
    """

    def __call__(
        self,
        context: ExecutionContext,
        spec: AuthnSpec,
    ) -> AuthnOrchestrator:
        def port(key: DepKey[Any]) -> Any:
            return context.deps.provide(key, route=spec.name)(context, spec)

        methods = frozenset(spec.enabled_methods)

        guard: LoginLockoutGuard | None = None

        if self.module.lockout is not None and "password" in methods:
            guard = LoginLockoutGuard(
                counter=context.counter(CounterSpec(name=LOCKOUT_COUNTER_ROUTE)),
                config=self.module.lockout,
            )

        return AuthnOrchestrator(
            resolver=port(PrincipalResolverDepKey),
            eligibility=port(PrincipalEligibilityDepKey),
            enabled_methods=methods,
            password_verifier=(port(PasswordVerifierDepKey) if "password" in methods else None),
            token_verifier=port(TokenVerifierDepKey) if "token" in methods else None,
            api_key_verifier=(port(ApiKeyVerifierDepKey) if "api_key" in methods else None),
            events=resolve_authn_event_emitter(context, spec),
            lockout=guard,
            completes_login=spec.mfa.mode == "off",
            source_limit=(
                limiter(context)
                if (limiter := self.module.source_limiter) is not None and "password" in methods
                else None
            ),
            client_address=context.inv_ctx.get_client_address,
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockTokenLifecycle(_MockFactoryBase):
    """Build the state-backed mock token lifecycle gated by the route's eligibility."""

    def __call__(
        self,
        context: ExecutionContext,
        spec: AuthnSpec,
    ) -> MockTokenLifecyclePort:
        return MockTokenLifecyclePort(
            state=self._state(context),
            route=str(spec.name),
            eligibility=_route_eligibility(context, spec),
            events=resolve_authn_event_emitter(context, spec),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockPasswordLifecycle(_MockFactoryBase):
    """Build the state-backed mock password lifecycle gated by the route's eligibility."""

    def __call__(
        self,
        context: ExecutionContext,
        spec: AuthnSpec,
    ) -> MockPasswordLifecyclePort:
        lockout = self.module.lockout
        limiter = self.module.source_limiter

        return MockPasswordLifecyclePort(
            state=self._state(context),
            route=str(spec.name),
            eligibility=_route_eligibility(context, spec),
            events=resolve_authn_event_emitter(context, spec),
            lockout=(
                LoginLockoutGuard(
                    counter=context.counter(CounterSpec(name=LOCKOUT_COUNTER_ROUTE)),
                    config=lockout,
                )
                if lockout is not None
                else None
            ),
            source_limit=limiter(context) if limiter is not None else None,
            client_address=context.inv_ctx.get_client_address,
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockReauthentication(_MockFactoryBase):
    """Build the state-backed mock password re-check, counting on the module's lockout; without
    one it refuses unless the module sets ``acknowledge_no_lockout``."""

    def __call__(
        self,
        context: ExecutionContext,
        spec: AuthnSpec,
    ) -> MockReauthenticationPort:
        lockout = self.module.lockout
        limiter = self.module.source_limiter

        return MockReauthenticationPort(
            state=self._state(context),
            route=str(spec.name),
            lockout=(
                LoginLockoutGuard(
                    counter=context.counter(CounterSpec(name=LOCKOUT_COUNTER_ROUTE)),
                    config=lockout,
                )
                if lockout is not None
                else None
            ),
            acknowledge_no_lockout=self.module.acknowledge_no_lockout,
            events=resolve_authn_event_emitter(context, spec),
            source_limit=limiter(context) if limiter is not None else None,
            client_address=context.inv_ctx.get_client_address,
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockPasswordReset(_MockFactoryBase):
    """Build the state-backed mock password reset gated by the route's eligibility."""

    def __call__(
        self,
        context: ExecutionContext,
        spec: AuthnSpec,
    ) -> MockPasswordResetPort:
        return MockPasswordResetPort(
            state=self._state(context),
            route=str(spec.name),
            eligibility=_route_eligibility(context, spec),
            events=resolve_authn_event_emitter(context, spec),
        )


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableMockPrincipalDeactivation(_MockFactoryBase):
    """Build the mock principal deactivation over the route's token lifecycle."""

    def __call__(
        self,
        context: ExecutionContext,
        spec: AuthnSpec,
    ) -> MockPrincipalDeactivationPort:
        return MockPrincipalDeactivationPort(
            token_lifecycle=context.deps.provide(TokenLifecycleDepKey, route=spec.name)(
                context,
                spec,
            ),
            events=resolve_authn_event_emitter(context, spec),
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ConstantSimpleMockFactory:
    """Adapt a pre-built mock port to the **simple** dep protocol — ``(ctx) -> port``.

    Not every routed identity key is configurable. ``TenantResolverDepKey`` and
    ``TenantManagementDepKey`` are ``SimpleDepPort`` s, resolved with the context alone,
    and registering a ``(ctx, spec)`` factory for one raises ``TypeError`` the moment it is
    resolved — which is why the arity mismatch here went unseen for so long: nothing
    resolved them.
    """

    port: Any
    """Pre-built mock port returned for every resolution on this route."""

    # ....................... #

    def __call__(self, ctx: ExecutionContext) -> Any:
        _ = ctx

        return self.port


# ....................... #


def route_simple_stubs(
    cls: type[Any],
    routes: Iterable[StrKey],
    *,
    state: MockState | None = None,
) -> dict[StrKey, Any]:
    """Build a ``{route: factory}`` map of constant **simple** factories.

    The simple-dep counterpart of :func:`route_stubs` — see
    :class:`ConstantSimpleMockFactory` for why the distinction matters.
    """

    if state is None:
        return {route: ConstantSimpleMockFactory(port=cls()) for route in routes}

    return {
        route: ConstantSimpleMockFactory(port=cls(state=state, route=str(route)))
        for route in routes
    }


# ....................... #


def route_stubs(
    cls: type[Any],
    routes: Iterable[StrKey],
    *,
    state: MockState | None = None,
) -> dict[StrKey, Any]:
    """Build a ``{route: factory}`` map of constant configurable factories.

    Stateful adapters receive ``state``/``route``; stateless ones (``state`` omitted)
    are constructed with no arguments. Each pre-built adapter is wrapped in
    :class:`ConstantMockPortFactory` so the registration resolves through
    ``Deps.resolve_configurable`` like the real identity modules.
    """

    if state is None:
        return {route: ConstantMockPortFactory(port=cls()) for route in routes}

    return {
        route: ConstantMockPortFactory(port=cls(state=state, route=str(route))) for route in routes
    }
