"""Dependency module registering all mock adapters."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from datetime import timedelta
from typing import Any, Literal, final

import attrs

from forze.application.contracts.analytics import (
    AnalyticsIngestDepKey,
    AnalyticsQueryDepKey,
)
from forze.application.contracts.authn import (
    ApiKeyLifecycleDepKey,
    ApiKeyVerifierDepKey,
    AuthnDepKey,
    AuthnEventSinkDepKey,
    PasswordAccountProvisioningDepKey,
    PasswordLifecycleDepKey,
    PasswordResetDepKey,
    PasswordVerifierDepKey,
    PrincipalDeactivationDepKey,
    PrincipalEligibilityDepKey,
    PrincipalEpochDepKey,
    PrincipalResolverDepKey,
    ReauthenticationDepKey,
    RevocationStatesDepKey,
    SessionPurgeDepKey,
    SourceLimitDepKey,
    TokenLifecycleDepKey,
    TokenVerifierDepKey,
)
from forze.application.contracts.authz import (
    AuthzDecisionDepKey,
    AuthzScopeDepKey,
    DelegationDepKey,
    DelegationGrantDepKey,
    GrantQueryDepKey,
    PermissionProvider,
    PrincipalRegistryDepKey,
    RoleAssignmentDepKey,
)
from forze.application.contracts.cache import CacheDepKey
from forze.application.contracts.counter import CounterAdminDepKey, CounterDepKey
from forze.application.contracts.crypto import (
    AeadDepKey,
    AesGcmAead,
    DeterministicCipherDepKey,
    KeyDirectoryDepKey,
    KeyManagementDepKey,
    KeyRef,
    KeyringDepKey,
    StaticKeyDirectory,
    plaintext_gate,
)
from forze.application.contracts.deps import DepKey
from forze.application.contracts.dlock import (
    DistributedLockCommandDepKey,
    DistributedLockQueryDepKey,
)
from forze.application.contracts.document import (
    DocumentCommandDepKey,
    DocumentQueryDepKey,
)
from forze.application.contracts.domain import DomainEventDispatcherDepKey
from forze.application.contracts.durable.function import (
    DurableFunctionEventCommandDepKey,
    DurableFunctionStepDepKey,
    DurableRunAdminDepKey,
    DurableRunStoreDepKey,
    DurableScheduleStoreDepKey,
)
from forze.application.contracts.durable.workflow import (
    DurableWorkflowCommandDepKey,
    DurableWorkflowQueryDepKey,
    DurableWorkflowScheduleCommandDepKey,
    DurableWorkflowScheduleQueryDepKey,
)
from forze.application.contracts.dynamic_read import DynamicReadDepKey
from forze.application.contracts.embeddings import (
    EmbeddingsProviderDepKey,
)
from forze.application.contracts.fleet import FleetDepKey
from forze.application.contracts.graph import (
    GraphCommandDepKey,
    GraphManagementDepKey,
    GraphQueryDepKey,
    GraphRawQueryDepKey,
)
from forze.application.contracts.hlc import HlcCheckpointDepKey
from forze.application.contracts.http import HttpServiceDepKey
from forze.application.contracts.idempotency import (
    IdempotencyDepKey,
)
from forze.application.contracts.inbox import InboxDepKey
from forze.application.contracts.inference import InferenceDepKey
from forze.application.contracts.outbox import (
    OutboxAdminDepKey,
    OutboxCommandDepKey,
    OutboxQueryDepKey,
)
from forze.application.contracts.procedure import ProcedureCommandDepKey
from forze.application.contracts.pubsub import (
    PubSubCommandDepKey,
    PubSubQueryDepKey,
)
from forze.application.contracts.queue import (
    QueueCommandDepKey,
    QueueQueryDepKey,
)
from forze.application.contracts.rerank import RerankDepKey
from forze.application.contracts.resilience import ResilienceExecutorDepKey
from forze.application.contracts.sandbox import SandboxDepKey
from forze.application.contracts.search import (
    FederatedSearchQueryDepKey,
    HubSearchQueryDepKey,
    SearchCommandDepKey,
    SearchManagementDepKey,
    SearchQueryDepKey,
    SearchResultSnapshotDepKey,
)
from forze.application.contracts.secrets import (
    CredentialExchangerPort,
    RotatingCredentialsAdminDepKey,
    RotatingCredentialsDepKey,
    SecretsAdminDepKey,
    SecretsDepKey,
    SecretsLeaseDepKey,
)
from forze.application.contracts.series import (
    SeriesAdminDepKey,
    SeriesCommandDepKey,
    SeriesQueryDepKey,
)
from forze.application.contracts.storage import (
    StorageCommandDepKey,
    StorageQueryDepKey,
    StorageUploadSessionDepKey,
)
from forze.application.contracts.stream import (
    AckStreamGroupAdminDepKey,
    AckStreamGroupQueryDepKey,
    CommitStreamGroupAdminDepKey,
    CommitStreamGroupQueryDepKey,
    StreamCommandDepKey,
    StreamQueryDepKey,
)
from forze.application.contracts.tenancy import (
    TenantManagementDepKey,
    TenantResolverDepKey,
)
from forze.application.contracts.transaction import (
    TransactionManagerDepKey,
)
from forze.application.execution import (
    Deps,
    DepsModule,
    DomainEventRegistry,
    ExecutionContext,
    InProcessDomainEventDispatcher,
    InProcessResilienceExecutor,
    builtin_default_policies,
)
from forze.application.integrations.authn import (
    ConfigurableSourceLimit,
    LockoutConfig,
    SourceLimitConfig,
)
from forze.application.integrations.authz import (
    DEFAULT_PROVIDER_TIMEOUT,
    check_permission_providers,
    check_provider_timeout,
)
from forze.application.integrations.crypto import Keyring
from forze.base.exceptions import exc
from forze.base.primitives import MappingConverter, StrKey, StrKeyMapping
from forze.base.validators import require_bool_flags
from forze_mock.adapters import (
    MockAnalyticsRegistry,
    MockDerivedRegistry,
    MockDeterministicFieldCipher,
    MockDynamicReadRegistry,
    MockHttpRegistry,
    MockInferenceRegistry,
    MockKeyManagement,
    MockProcedureRegistry,
    MockQueryParamsRegistry,
    MockRerankRegistry,
    MockSandboxRegistry,
    MockState,
)
from forze_mock.adapters.events import RecordingAuthnEventSink
from forze_mock.adapters.hlc_checkpoint import MockHlcCheckpointAdapter
from forze_mock.adapters.identity import (
    MockApiKeyLifecyclePort,
    MockApiKeyVerifierPort,
    MockAuthzDecisionPort,
    MockAuthzScopePort,
    MockDelegationGrantPort,
    MockDelegationPort,
    MockDynamicSecretsPort,
    MockGrantQueryPort,
    MockPasswordAccountProvisioningPort,
    MockPasswordVerifierPort,
    MockPrincipalEligibilityPort,
    MockPrincipalRegistryPort,
    MockPrincipalResolverPort,
    MockRoleAssignmentPort,
    MockRotatingCredentialsAdmin,
    MockRotatingCredentialStore,
    MockSecretsPort,
    MockSessionPurgePort,
    MockTenantManagementPort,
    MockTenantResolverPort,
    MockTokenVerifierPort,
)
from forze_mock.adapters.resilience import PassthroughResilienceExecutor
from forze_mock.adapters.revocation import MockPrincipalEpochStore
from forze_mock.execution.factories import (
    ConfigurableMockAckStreamGroup,
    ConfigurableMockAckStreamGroupAdmin,
    ConfigurableMockAnalytics,
    ConfigurableMockAuthn,
    ConfigurableMockCache,
    ConfigurableMockCommitStreamGroup,
    ConfigurableMockCommitStreamGroupAdmin,
    ConfigurableMockCounter,
    ConfigurableMockCounterAdmin,
    ConfigurableMockDistributedLock,
    ConfigurableMockDocument,
    ConfigurableMockDurableFunctionEvent,
    ConfigurableMockDurableFunctionStep,
    ConfigurableMockDurableRunStore,
    ConfigurableMockDurableSchedule,
    ConfigurableMockDurableWorkflowCommand,
    ConfigurableMockDurableWorkflowQuery,
    ConfigurableMockDurableWorkflowScheduleCommand,
    ConfigurableMockDurableWorkflowScheduleQuery,
    ConfigurableMockDynamicRead,
    ConfigurableMockEmbeddings,
    ConfigurableMockFederatedSearch,
    ConfigurableMockFleet,
    ConfigurableMockGraph,
    ConfigurableMockGraphManagement,
    ConfigurableMockHttpService,
    ConfigurableMockHubSearch,
    ConfigurableMockIdempotency,
    ConfigurableMockInbox,
    ConfigurableMockInference,
    ConfigurableMockOutboxCommand,
    ConfigurableMockOutboxQuery,
    ConfigurableMockPasswordLifecycle,
    ConfigurableMockPasswordReset,
    ConfigurableMockPrincipalDeactivation,
    ConfigurableMockProcedure,
    ConfigurableMockPubSub,
    ConfigurableMockQueue,
    ConfigurableMockReauthentication,
    ConfigurableMockRerank,
    ConfigurableMockRevocationStates,
    ConfigurableMockSandbox,
    ConfigurableMockSearch,
    ConfigurableMockSearchCommand,
    ConfigurableMockSearchManagement,
    ConfigurableMockSearchSnapshot,
    ConfigurableMockSeries,
    ConfigurableMockStorageCommand,
    ConfigurableMockStorageQuery,
    ConfigurableMockStorageUploads,
    ConfigurableMockStream,
    ConfigurableMockTokenLifecycle,
    ConstantMockPortFactory,
    ConstantSimpleMockFactory,
    MockAuthzDecisionFactory,
    mock_blocking_journal_txmanager,
    mock_journal_txmanager,
    mock_strict_txmanager,
    mock_txmanager,
    route_simple_stubs,
    route_stubs,
)
from forze_mock.tenancy import MockRoutedStateRegistry
from forze_mock.tenancy.routed import MockRoutedStateDepKey

from .configs import MockRouteConfig
from .keys import MockStateDepKey

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class MockIdentityConfig:
    """Optional seed data for mock identity stubs."""

    authn_routes: frozenset[StrKey] = frozenset({"main"})
    authz_routes: frozenset[StrKey] = frozenset({"main"})
    tenancy_routes: frozenset[StrKey] = frozenset({"main"})
    detach_authz_route: StrKey | None = "main"
    """Authz route whose grants a tenant's ``detach_principal`` drops, as
    ``TenancyDepsModule(authz_route=...)``; ``None`` keeps them."""


def _permission_provider_tuple(
    value: Iterable[PermissionProvider],
) -> tuple[PermissionProvider, ...]:
    """Typed, unlike a bare ``tuple``, so mypy reads the field's ``__init__`` parameter."""

    return tuple(value)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class MockDepsModule(DepsModule):
    """Register all in-memory mock contract adapters and identity stubs."""

    state: MockState = attrs.field(factory=MockState)
    routes: StrKeyMapping[MockRouteConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    identity: MockIdentityConfig | None = attrs.field(default=None)
    routed_state: MockRoutedStateRegistry | None = attrs.field(default=None)
    embeddings_dimensions: int = 8
    http: MockHttpRegistry | None = attrs.field(default=None)
    """Programmable in-memory responses for outbound ``HttpServicePort`` calls.

    ``None`` registers the port but leaves every operation unprogrammed (any call
    raises ``code="mock.http.unprogrammed"``); pass a :class:`MockHttpRegistry`
    with handlers to answer HTTP ops in-process with zero external services."""

    inference: MockInferenceRegistry | None = attrs.field(default=None)
    """Programmable pure scoring functions answering ``InferencePort`` routes.

    ``None`` registers the port but leaves every route unprogrammed (any call raises
    ``code="mock.inference.unprogrammed"``); pass a :class:`MockInferenceRegistry` with a
    deterministic function per route — purity keeps simulation replays exact."""

    rerank: MockRerankRegistry | None = attrs.field(default=None)
    """Programmable pure scoring functions answering ``RerankPort`` routes.

    ``None`` scores every route by the share of the query's words each text holds
    (:func:`~forze_mock.adapters.rerank.word_overlap_scores`); pass a
    :class:`MockRerankRegistry` to program a route's own scorer."""

    sandboxes: MockSandboxRegistry | None = attrs.field(default=None)
    """Programmable pure answers for ``SandboxPort`` routes (out-of-process execution).

    ``None`` registers the port but leaves every route unprogrammed (any call raises
    ``code="mock.sandbox.unprogrammed"``); pass a :class:`MockSandboxRegistry` with a
    function per route. The mock executes nothing — that is the seam a simulation cuts —
    so the function is where ``killed_oom``, ``killed_timeout`` and ``spawn_failed`` come
    from on demand rather than on a bad day."""

    procedures: MockProcedureRegistry | None = attrs.field(default=None)
    """Programmable in-memory handlers for the ``ProcedurePort`` (governed parametrized
    commands/compute).

    ``None`` registers the port but leaves every procedure unprogrammed (any call raises
    ``code="mock.procedures.unprogrammed"``); pass a :class:`MockProcedureRegistry` with handlers
    that model each procedure's effect on :class:`MockState`."""

    dynamic_reads: MockDynamicReadRegistry | None = attrs.field(default=None)
    """Programmable in-memory handlers for the ``DynamicReadPort`` (runtime-authored statements).

    ``None`` registers the port but leaves every route unprogrammed (any call raises
    ``code="mock.dynamic_read.unprogrammed"``); pass a :class:`MockDynamicReadRegistry` whose
    handlers return the rows a statement would have produced. The engine-enforced half of the
    plane — a write refused by a read-only transaction, a second command refused by the wire
    protocol — is deliberately absent: the mock cannot detect a write in a string and does not
    pretend to, so those refusals are pinned against real Postgres instead."""

    analytics: MockAnalyticsRegistry | None = attrs.field(default=None)
    """Programmable resolvers computing analytics query rows from the mock's current documents.

    ``None`` answers every query from the rows seeded in ``MockState.analytics_query_hits``,
    which never move. Pass a :class:`MockAnalyticsRegistry` and a registered query is computed
    per call from the stored rows, as the calling transaction sees them, and the call's params;
    a query with no resolver keeps its seeded rows."""

    derived_values: MockDerivedRegistry | None = attrs.field(default=None)
    """Programmable stand-ins for the relations that produce marked ``derived_read_fields``.

    ``None`` keeps the refusal an unsupplied marked field already raises
    (``code="mock.document.derived_unsupplied"``), which is what makes a missing value
    discoverable rather than invented. Pass a :class:`MockDerivedRegistry` with a source per
    spec and every row becomes readable — including the rows a simulation's own workload
    creates, which no seed can reach. A ``(row, view)`` source also reads other specs' rows as
    the reading transaction sees them, for an aggregate over child rows. The source is fixture
    logic, not a derivation: nothing keeps it in agreement with the view's SQL."""

    query_param_sources: MockQueryParamsRegistry | None = attrs.field(default=None)
    """Programmable sources modelling parametrized document reads (``with_parameters``).

    ``None`` leaves a ``query_params`` document read unprogrammed (a bound read raises
    ``code="mock.query_parameters.unprogrammed"``); pass a :class:`MockQueryParamsRegistry` whose
    sources produce rows from the bound params + :class:`MockState`, over which the DSL composes."""

    rotating_credentials: CredentialExchangerPort | None = attrs.field(default=None)
    """Exchanger backing an in-memory ``RotatingCredentialStorePort`` (default off).

    Counterparty-rotated credentials are the one store that cannot be wired without the
    application: the exchange is a call to *their* provider, so there is no default worth
    guessing. Pass an exchanger and the store is registered under
    ``RotatingCredentialsDepKey``; leave it ``None`` and the key stays unregistered, so a
    handler asking for a store it never wired fails at resolution rather than silently
    holding a credential nobody can rotate."""

    session_settings: Mapping[
        str, Literal["tenant_id", "principal_id"] | Callable[..., str | None]
    ] = attrs.field(factory=dict)
    """What a Postgres module's ``session_settings`` would carry, so an ``rls`` route refuses a
    call with a value missing, with the same code."""

    resilience: Literal["passthrough", "real"] = "passthrough"
    domain_events: DomainEventRegistry | None = attrs.field(default=None)

    hlc_checkpoint: bool = False
    """Wire the in-memory HLC high-water-mark store (default off).

    When ``True``, the outbox flush persists the node's clock mark into :class:`MockState`,
    so ``hlc_checkpoint_recovery_lifecycle_step`` can resume a rebuilt clock above its prior
    emissions — letting a test exercise restart monotonicity in-process. Off by default so
    existing scenarios are unperturbed (the outbox flush then resolves no checkpoint)."""

    transactions: Literal["journal", "none", "strict"] = attrs.field(default="journal")
    """Which mock transaction manager to wire (default ``"journal"``):

    - ``"journal"`` (default) — :class:`~forze_mock.adapters.tx.MockJournalTxManagerAdapter`:
      concurrency-preserving **atomicity** via a per-transaction undo journal (a failed
      operation leaves no partial writes), with row-``rev`` optimistic concurrency and
      read-only-root enforcement. The faithful default — makes simulation/DST findings
      trustworthy without serializing concurrent transactions.
    - ``"none"`` — the legacy no-op manager: writes inside a rolled-back transaction
      **persist**. Only for tests that deliberately assert that unfaithful behavior.
    - ``"strict"`` — :class:`~forze_mock.adapters.tx.MockStrictTxManagerAdapter`: whole-store
      snapshot/restore atomicity, but **serializes** root transactions (no interleaving).
    """

    strict_tx: bool = attrs.field(default=False)
    """Back-compat alias: when true, forces ``transactions="strict"``."""

    row_locks: Literal["claim", "block"] = attrs.field(default="claim")
    """How a row lock — a ``for_update`` read, or a write's own lock — meets another transaction
    holding the same row (journal transactions only):

    - ``"claim"`` (default) — no one waits. The lock is a claim, and the transaction that commits
      second over a claimed row is aborted with a conflict. Safe, but two transactions locking
      rows A and B in the same order and in opposite orders look alike: both abort.
    - ``"block"`` — the contender parks until the holder commits or rolls back, then proceeds
      against the committed row, as Postgres does; at snapshot or serializable isolation a row
      changed since the snapshot fails with ``serialization_failure`` instead. A wait that would
      close a cycle aborts the waiter with ``exc.concurrency(code="deadlock_detected")`` naming
      the rows, which a simulation reports as a ``no_lock_order_deadlock`` violation. Blocks only
      on a simulation loop, where a wait cannot hang; anywhere else the claim stands in.
    """

    permission_providers: tuple[PermissionProvider, ...] = attrs.field(
        factory=tuple, converter=_permission_provider_tuple
    )
    """Permission providers the mock's authz decision runs per request, as the identity
    plane's ``AuthzKernelConfig(permission_providers=...)`` does: a derived denial outranks a
    seeded grant, and a derived grant counts like one."""

    permission_provider_timeout: timedelta | None = attrs.field(default=DEFAULT_PROVIDER_TIMEOUT)
    """How long one provider may take before it counts as failed (its keys denied)."""

    authn_events: bool = attrs.field(default=False)
    """Register :class:`~forze_mock.adapters.events.RecordingAuthnEventSink`
    for every authn route (optional — like the real module's ``events`` knob,
    nothing is recorded by default). Recorded events land on
    ``state.authn_events`` for seed-style test inspection. A custom sink can
    still be merged under ``AuthnEventSinkDepKey`` after the module's output."""

    lockout: LockoutConfig | None = attrs.field(default=None)
    """Optional fixed-window login lockout for password authn routes, the
    current-password check of a password change and reauthentication, backed by the
    in-memory mock counter (route ``authn_lockout``). ``None`` disables it,
    mirroring the real :class:`~forze_identity.authn.AuthnDepsModule`; reauthentication
    then refuses (``reauthentication_lockout_missing``) unless
    :attr:`acknowledge_no_lockout`."""

    acknowledge_no_lockout: bool = attrs.field(default=False)
    """Serve reauthentication without :attr:`lockout`, as the real module's knob of the same
    name allows."""

    source_limit: SourceLimitConfig | None = attrs.field(default=None)
    """Optional limit on failed password checks per request source (logins, a password
    change's current password and reauthentication), as the real
    :class:`~forze_identity.authn.AuthnDepsModule`'s knob of the same name: the same refusal
    (``source_limited``), the same pair-keyed lockout beside :attr:`lockout`, and
    ``SourceLimitDepKey`` registered. Tests bind an address with
    ``ctx.inv_ctx.bind_client_address(...)``."""

    source_limit_counter_route: StrKey | None = attrs.field(default=None)
    """Keep the sources in the mock counter under this route; ``None`` keeps them in the
    limiter's own in-process store, as the real module does."""

    source_limiter: ConfigurableSourceLimit | None = attrs.field(
        init=False,
        repr=False,
        eq=False,
        default=attrs.Factory(
            lambda self: (
                ConfigurableSourceLimit(
                    config=self.source_limit, counter_route=self.source_limit_counter_route
                )
                if self.source_limit is not None
                else None
            ),
            takes_self=True,
        ),
    )
    """The one limiter the module hands out, to the authn routes and ``SourceLimitDepKey``."""

    def __attrs_post_init__(self) -> None:
        # What the identity plane's configuration refuses, the mock refuses too: a declaration
        # it would not accept can fail open in a decision.
        require_bool_flags(self, "acknowledge_no_lockout")

        check_permission_providers(self.permission_providers)
        check_provider_timeout(self.permission_provider_timeout)

        for name, source in self.session_settings.items():
            # A source the Postgres module refuses at wiring would otherwise fail at first call.
            if not callable(source) and not (
                isinstance(source, str) and source in ("tenant_id", "principal_id")
            ):
                raise exc.configuration(
                    f"session_settings[{name!r}] must be 'tenant_id', 'principal_id' or a "
                    "callable of the execution context."
                )

        if not self.session_settings and (
            rls := sorted(str(name) for name, cfg in (self.routes or {}).items() if cfg.rls)
        ):
            raise exc.configuration(
                f"Routes {', '.join(rls)} have row level security but the module declares no "
                "session_settings for their calls to carry."
            )

        if self.source_limit_counter_route is not None and self.source_limit is None:
            raise exc.configuration(
                "source_limit_counter_route is set without source_limit, which would wire no "
                "source limit at all: pass source_limit=SourceLimitConfig(...).",
                code="source_limit_route_without_config",
            )

        if self.row_locks not in ("claim", "block"):
            # A typo would otherwise run claim mode silently, the opposite of what was asked.
            raise exc.configuration(
                f'row_locks must be "claim" or "block", not {self.row_locks!r}.',
                code="mock_row_locks_unknown",
            )

        if self.row_locks == "block" and (self.strict_tx or self.transactions != "journal"):
            # Strict roots never run together and "none" has no transaction: nothing would block.
            raise exc.configuration(
                'row_locks="block" needs transactions="journal".',
                code="mock_row_locks_need_journal",
            )

    def _txmanager_factory(self) -> Any:
        """Pick the transaction-manager factory (``strict_tx`` forces strict for back-compat)."""

        mode = "strict" if self.strict_tx else self.transactions
        return {
            "journal": (
                mock_blocking_journal_txmanager
                if self.row_locks == "block"
                else mock_journal_txmanager
            ),
            "none": mock_txmanager,
            "strict": mock_strict_txmanager,
        }[mode]

    def __call__(self) -> Deps:
        document = ConfigurableMockDocument(module=self)
        dlock = ConfigurableMockDistributedLock(module=self)
        graph = ConfigurableMockGraph(module=self)
        secrets = MockSecretsPort(state=self.state)

        crypto_kms = MockKeyManagement()
        crypto_aead = AesGcmAead()
        crypto_directory = StaticKeyDirectory(KeyRef(key_id="mock-cmk"))
        crypto_keyring = Keyring(
            kms=crypto_kms,
            aead=crypto_aead,
            directory=crypto_directory,
        )
        crypto_deterministic = MockDeterministicFieldCipher()

        resilience_executor = (
            PassthroughResilienceExecutor()
            if self.resilience == "passthrough"
            else InProcessResilienceExecutor(policies=builtin_default_policies())
        )

        domain_registry = self.domain_events or DomainEventRegistry()

        def _domain_dispatcher(ctx: ExecutionContext) -> InProcessDomainEventDispatcher:
            return InProcessDomainEventDispatcher(registry=domain_registry, ctx=ctx)

        def _hlc_checkpoint(ctx: ExecutionContext) -> MockHlcCheckpointAdapter:
            return MockHlcCheckpointAdapter(state=self.state)

        def _principal_epochs(ctx: ExecutionContext) -> MockPrincipalEpochStore:
            return MockPrincipalEpochStore(
                state=self.state,
                in_transaction=lambda: ctx.tx_ctx.depth() > 0,
            )

        deps: dict[DepKey[Any], Any] = {
            MockStateDepKey: self.state,
            ResilienceExecutorDepKey: resilience_executor,
            DomainEventDispatcherDepKey: _domain_dispatcher,
            DocumentQueryDepKey: document,
            DocumentCommandDepKey: document,
            SearchQueryDepKey: ConfigurableMockSearch(module=self),
            SearchCommandDepKey: ConfigurableMockSearchCommand(module=self),
            SearchManagementDepKey: ConfigurableMockSearchManagement(module=self),
            SearchResultSnapshotDepKey: ConfigurableMockSearchSnapshot(module=self),
            HubSearchQueryDepKey: ConfigurableMockHubSearch(module=self),
            FederatedSearchQueryDepKey: ConfigurableMockFederatedSearch(module=self),
            AnalyticsQueryDepKey: ConfigurableMockAnalytics(module=self),
            AnalyticsIngestDepKey: ConfigurableMockAnalytics(module=self),
            ProcedureCommandDepKey: ConfigurableMockProcedure(module=self),
            DynamicReadDepKey: ConfigurableMockDynamicRead(module=self),
            InferenceDepKey: ConfigurableMockInference(module=self),
            RerankDepKey: ConfigurableMockRerank(module=self),
            SandboxDepKey: ConfigurableMockSandbox(module=self),
            CounterDepKey: ConfigurableMockCounter(module=self),
            CounterAdminDepKey: ConfigurableMockCounterAdmin(module=self),
            SeriesCommandDepKey: ConfigurableMockSeries(module=self),
            SeriesQueryDepKey: ConfigurableMockSeries(module=self),
            SeriesAdminDepKey: ConfigurableMockSeries(module=self),
            CacheDepKey: ConfigurableMockCache(module=self),
            IdempotencyDepKey: ConfigurableMockIdempotency(module=self),
            InboxDepKey: ConfigurableMockInbox(module=self),
            StorageQueryDepKey: ConfigurableMockStorageQuery(module=self),
            StorageCommandDepKey: ConfigurableMockStorageCommand(module=self),
            StorageUploadSessionDepKey: ConfigurableMockStorageUploads(module=self),
            GraphQueryDepKey: graph,
            GraphCommandDepKey: graph,
            GraphRawQueryDepKey: graph,
            GraphManagementDepKey: ConfigurableMockGraphManagement(module=self),
            HttpServiceDepKey: ConfigurableMockHttpService(module=self),
            TransactionManagerDepKey: self._txmanager_factory(),
            QueueQueryDepKey: ConfigurableMockQueue(module=self),
            QueueCommandDepKey: ConfigurableMockQueue(module=self, command=True),
            PubSubCommandDepKey: ConfigurableMockPubSub(module=self, command=True),
            PubSubQueryDepKey: ConfigurableMockPubSub(module=self),
            StreamQueryDepKey: ConfigurableMockStream(module=self),
            StreamCommandDepKey: ConfigurableMockStream(module=self, command=True),
            AckStreamGroupQueryDepKey: ConfigurableMockAckStreamGroup(module=self),
            AckStreamGroupAdminDepKey: ConfigurableMockAckStreamGroupAdmin(module=self),
            CommitStreamGroupQueryDepKey: ConfigurableMockCommitStreamGroup(module=self),
            CommitStreamGroupAdminDepKey: ConfigurableMockCommitStreamGroupAdmin(module=self),
            OutboxCommandDepKey: ConfigurableMockOutboxCommand(module=self),
            OutboxQueryDepKey: ConfigurableMockOutboxQuery(module=self),
            # The store serves both protocols; the admin key is separate so a read-only
            # QUERY can acquire the depth probes without the claim/mark port.
            OutboxAdminDepKey: ConfigurableMockOutboxQuery(module=self),
            DistributedLockQueryDepKey: dlock,
            DistributedLockCommandDepKey: dlock,
            FleetDepKey: ConfigurableMockFleet(module=self),
            RevocationStatesDepKey: ConfigurableMockRevocationStates(module=self),
            PrincipalEpochDepKey: _principal_epochs,
            # The stand-in token lifecycle's sessions, which the session purge step reaches here.
            SessionPurgeDepKey: ConstantSimpleMockFactory(
                port=MockSessionPurgePort(state=self.state)
            ),
            EmbeddingsProviderDepKey: ConfigurableMockEmbeddings(
                module=self,
                dimensions=self.embeddings_dimensions,
            ),
            DurableWorkflowCommandDepKey: ConfigurableMockDurableWorkflowCommand(module=self),
            DurableWorkflowQueryDepKey: ConfigurableMockDurableWorkflowQuery(module=self),
            DurableWorkflowScheduleCommandDepKey: ConfigurableMockDurableWorkflowScheduleCommand(
                module=self
            ),
            DurableWorkflowScheduleQueryDepKey: ConfigurableMockDurableWorkflowScheduleQuery(
                module=self
            ),
            DurableFunctionEventCommandDepKey: ConfigurableMockDurableFunctionEvent(module=self),
            DurableFunctionStepDepKey: ConfigurableMockDurableFunctionStep(module=self),
            DurableRunStoreDepKey: ConfigurableMockDurableRunStore(module=self),
            DurableRunAdminDepKey: ConfigurableMockDurableRunStore(module=self),
            DurableScheduleStoreDepKey: ConfigurableMockDurableSchedule(module=self),
            SecretsDepKey: secrets,
            # The same store serves both protocols; the admin key is separate so
            # the data path never acquires write access by accident.
            SecretsAdminDepKey: secrets,
            SecretsLeaseDepKey: MockDynamicSecretsPort(state=self.state),
            KeyManagementDepKey: crypto_kms,
            AeadDepKey: crypto_aead,
            KeyDirectoryDepKey: crypto_directory,
            KeyringDepKey: crypto_keyring,
            DeterministicCipherDepKey: crypto_deterministic,
        }

        if self.rotating_credentials is not None:
            exchanger = self.rotating_credentials
            # Tenancy mirrors the Postgres config flag through the route table: a route
            # config named "rotating_credentials" with tenant_aware=True makes the oracle
            # require a bound tenant fail-closed, exactly as
            # PostgresRotatingCredentialsConfig(tenant_aware=True) does — without it, a
            # deployment that demands tagged tenancy could not be modelled here at all.
            rotating_route = (self.routes or {}).get("rotating_credentials")
            rotating_tenant_aware = rotating_route.tenant_aware if rotating_route else False

            # Factories, not singletons, for the same reason the Postgres wiring is: the
            # tenant provider only exists per execution context, and a singleton without
            # one stores every tenant's grant under the unbound key — so a per-tenant
            # sweep tested against the oracle silently degenerated to a global scan.
            # Single-flight survives the change because the lock stripe lives on the
            # shared MockState, not on the per-scope adapter.
            def _rotating_store(ctx: ExecutionContext) -> MockRotatingCredentialStore:
                return MockRotatingCredentialStore(
                    state=self.state,
                    exchanger=exchanger,
                    # Sealed by default, matching the Postgres store: a mock that kept
                    # credentials in the clear would make the at-rest behaviour differ
                    # from production on the one store where that difference matters most.
                    cipher=crypto_keyring,
                    accept=plaintext_gate(ctx.deps, "rotating_credential:store"),
                    tenant_aware=rotating_tenant_aware,
                    tenant_provider=ctx.inv_ctx.get_tenant,
                )

            # The control-plane scan rides the same opt-in: a wired store without its
            # sweep visibility would leave idle-grant liveness untestable on the oracle.
            def _rotating_admin(ctx: ExecutionContext) -> MockRotatingCredentialsAdmin:
                return MockRotatingCredentialsAdmin(
                    state=self.state,
                    tenant_aware=rotating_tenant_aware,
                    tenant_provider=ctx.inv_ctx.get_tenant,
                )

            deps[RotatingCredentialsDepKey] = _rotating_store
            deps[RotatingCredentialsAdminDepKey] = _rotating_admin

        if self.routed_state is not None:
            deps[MockRoutedStateDepKey] = self.routed_state

        if self.source_limiter is not None:
            deps[SourceLimitDepKey] = self.source_limiter

        if self.hlc_checkpoint:
            deps[HlcCheckpointDepKey] = _hlc_checkpoint

        id_cfg = self.identity or MockIdentityConfig()
        authn_keys = id_cfg.authn_routes
        authz_keys = id_cfg.authz_routes
        tenancy_keys = id_cfg.tenancy_routes

        authn_factory = ConfigurableMockAuthn(module=self)
        token_lifecycle = ConfigurableMockTokenLifecycle(module=self)
        password_lifecycle = ConfigurableMockPasswordLifecycle(module=self)
        password_reset = ConfigurableMockPasswordReset(module=self)
        reauthentication = ConfigurableMockReauthentication(module=self)

        # Identity deps are registered ROUTED with configurable factories — the
        # same shape the real identity modules use — so kit handlers, hooks, and
        # the ctx.authn / ctx.authz accessors resolve real working ports.
        identity_routed: dict[DepKey[Any], dict[StrKey, Any]] = {
            AuthnDepKey: dict.fromkeys(authn_keys, authn_factory),
            PasswordVerifierDepKey: route_stubs(
                MockPasswordVerifierPort, authn_keys, state=self.state
            ),
            TokenVerifierDepKey: route_stubs(MockTokenVerifierPort, authn_keys, state=self.state),
            ApiKeyVerifierDepKey: route_stubs(MockApiKeyVerifierPort, authn_keys, state=self.state),
            PrincipalResolverDepKey: route_stubs(
                MockPrincipalResolverPort, authn_keys, state=self.state
            ),
            PrincipalEligibilityDepKey: route_stubs(MockPrincipalEligibilityPort, authn_keys),
            PrincipalDeactivationDepKey: {
                route: ConfigurableMockPrincipalDeactivation(module=self) for route in authn_keys
            },
            TokenLifecycleDepKey: dict.fromkeys(authn_keys, token_lifecycle),
            PasswordLifecycleDepKey: dict.fromkeys(authn_keys, password_lifecycle),
            PasswordResetDepKey: dict.fromkeys(authn_keys, password_reset),
            ReauthenticationDepKey: dict.fromkeys(authn_keys, reauthentication),
            ApiKeyLifecycleDepKey: route_stubs(MockApiKeyLifecyclePort, authn_keys),
            PasswordAccountProvisioningDepKey: route_stubs(
                MockPasswordAccountProvisioningPort, authn_keys
            ),
            PrincipalRegistryDepKey: route_stubs(
                MockPrincipalRegistryPort, authz_keys, state=self.state
            ),
            RoleAssignmentDepKey: route_stubs(MockRoleAssignmentPort, authz_keys),
            GrantQueryDepKey: route_stubs(MockGrantQueryPort, authz_keys),
            DelegationGrantDepKey: route_stubs(
                MockDelegationGrantPort, authz_keys, state=self.state
            ),
            DelegationDepKey: route_stubs(MockDelegationPort, authz_keys, state=self.state),
            AuthzDecisionDepKey: (
                {
                    route: MockAuthzDecisionFactory(
                        state=self.state,
                        route=str(route),
                        providers=self.permission_providers,
                        provider_timeout=self.permission_provider_timeout,
                    )
                    for route in authz_keys
                }
                if self.permission_providers
                else route_stubs(MockAuthzDecisionPort, authz_keys, state=self.state)
            ),
            AuthzScopeDepKey: route_stubs(MockAuthzScopePort, authz_keys),
            # Simple, not configurable: both tenancy keys are ``SimpleDepPort`` s, so a
            # ``(ctx, spec)`` factory here raises the moment anything resolves them.
            TenantResolverDepKey: route_simple_stubs(
                MockTenantResolverPort, tenancy_keys, state=self.state
            ),
            TenantManagementDepKey: {
                route: ConstantSimpleMockFactory(
                    port=MockTenantManagementPort(
                        state=self.state,
                        route=str(route),
                        authz_route=(
                            None
                            if id_cfg.detach_authz_route is None
                            else str(id_cfg.detach_authz_route)
                        ),
                    )
                )
                for route in tenancy_keys
            },
        }

        if self.authn_events:
            recording = RecordingAuthnEventSink(state=self.state)
            identity_routed[AuthnEventSinkDepKey] = {
                route: ConstantMockPortFactory(port=recording) for route in authn_keys
            }

        # Everything the mock registers is marked *fallback*: it is a background
        # environment, not a claim on a key. Merged alone it behaves exactly as before
        # (the marks are inert without an overlap); merged with a real backend module the
        # real registration wins for the keys and routes it covers, and the mock keeps
        # answering the rest — so "real Postgres, mock everything else" is one deps list
        # instead of a hand-built backend-only context. What the mock still serves in such
        # a context is reported at freeze (see ``ProviderStore.fallback_report``).
        return Deps.merge(
            Deps.plain(deps, fallback=True),
            Deps.routed(identity_routed, fallback=True),
        )
