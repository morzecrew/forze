"""In-memory adapters implementing Forze application contracts."""

from __future__ import annotations

from forze_mock.adapters.analytics import MockAnalyticsAdapter
from forze_mock.adapters.analytics_resolvers import (
    MockAnalyticsRegistry,
    MockAnalyticsResolver,
    MockAnalyticsView,
)
from forze_mock.adapters.cache import MockCacheAdapter
from forze_mock.adapters.counter import MockCounterAdapter, MockCounterAdminAdapter
from forze_mock.adapters.crypto import MockDeterministicFieldCipher, MockKeyManagement
from forze_mock.adapters.derived_values import (
    MockDerivedRegistry,
    MockDerivedSource,
)
from forze_mock.adapters.dlock import MockDistributedLockAdapter
from forze_mock.adapters.document import MockDocumentAdapter
from forze_mock.adapters.durable import (
    MockDurableFunctionEventAdapter,
    MockDurableFunctionStepAdapter,
    MockDurableRunStore,
    MockDurableScheduleStore,
    MockDurableWorkflowCommandAdapter,
    MockDurableWorkflowQueryAdapter,
    MockDurableWorkflowScheduleCommandAdapter,
    MockDurableWorkflowScheduleQueryAdapter,
)
from forze_mock.adapters.dynamic_read import (
    MockDynamicReadAdapter,
    MockDynamicReadHandler,
    MockDynamicReadRegistry,
)
from forze_mock.adapters.embeddings import MockHashEmbeddingsProvider
from forze_mock.adapters.events import RecordingAuthnEventSink
from forze_mock.adapters.fleet import MockFleetAdapter
from forze_mock.adapters.graph import MockGraphAdapter, MockGraphManagementAdapter
from forze_mock.adapters.http import MockHttpRegistry, MockHttpServiceAdapter
from forze_mock.adapters.idempotency import MockIdempotencyAdapter
from forze_mock.adapters.inbox import MockInboxAdapter
from forze_mock.adapters.inference import (
    MockInferenceAdapter,
    MockInferencePredict,
    MockInferenceRegistry,
)
from forze_mock.adapters.outbox import MockOutboxRow, MockOutboxStore
from forze_mock.adapters.procedure import (
    MockProcedureAdapter,
    MockProcedureHandler,
    MockProcedureRegistry,
)
from forze_mock.adapters.pubsub import MockPubSubAdapter
from forze_mock.adapters.query_params import (
    MockQueryParamsRegistry,
    MockQueryParamsSource,
)
from forze_mock.adapters.queue import MockQueueAdapter
from forze_mock.adapters.rerank import (
    MockRerank,
    MockRerankRegistry,
    MockRerankScorer,
    word_overlap_scores,
)
from forze_mock.adapters.resilience import PassthroughResilienceExecutor
from forze_mock.adapters.sandbox import (
    MOCK_SANDBOX_BACKEND,
    MockSandbox,
    MockSandboxRegistry,
    MockSandboxRun,
)
from forze_mock.adapters.search import (
    MockFederatedSearchAdapter,
    MockHubSearchAdapter,
    MockSearchAdapter,
    MockSearchCommandAdapter,
    MockSearchManagementAdapter,
    MockSearchResultSnapshotAdapter,
)
from forze_mock.adapters.storage import MockStorageAdapter
from forze_mock.adapters.stream import (
    MockAckStreamGroupAdapter,
    MockAckStreamGroupAdminAdapter,
    MockCommitStreamGroupAdapter,
    MockCommitStreamGroupAdminAdapter,
    MockStreamAdapter,
)
from forze_mock.adapters.tx import (
    MockJournalTxManagerAdapter,
    MockStrictTxManagerAdapter,
    MockTxLockAdapter,
    MockTxManagerAdapter,
)
from forze_mock.state import MockState

__all__ = [
    "MockState",
    "RecordingAuthnEventSink",
    "MockDocumentAdapter",
    "MockSearchAdapter",
    "MockSearchCommandAdapter",
    "MockSearchManagementAdapter",
    "MockSearchResultSnapshotAdapter",
    "MockHubSearchAdapter",
    "MockFederatedSearchAdapter",
    "MockGraphAdapter",
    "MockGraphManagementAdapter",
    "MockHttpServiceAdapter",
    "MockHttpRegistry",
    "MockCounterAdapter",
    "MockCounterAdminAdapter",
    "MockDeterministicFieldCipher",
    "MockKeyManagement",
    "MockCacheAdapter",
    "MockIdempotencyAdapter",
    "MockInboxAdapter",
    "MockInferenceAdapter",
    "MockInferencePredict",
    "MockInferenceRegistry",
    "MockRerank",
    "MockRerankRegistry",
    "MockRerankScorer",
    "word_overlap_scores",
    "MOCK_SANDBOX_BACKEND",
    "MockSandbox",
    "MockSandboxRegistry",
    "MockSandboxRun",
    "MockStorageAdapter",
    "MockTxManagerAdapter",
    "MockTxLockAdapter",
    "MockStrictTxManagerAdapter",
    "MockJournalTxManagerAdapter",
    "MockQueueAdapter",
    "MockPubSubAdapter",
    "MockStreamAdapter",
    "MockAckStreamGroupAdapter",
    "MockAckStreamGroupAdminAdapter",
    "MockCommitStreamGroupAdapter",
    "MockCommitStreamGroupAdminAdapter",
    "MockAnalyticsAdapter",
    "MockAnalyticsRegistry",
    "MockAnalyticsResolver",
    "MockAnalyticsView",
    "MockDynamicReadAdapter",
    "MockDynamicReadHandler",
    "MockDynamicReadRegistry",
    "MockProcedureAdapter",
    "MockProcedureRegistry",
    "MockProcedureHandler",
    "MockDerivedRegistry",
    "MockDerivedSource",
    "MockQueryParamsRegistry",
    "MockQueryParamsSource",
    "MockDistributedLockAdapter",
    "MockFleetAdapter",
    "MockDurableWorkflowCommandAdapter",
    "MockDurableWorkflowQueryAdapter",
    "MockDurableWorkflowScheduleCommandAdapter",
    "MockDurableWorkflowScheduleQueryAdapter",
    "MockDurableFunctionEventAdapter",
    "MockDurableFunctionStepAdapter",
    "MockDurableRunStore",
    "MockDurableScheduleStore",
    "MockOutboxStore",
    "MockOutboxRow",
    "MockHashEmbeddingsProvider",
    "PassthroughResilienceExecutor",
]
