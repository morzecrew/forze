"""Postgres execution configs (frozen attrs)."""

from .analytics import PostgresAnalyticsConfig, PostgresQueryConfig
from .counter import PostgresCounterConfig
from .dlock import PostgresDistributedLockConfig
from .document import PostgresDocumentConfig, PostgresReadOnlyDocumentConfig
from .durable import (
    DURABLE_RUN_WAKE_CHANNEL,
    PostgresDurableRunConfig,
    PostgresDurableScheduleConfig,
    PostgresDurableStepConfig,
)
from .dynamic_read import PostgresDynamicReadConfig
from .federated import (
    PostgresFederatedSearchConfig,
    PostgresFederatedSearchLeg,
    PostgresFederatedSearchLegHub,
    PostgresFederatedSearchLegSearch,
)
from .hlc_checkpoint import PostgresHlcCheckpointConfig
from .hub import PostgresHubSearchConfig, PostgresHubSearchMemberConfig
from .idempotency import PostgresIdempotencyConfig
from .inbox import PostgresInboxConfig
from .outbox import PostgresOutboxConfig
from .principal_epoch import PostgresPrincipalEpochConfig
from .procedure import PostgresProcedureConfig
from .rotating_credentials import PostgresRotatingCredentialsConfig
from .search import (
    FtsEngine,
    PgroongaAuto,
    PgroongaEngine,
    PgroongaPlan,
    PgroongaScoreVersion,
    PostgresSearchConfig,
    SearchEngine,
    SearchEngineSpec,
    VectorEngine,
    VectorEngineDistance,
    validate_fts_groups_for_search_spec,
)

# ----------------------- #

__all__ = [
    "DURABLE_RUN_WAKE_CHANNEL",
    "FtsEngine",
    "PgroongaAuto",
    "PgroongaEngine",
    "PgroongaPlan",
    "PgroongaScoreVersion",
    "PostgresAnalyticsConfig",
    "PostgresDocumentConfig",
    "PostgresDurableRunConfig",
    "PostgresDurableScheduleConfig",
    "PostgresDurableStepConfig",
    "PostgresDynamicReadConfig",
    "PostgresFederatedSearchConfig",
    "PostgresFederatedSearchLeg",
    "PostgresFederatedSearchLegHub",
    "PostgresFederatedSearchLegSearch",
    "PostgresHlcCheckpointConfig",
    "PostgresPrincipalEpochConfig",
    "PostgresHubSearchConfig",
    "PostgresHubSearchMemberConfig",
    "PostgresCounterConfig",
    "PostgresDistributedLockConfig",
    "PostgresIdempotencyConfig",
    "PostgresInboxConfig",
    "PostgresOutboxConfig",
    "PostgresProcedureConfig",
    "PostgresQueryConfig",
    "PostgresReadOnlyDocumentConfig",
    "PostgresRotatingCredentialsConfig",
    "PostgresSearchConfig",
    "SearchEngine",
    "SearchEngineSpec",
    "VectorEngine",
    "VectorEngineDistance",
    "validate_fts_groups_for_search_spec",
]
