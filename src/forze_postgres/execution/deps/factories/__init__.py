"""Postgres dependency factories (document, search, hub, federated, analytics, tx)."""

from .analytics import ConfigurablePostgresAnalytics
from .counter import ConfigurablePostgresCounter, ConfigurablePostgresCounterAdmin
from .dlock import ConfigurablePostgresDistributedLock
from .document import (
    ConfigurablePostgresDocument,
    ConfigurablePostgresReadOnlyDocument,
)
from .durable import (
    ConfigurablePostgresDurableRun,
    ConfigurablePostgresDurableSchedule,
    ConfigurablePostgresDurableStep,
)
from .dynamic_read import ConfigurablePostgresDynamicRead
from .federated import ConfigurablePostgresFederatedSearch
from .hlc_checkpoint import ConfigurablePostgresHlcCheckpoint
from .hub import ConfigurablePostgresHubSearch
from .hub_builder import build_hub_leg_runtimes
from .idempotency import ConfigurablePostgresIdempotency
from .inbox import ConfigurablePostgresInbox
from .outbox import (
    ConfigurablePostgresOutbox,
    ConfigurablePostgresOutboxAdmin,
    ConfigurablePostgresOutboxCommand,
    ConfigurablePostgresOutboxQuery,
)
from .principal_epoch import ConfigurablePostgresPrincipalEpoch
from .procedure import ConfigurablePostgresProcedure
from .rotating_credentials import (
    ConfigurablePostgresRotatingCredentials,
    ConfigurablePostgresRotatingCredentialsAdmin,
)
from .search import (
    ConfigurablePostgresSearch,
    postgres_search_port_for_config,
)
from .tx import postgres_txmanager

# ----------------------- #

__all__ = [
    "ConfigurablePostgresAnalytics",
    "ConfigurablePostgresCounter",
    "ConfigurablePostgresCounterAdmin",
    "ConfigurablePostgresDistributedLock",
    "ConfigurablePostgresIdempotency",
    "ConfigurablePostgresInbox",
    "ConfigurablePostgresOutbox",
    "ConfigurablePostgresOutboxAdmin",
    "ConfigurablePostgresOutboxCommand",
    "ConfigurablePostgresOutboxQuery",
    "ConfigurablePostgresDocument",
    "ConfigurablePostgresDurableRun",
    "ConfigurablePostgresDurableSchedule",
    "ConfigurablePostgresDurableStep",
    "ConfigurablePostgresDynamicRead",
    "ConfigurablePostgresFederatedSearch",
    "ConfigurablePostgresHlcCheckpoint",
    "ConfigurablePostgresPrincipalEpoch",
    "ConfigurablePostgresHubSearch",
    "ConfigurablePostgresProcedure",
    "ConfigurablePostgresReadOnlyDocument",
    "ConfigurablePostgresRotatingCredentials",
    "ConfigurablePostgresRotatingCredentialsAdmin",
    "ConfigurablePostgresSearch",
    "build_hub_leg_runtimes",
    "postgres_search_port_for_config",
    "postgres_txmanager",
]
