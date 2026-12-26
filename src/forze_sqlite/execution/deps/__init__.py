"""SQLite dependency factories, module and lifecycle step."""

from .module import (
    SQLITE_CLIENT_CAPABILITY,
    ConfigurableSqliteCounter,
    ConfigurableSqliteDocument,
    ConfigurableSqliteSeries,
    ConfigurableSqliteTx,
    SqliteClientDepKey,
    SqliteDepsModule,
    SqliteShutdownHook,
    reseal_sqlite_store,
    sqlite_lifecycle_step,
)

# ----------------------- #

__all__ = [
    "SqliteDepsModule",
    "SqliteClientDepKey",
    "ConfigurableSqliteSeries",
    "ConfigurableSqliteDocument",
    "ConfigurableSqliteTx",
    "ConfigurableSqliteCounter",
    "SqliteShutdownHook",
    "sqlite_lifecycle_step",
    "reseal_sqlite_store",
    "SQLITE_CLIENT_CAPABILITY",
]
