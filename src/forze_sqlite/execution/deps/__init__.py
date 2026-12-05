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
    "SQLITE_CLIENT_CAPABILITY",
]
