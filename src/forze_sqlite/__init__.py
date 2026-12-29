"""SQLite integration for Forze: an app's own embedded stores, one file each.

Standard library only (``sqlite3``), so the ``sqlite`` extra installs nothing. Ships two
kinds of store, each file created ``0600``:

- the series store: rows of one series in a file, set aside whole when it does not open
  under the current keys;
- a sealed store of documents, transactions and counters for a single-process app, every row
  one keyring envelope, refused and left untouched when it does not open.
"""

from .adapters import (
    SqliteCounter,
    SqliteCountersFile,
    SqliteDocumentAdapter,
    SqliteDocumentsFile,
    SqliteSeriesFile,
    SqliteTxManager,
    SqliteTxScopeKey,
)
from .execution import (
    SQLITE_CLIENT_CAPABILITY,
    ConfigurableSqliteCounter,
    ConfigurableSqliteDocument,
    ConfigurableSqliteSeries,
    ConfigurableSqliteTx,
    SqliteClientDepKey,
    SqliteDepsModule,
    SqliteShutdownHook,
    SqliteStoreAdmin,
    reseal_sqlite_store,
    sqlite_counter_purge_lifecycle_step,
    sqlite_lifecycle_step,
    verify_sqlite_store,
)
from .kernel import ResealReport, ResealUnreadable, SqliteClient, SqliteStore, safe_file_stem

# ----------------------- #

__all__ = [
    "SqliteClient",
    "SqliteStore",
    "SqliteSeriesFile",
    "SqliteDocumentsFile",
    "SqliteDocumentAdapter",
    "SqliteTxManager",
    "SqliteTxScopeKey",
    "SqliteDepsModule",
    "SqliteClientDepKey",
    "ConfigurableSqliteSeries",
    "ConfigurableSqliteDocument",
    "ConfigurableSqliteTx",
    "ConfigurableSqliteCounter",
    "SqliteCountersFile",
    "SqliteCounter",
    "SqliteShutdownHook",
    "sqlite_lifecycle_step",
    "reseal_sqlite_store",
    "verify_sqlite_store",
    "SqliteStoreAdmin",
    "ResealReport",
    "ResealUnreadable",
    "SQLITE_CLIENT_CAPABILITY",
    "sqlite_counter_purge_lifecycle_step",
    "safe_file_stem",
]
