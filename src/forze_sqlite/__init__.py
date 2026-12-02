"""SQLite integration for Forze: an app's own embedded stores, one file each.

Standard library only (``sqlite3``), so the ``sqlite`` extra installs nothing. Ships the
series store: rows of one series in a file created ``0600``, set aside whole when it does
not open under the current keys.
"""

from .adapters import SqliteSeriesFile
from .execution import (
    ConfigurableSqliteSeries,
    SqliteClientDepKey,
    SqliteDepsModule,
    SqliteShutdownHook,
    sqlite_lifecycle_step,
)
from .kernel import SqliteClient, SqliteStore, safe_file_stem

# ----------------------- #

__all__ = [
    "SqliteClient",
    "SqliteStore",
    "SqliteSeriesFile",
    "SqliteDepsModule",
    "SqliteClientDepKey",
    "ConfigurableSqliteSeries",
    "SqliteShutdownHook",
    "sqlite_lifecycle_step",
    "safe_file_stem",
]
