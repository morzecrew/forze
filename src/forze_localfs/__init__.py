"""Directory storage for Forze: the object-storage contracts over a local POSIX directory.

Standard library only, so the ``localfs`` extra installs nothing. An object is a JSON record
named by the SHA-256 of its key plus an immutable blob beside it, and the record is the commit
point: a crash leaves an orphan file, never a torn object. For running an app with no object
store; tests use the mock. POSIX only, and not over NFS.
"""

from .execution import (
    ConfigurableLocalFsStorage,
    LocalFsClientDepKey,
    LocalFsDepsModule,
    LocalFsStorageConfig,
    localfs_lifecycle_step,
)
from .kernel import LocalFsClient

# ----------------------- #

__all__ = [
    "LocalFsClient",
    "LocalFsDepsModule",
    "LocalFsClientDepKey",
    "LocalFsStorageConfig",
    "ConfigurableLocalFsStorage",
    "localfs_lifecycle_step",
]
