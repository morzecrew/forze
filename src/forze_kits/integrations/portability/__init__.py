"""Portable export/import: an application's system-of-record state, through the ports and out.

Export walks the runtime's spec inventory and streams each plane's state into a backend-agnostic
archive — decrypted on read, so it never depends on the source's keys; import replays it into any
other wired backend, re-sealing under the target's. The trust story is the plane-completeness
doctrine: every plane an application binds declares itself *exportable*, *rebuildable*,
or *drained*, and an export **refuses anything it cannot account for** rather than ship an artifact
that looks complete and is not.

This is a **portability** plane, not backup — durability stays your backend's job (WAL / PITR /
snapshots). A file artifact is **plaintext by construction** (treat it as credential-adjacent, RFC
0017 §9) — so pass an :class:`ArchiveSealer` to ``export_archive`` / ``import_archive`` for envelope
encryption at rest: a per-archive data key seals every file and blob, wrapped under a KMS/CMK whose
plaintext never leaves the KMS. The direct ``migrate`` mode fuses export and import ports-to-ports so
nothing plaintext is ever written to disk — the recommended path for a backend migration. Documents,
blobs, graph and counters, under a per-tenant or full-system scope, all ship today.
"""

from ._core import OnConflict
from ._crypt import ArchiveSealer
from .determinism import (
    ContentComparison,
    FileDifference,
    RunManifest,
    RunStatus,
    compare_content,
    run_manifest,
)
from .export import ArchiveExporter, export_archive
from .import_ import ArchiveBounds, ArchiveImporter, ArchiveTrust, import_archive, verify_archive
from .manifest import FORMAT_VERSION, ArchiveEncryption, ArchiveFile, Manifest, ScopeManifest
from .migrate import ArchiveMigrator, migrate
from .report import (
    ArchiveVerification,
    CounterExport,
    CounterImport,
    DocumentExport,
    DocumentImport,
    ExportReport,
    GraphExport,
    GraphImport,
    ImportReport,
    MigrateReport,
    SignerIdentity,
    StorageExport,
    StorageImport,
    VerificationFailure,
)
from .scope import UNTENANTED, ExportScope, FullScope, TenantScope

# ----------------------- #

__all__ = [
    "FORMAT_VERSION",
    "ArchiveBounds",
    "ArchiveEncryption",
    "ArchiveExporter",
    "ArchiveFile",
    "ArchiveImporter",
    "ArchiveMigrator",
    "ArchiveSealer",
    "ArchiveTrust",
    "ArchiveVerification",
    "ContentComparison",
    "CounterExport",
    "CounterImport",
    "DocumentExport",
    "DocumentImport",
    "ExportReport",
    "ExportScope",
    "FileDifference",
    "FullScope",
    "UNTENANTED",
    "GraphExport",
    "GraphImport",
    "ImportReport",
    "Manifest",
    "MigrateReport",
    "OnConflict",
    "RunManifest",
    "RunStatus",
    "ScopeManifest",
    "SignerIdentity",
    "StorageExport",
    "StorageImport",
    "TenantScope",
    "VerificationFailure",
    "compare_content",
    "export_archive",
    "import_archive",
    "migrate",
    "run_manifest",
    "verify_archive",
]
