"""What an export or import did, per plane — enough for an operator to trust or to retry."""

from __future__ import annotations

from datetime import datetime
from typing import Literal
from uuid import UUID

import attrs

from .manifest import ScopeManifest, SignedScopeManifest

# ----------------------- #

Authenticity = Literal["verified", "unverified", "legacy_unsigned"]
"""How an import's authenticity was established (RFC 0113 §5.7)."""

VerificationStatus = Literal["pass", "fail", "unknown"]
"""The outcome of one offline verification check."""


@attrs.frozen(kw_only=True)
class SignerIdentity:
    """A signature's claimed key identity, in JSON-native form for reports."""

    suite: str
    provider: str
    key_id: str
    key_version: str


@attrs.frozen(kw_only=True)
class VerificationFailure:
    """One failed offline verification check, naming its check and path, never content."""

    check: str
    summary: str
    path: str | None = None
    code: str | None = None


@attrs.frozen(kw_only=True)
class ArchiveVerification:
    """What :func:`verify_archive` reports for one archive, offline."""

    authenticity: Authenticity | None
    export_id: UUID | None = None
    created_at: datetime | None = None
    signers: tuple[SignerIdentity, ...] = ()
    scope: ScopeManifest | SignedScopeManifest | None = None
    registry_fingerprint: str | None = None
    file_count: int = 0
    blob_count: int = 0
    failures: tuple[VerificationFailure, ...] = ()
    target_match: VerificationStatus = "unknown"
    index_check: VerificationStatus = "unknown"
    blob_completeness: VerificationStatus = "unknown"

    def __attrs_post_init__(self) -> None:
        allowed = ("pass", "fail", "unknown")
        if self.target_match not in allowed:
            raise ValueError(f"target_match must be one of {allowed}")
        if self.index_check not in allowed:
            raise ValueError(f"index_check must be one of {allowed}")
        if self.blob_completeness not in allowed:
            raise ValueError(f"blob_completeness must be one of {allowed}")

    @property
    def ok(self) -> bool:
        return not self.failures

    @property
    def passed(self) -> bool:
        return not self.failures


# ----------------------- #


@attrs.frozen(kw_only=True)
class DocumentExport:
    """One document spec's contribution to an archive."""

    name: str
    rows: int


@attrs.frozen(kw_only=True)
class StorageExport:
    """One storage route's contribution to an archive."""

    name: str
    blobs: int


@attrs.frozen(kw_only=True)
class GraphExport:
    """One graph module's contribution to an archive — every node and edge kind walked."""

    name: str
    vertices: int
    edges: int


@attrs.frozen(kw_only=True)
class CounterExport:
    """One counter spec's contribution to an archive — one row per allocated ``suffix``."""

    name: str
    partitions: int


@attrs.frozen(kw_only=True)
class ExportReport:
    """The outcome of an :func:`export_archive` run."""

    documents: tuple[DocumentExport, ...]
    """Per-spec row counts, in the order the specs were walked."""

    storage: tuple[StorageExport, ...] = ()
    """Per-route blob counts."""

    graph: tuple[GraphExport, ...] = ()
    """Per-module vertex + edge counts."""

    counters: tuple[CounterExport, ...] = ()
    """Per-spec counter partition counts."""

    rebuild: tuple[str, ...]
    """Derived planes the target will recompute rather than receive — carried into the manifest so
    the import side can echo the same promise."""

    # ....................... #

    @property
    def total_rows(self) -> int:
        return sum(doc.rows for doc in self.documents)

    @property
    def total_blobs(self) -> int:
        return sum(route.blobs for route in self.storage)

    @property
    def total_vertices(self) -> int:
        return sum(module.vertices for module in self.graph)

    @property
    def total_edges(self) -> int:
        return sum(module.edges for module in self.graph)

    @property
    def total_counters(self) -> int:
        return sum(spec.partitions for spec in self.counters)


# ....................... #


@attrs.frozen(kw_only=True)
class DocumentImport:
    """One document spec's outcome on import.

    ``imported`` + ``skipped_existing`` = the rows the archive carried for this spec. They are kept
    apart because ``ensure`` semantics make a re-run land entirely in ``skipped_existing`` — which
    is convergence, not a no-op that lost data, and an operator reading the report must be able to
    tell the difference.
    """

    name: str
    imported: int
    skipped_existing: int

    # ....................... #

    @property
    def rows(self) -> int:
        return self.imported + self.skipped_existing


@attrs.frozen(kw_only=True)
class StorageImport:
    """One storage route's outcome on import."""

    name: str
    uploaded: int


@attrs.frozen(kw_only=True)
class GraphImport:
    """One graph module's outcome on import — vertices then edges, both ``ensure``-idempotent."""

    name: str
    vertices: int
    edges: int


@attrs.frozen(kw_only=True)
class CounterImport:
    """One counter spec's outcome on import — each partition ``reset`` to its archived value."""

    name: str
    restored: int


@attrs.frozen(kw_only=True)
class ImportReport:
    """The outcome of an :func:`import_archive` run."""

    documents: tuple[DocumentImport, ...]
    storage: tuple[StorageImport, ...] = ()
    graph: tuple[GraphImport, ...] = ()
    counters: tuple[CounterImport, ...] = ()
    rebuild: tuple[str, ...]
    """Derived planes the caller must now rebuild on the target (search indexes, projected
    analytics). Import does not rebuild them itself in P1; it reports what the manifest declared so
    nothing is silently missing."""

    authenticity: Authenticity = "legacy_unsigned"
    """Which authenticity column the import fell in: ``verified``, ``unverified`` or
    ``legacy_unsigned`` (RFC 0113 §5.7)."""

    export_id: UUID | None = None
    """The signed manifest's export id, when the archive carries one."""

    signed_by: tuple[SignerIdentity, ...] = ()
    """The claimed signer keys from ``manifest.sig``, empty for an unsigned archive."""

    # ....................... #

    @property
    def total_imported(self) -> int:
        return sum(doc.imported for doc in self.documents)

    @property
    def total_blobs(self) -> int:
        return sum(route.uploaded for route in self.storage)

    @property
    def total_vertices(self) -> int:
        return sum(module.vertices for module in self.graph)

    @property
    def total_edges(self) -> int:
        return sum(module.edges for module in self.graph)

    @property
    def total_counters(self) -> int:
        return sum(spec.restored for spec in self.counters)


# ....................... #


@attrs.frozen(kw_only=True)
class MigrateReport:
    """The outcome of a direct :func:`migrate` — what landed in the target, per plane.

    A migration is an export and an import fused per chunk, so its result is the *import* half's
    shape: the same :class:`DocumentImport` / :class:`StorageImport` outcomes, reporting what the
    target received. ``rebuild`` comes from the source plan (not a manifest — there is none), so the
    operator still learns which derived planes to recompute on the target after the copy.
    """

    documents: tuple[DocumentImport, ...]
    storage: tuple[StorageImport, ...] = ()
    graph: tuple[GraphImport, ...] = ()
    counters: tuple[CounterImport, ...] = ()
    rebuild: tuple[str, ...]

    # ....................... #

    @property
    def total_imported(self) -> int:
        return sum(doc.imported for doc in self.documents)

    @property
    def total_blobs(self) -> int:
        return sum(route.uploaded for route in self.storage)

    @property
    def total_vertices(self) -> int:
        return sum(module.vertices for module in self.graph)

    @property
    def total_edges(self) -> int:
        return sum(module.edges for module in self.graph)

    @property
    def total_counters(self) -> int:
        return sum(spec.restored for spec in self.counters)
