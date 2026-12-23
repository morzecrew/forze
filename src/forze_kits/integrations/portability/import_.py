"""``ArchiveImporter`` — replay a portable archive into a wired target runtime."""

from __future__ import annotations

import base64
import binascii
import json
import os
import re
import stat
from collections import Counter
from collections.abc import AsyncIterator, Sequence
from datetime import timedelta
from pathlib import Path
from typing import Any, Literal, cast, final
from uuid import UUID

import attrs
from pydantic import ValidationError

from forze.application.contracts.counter import CounterSpec
from forze.application.contracts.crypto import CryptoPolicy, CryptoPurpose, CryptoScope
from forze.application.contracts.crypto.signing import Keyset, Signature
from forze.application.contracts.document import DocumentSpec, KeyedCreate
from forze.application.contracts.graph import GraphModuleSpec
from forze.application.contracts.inventory import FrozenSpecRegistry, SpecPlane
from forze.application.contracts.storage import StorageSpec
from forze.application.execution import ExecutionRuntime
from forze.application.execution.context import ExecutionContext
from forze.application.integrations.crypto.signing import SignatureVerifier
from forze.base.crypto import (
    DEFAULT_CHUNK_SIZE,
    DEFAULT_MAX_CHUNK_SIZE,
    MAX_CHUNK_SIZE,
    SUITE_CATALOGUE,
    SuiteId,
    v1_suite,
)
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import utcnow
from forze.base.serialization import default_model_codec
from forze_kits.integrations._logger import logger

from ._core import (
    DEFAULT_BATCH,
    OnConflict,
    ScopeSection,
    counter_reset_args,
    ingest_documents,
    keyed_create,
    require_registry,
    section_binding,
    section_label,
)
from ._crypt import ArchiveCipher, ArchiveSealer
from ._graph import edge_create_from_row, edge_file, node_file
from .format import (
    Compression,
    archive_path,
    archive_rejected,
    assert_archive_root,
    data_suffix,
    file_sha256,
    open_nofollow,
    read_blob,
    read_rows,
    strict_archive_file,
    validate_relative_path,
    verify_file,
    verify_strict_file,
    walk_archive_files,
)
from .manifest import (
    FORMAT_VERSION,
    FORMAT_VERSION_SIGNED,
    MANIFEST_SIGNING_DOMAIN,
    ArchiveFile,
    Manifest,
    SignedArchiveFile,
    SignedManifest,
    is_sha384_digest,
    parse_signature_file,
    strict_json_loads,
)
from .planes import ExportPlan, plan_export
from .report import (
    ArchiveVerification,
    Authenticity,
    CounterImport,
    DocumentImport,
    GraphImport,
    ImportReport,
    SignerIdentity,
    StorageImport,
    VerificationFailure,
)

# ----------------------- #

_DOCUMENTS_PREFIX = "documents/"
_BLOBS_PREFIX = "blobs/"
_GRAPH_PREFIX = "graph/"
_COUNTERS_PREFIX = "counters/"
_SHA256_HEX = re.compile(r"[0-9a-f]{64}")
_OBJECT_LIST_ROWS = frozenset({"sha256", "size", "sha384"})
_FUTURE_SKEW = timedelta(minutes=5)


# ....................... #


@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class ArchiveTrust:
    """What an importer trusts, whether it accepts legacy archives, and how old is too old."""

    keyset: Keyset
    """The deployment's current keyset, provisioned out of band."""

    pinned: Keyset | None = None
    """An older keyset pinned for one restore; never selected by the archive."""

    allow_legacy_unsigned: bool = False
    """Whether a format-2 archive is accepted at all (off by default)."""

    max_age: timedelta | None = None
    """The oldest ``created_at`` accepted, when set."""

    def __attrs_post_init__(self) -> None:
        if self.pinned is None:
            return

        if self.pinned.trust_domain != self.keyset.trust_domain:
            raise exc.configuration(
                "ArchiveTrust pinned keyset belongs to another trust domain than its keyset."
            )

        if self.pinned.epoch > self.keyset.epoch:
            raise exc.configuration(
                "ArchiveTrust pinned keyset has an epoch above its current keyset."
            )


@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class ArchiveBounds:
    """Format-3 importer bounds, checked before reading (row 16: configuration until settled)."""

    max_manifest_bytes: int = 16 * 1024 * 1024
    max_signature_bytes: int = 256 * 1024
    max_files: int = 100_000
    max_object_list_bytes: int = 16 * 1024 * 1024
    max_index_row_bytes: int = 4 * 1024 * 1024
    max_signature_count: int = 16
    max_string_bytes: int = 1024 * 1024

    def __attrs_post_init__(self) -> None:
        for name in (
            "max_manifest_bytes",
            "max_signature_bytes",
            "max_files",
            "max_object_list_bytes",
            "max_index_row_bytes",
            "max_signature_count",
            "max_string_bytes",
        ):
            if getattr(self, name) < 1:
                raise exc.configuration(f"ArchiveBounds {name} must be positive.")


@attrs.frozen(kw_only=True)
class _LoadedArchive:
    manifest: Manifest | SignedManifest
    signed: bool
    authenticity: Authenticity
    export_id: UUID | None
    signed_by: tuple[SignerIdentity, ...]


# ....................... #


@attrs.frozen(kw_only=True)
class ArchiveImporter:
    """Replay an archive into a target — the configurable, scope-free core.

    Like :class:`~forze_kits.integrations.portability.ArchiveExporter`, it takes only what it uses
    — an already-scoped :class:`ExecutionContext` and the target's :class:`FrozenSpecRegistry` —
    and does not own the runtime or open a scope. Fail-closed on arrival: format version, registry
    fingerprint, the tenant confirmation, every file checksum, **and** the archive's completeness
    against both the manifest and the target's own export plan are checked before a single row is
    decoded — a corrupt, tampered-with, or incompatible archive is one clear refusal, never a
    scatter of half-written rows.
    """

    on_conflict: OnConflict = "skip"
    batch_size: int = DEFAULT_BATCH

    tenant: UUID | None = None
    """The tenant a **per-tenant** archive is being restored into — required for one, refused for
    a full-system archive. The manifest is plaintext and unauthenticated, so the tenant it names is
    a *claim*: binding it directly would let a one-field edit land the whole payload in another
    tenant's partition with every checksum passing. This parameter is the out-of-band confirmation
    — import refuses when it is absent or disagrees with the manifest — and it (not the manifest)
    is what the import binds. For a **sealed** archive it is also what the frames authenticate
    against: their AAD binds the exporting tenant, so a re-homed sealed payload fails decryption
    rather than landing somewhere else."""

    sealer: ArchiveSealer | None = None
    """Unwrap a sealed archive's data key (RFC §9). Required to read an encrypted archive — one whose
    manifest carries an ``encryption`` record — and import **fails closed** without it: an encrypted
    archive is unreadable, and reading it must never fall through to raw ciphertext. Its KMS must
    resolve the manifest's ``key_id``; the wrapping KEK never has to leave that KMS. Passing one also
    requires the archive to be sealed: a manifest with no ``encryption`` record is refused, so
    import a plaintext archive with no sealer. The importer needs no ``key_ref`` — the archive names
    its own KEK."""

    expect_tenants: Sequence[UUID] | Literal["untenanted"] | None = None
    """The tenant set a **full-system** archive must declare — the out-of-band anchor for the
    same reason :attr:`tenant` exists on per-tenant archives. The manifest's section list is a
    plaintext claim: deleting one tenant's entry AND its ``tenants/<uuid>/`` files leaves every
    checksum and completeness sweep passing (the section simply vanishes), and the import reports
    success minus a tenant. Pass the set the target expects (from the source's tenant registry —
    the same list the export's ``FullScope`` was built from), or ``"untenanted"`` for a deployment
    declared tenant-free; import refuses any mismatch, missing and extra alike. ``None`` skips
    the cross-check; refused for a per-tenant archive (its anchor is :attr:`tenant`)."""

    max_chunk_size: int = DEFAULT_MAX_CHUNK_SIZE
    """The largest chunk size a sealed archive's manifest may record (64 MiB by default):
    import holds up to one chunk per frame, and refuses a larger one before decrypting anything.
    :class:`ArchiveSealer` writes at most the default. Raise it only to import an archive sealed
    with a larger ``chunk_size``."""

    trust: ArchiveTrust | None = None
    """Authenticity settings for a signed archive (RFC 0113 §5.7). Without trust, a format-3
    archive imports as ``unverified`` and a format-2 one as ``legacy_unsigned``."""

    policy: CryptoPolicy | None = None
    """Optional crypto policy: signed-archive and encryption-suite requirements are enforced."""

    bounds: ArchiveBounds = attrs.field(factory=ArchiveBounds)
    """Format-3 bounds, checked before reading."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not 1 <= self.max_chunk_size <= MAX_CHUNK_SIZE:
            raise exc.configuration(
                f"ArchiveImporter max_chunk_size must be in [1, {MAX_CHUNK_SIZE}], "
                f"got {self.max_chunk_size}",
                code="core.crypto.chunked_bad_chunk_size",
            )

    # ....................... #

    async def __call__(
        self,
        ctx: ExecutionContext,
        registry: FrozenSpecRegistry,
        src: Path,
    ) -> ImportReport:
        """Import the archive at *src* into the target *ctx* resolves against.

        Format 2 keeps its exact behavior. Format 3 verifies bounds, authenticity, strict parsing,
        claims, anchors, paths, every file and blob digest, the encryption suite and the storage
        indexes — in that order, with no DEK unwrapped before every byte has verified and no write
        reaching the target until all of it passed (RFC 0113 §5.6).
        """

        loaded = await self._load_archive(src)
        manifest = loaded.manifest
        signed = loaded.signed

        _assert_compatible(
            manifest, registry, expected_version=FORMAT_VERSION_SIGNED if signed else FORMAT_VERSION
        )
        _assert_scope_confirmed(manifest, self.tenant)
        _assert_tenants_expected(manifest, self.expect_tenants)
        sections = _manifest_sections(manifest, self.tenant)
        plan = plan_export(registry, exclude_identity=not manifest.identity_included)

        object_lists: dict[tuple[str, str], dict[str, tuple[int, str]]] = {}
        v3_files: dict[str, SignedArchiveFile] = {}

        if signed:
            manifest = cast(SignedManifest, manifest)
            _assert_plan_coverage(manifest, plan, sections)
            _assert_v3_paths(src, manifest, sections)
            object_lists, _blob_count = _verify_v3_bytes(src, manifest, self.bounds)
            _assert_no_unlisted_v3(src, manifest, object_lists)
            cipher = await self._prepare_cipher_v3(manifest)
            await _check_v3_indexes(src, manifest, sections, cipher, object_lists, self.bounds)
            v3_files = {entry.path: entry for entry in manifest.files}
        else:
            manifest = cast(Manifest, manifest)
            _verify_files(src, manifest)
            _assert_archive_complete(src, manifest, plan, sections)
            cipher = await self._prepare_cipher(manifest)

        logger.info(
            "Importing archive",
            files=len(manifest.files),
            sections=len(sections),
            fingerprint=manifest.registry_fingerprint[:16],
            on_conflict=self.on_conflict,
            encrypted=cipher is not None,
            authenticity=loaded.authenticity,
        )

        docs: list[DocumentImport] = []
        blobs: list[StorageImport] = []
        counters: list[CounterImport] = []
        graphs: list[GraphImport] = []

        for section, section_files in sections:
            graph_files: list[ArchiveFile | SignedArchiveFile] = []

            # A tenant section restores under its bound tenant, so rows land in the right
            # partition on a tenant-aware backend (a tenant-agnostic target ignores the bind).
            with section_binding(ctx, section):
                for archive_file in section_files:
                    inner = archive_file.path.removeprefix(section.prefix)

                    if signed:
                        strict_entry = v3_files[archive_file.path]
                        verify_strict_file(
                            src,
                            archive_file.path,
                            expected_size=strict_entry.size,
                            expected_digest=strict_entry.digest,
                            check="digest",
                        )

                    if inner.startswith(_DOCUMENTS_PREFIX):
                        docs.append(
                            await self._import_document(
                                ctx,
                                src,
                                archive_file,
                                registry,
                                manifest.compression,
                                cipher,
                                section,
                            )
                        )

                    elif inner.startswith(_BLOBS_PREFIX):
                        route = Path(archive_file.path).parent.name
                        blobs.append(
                            await self._import_storage(
                                ctx,
                                src,
                                archive_file,
                                registry,
                                manifest.compression,
                                cipher,
                                section,
                                v3_objects=(
                                    object_lists.get((section.prefix, route)) if signed else None
                                ),
                            )
                        )

                    elif inner.startswith(_COUNTERS_PREFIX):
                        counters.append(
                            await self._import_counter(
                                ctx,
                                src,
                                archive_file,
                                registry,
                                manifest.compression,
                                cipher,
                                section,
                            )
                        )

                    elif inner.startswith(_GRAPH_PREFIX):
                        # Deferred: a graph is restored vertices-before-edges, which needs the
                        # whole module's files grouped rather than replayed in manifest order.
                        graph_files.append(archive_file)

                graphs.extend(
                    await self._import_graph(
                        ctx, src, graph_files, registry, manifest.compression, cipher, section
                    )
                )

        logger.info(
            "Import complete",
            imported=sum(o.imported for o in docs),
            blobs=sum(b.uploaded for b in blobs),
            graph=sum(g.vertices + g.edges for g in graphs),
            counters=sum(c.restored for c in counters),
            authenticity=loaded.authenticity,
        )

        return ImportReport(
            documents=tuple(docs),
            storage=tuple(blobs),
            graph=tuple(graphs),
            counters=tuple(counters),
            rebuild=tuple(manifest.rebuild),
            authenticity=loaded.authenticity,
            export_id=loaded.export_id,
            signed_by=loaded.signed_by,
        )

    # ....................... #

    async def _load_archive(self, src: Path) -> _LoadedArchive:
        """Detect the format from ``manifest.sig``, enforce bounds/authenticity, parse strictly."""

        requires_signed = self.policy is not None and _requires_signed_archives(self.policy)

        if requires_signed and self.trust is None:
            raise exc.validation(
                "Crypto policy requires signed archives; import needs ArchiveTrust.",
                code="core.crypto.policy_denied",
            )

        sig_path = src / "manifest.sig"
        manifest_path = src / "manifest.json"

        if _file_exists(sig_path):
            assert_archive_root(src)
            raw_manifest = _read_bounded_regular(
                manifest_path,
                self.bounds.max_manifest_bytes,
                "manifest.json",
                check="bounds",
            )
            raw_signature = _read_bounded_regular(
                sig_path,
                self.bounds.max_signature_bytes,
                "manifest.sig",
                check="bounds",
            )

            try:
                signatures = parse_signature_file(
                    raw_signature, max_signatures=self.bounds.max_signature_count
                )
            except ValueError as error:
                raise archive_rejected(
                    str(error), check="signature_file", path="manifest.sig"
                ) from error

            verified = False

            if self.trust is not None:
                await _verify_signature_set(raw_manifest, signatures, self.trust)
                verified = True

            manifest = _parse_signed_manifest(raw_manifest, self.bounds)

            if self.trust is not None:
                _check_v3_claims(manifest, self.trust)

            return _LoadedArchive(
                manifest=manifest,
                signed=True,
                authenticity="verified" if verified else "unverified",
                export_id=manifest.export_id,
                signed_by=tuple(
                    SignerIdentity(
                        suite=signature.suite,
                        provider=signature.provider,
                        key_id=signature.key_id,
                        key_version=signature.key_version,
                    )
                    for signature in signatures
                ),
            )

        legacy_path = archive_path(src, "manifest.json")

        if not legacy_path.exists():
            raise exc.precondition(
                f"No manifest.json in {src} — not a Forze archive, or an export that never "
                f"finished (the manifest is written last, so its absence means the archive is "
                f"incomplete)."
            )

        raw_text = legacy_path.read_text()

        try:
            probe = json.loads(raw_text)
        except ValueError:
            probe = None

        if isinstance(probe, dict) and probe.get("format_version") == FORMAT_VERSION_SIGNED:
            raise exc.precondition(
                "Format 3 manifest has no manifest.sig — the archive's signature is missing.",
                code="archive_signature_missing",
                details={"check": "authenticity", "path": "manifest.sig"},
            )

        manifest_v2 = Manifest.model_validate_json(raw_text)

        if requires_signed:
            raise exc.validation(
                "Crypto policy requires signed archives; this archive is unsigned.",
                code="core.crypto.policy_denied",
            )

        if self.trust is not None and not self.trust.allow_legacy_unsigned:
            raise exc.precondition(
                "Archive is unsigned (format 2); trust settings refuse it unless "
                "allow_legacy_unsigned=True.",
                code="archive_unsigned_refused",
                details={"check": "authenticity", "path": "manifest.json"},
            )

        return _LoadedArchive(
            manifest=manifest_v2,
            signed=False,
            authenticity="legacy_unsigned",
            export_id=None,
            signed_by=(),
        )

    # ....................... #

    async def _prepare_cipher(self, manifest: Manifest) -> ArchiveCipher | None:
        """Unwrap the per-archive data key, or ``None`` for a plaintext archive — fail-closed.

        An encrypted archive (its manifest carries an ``encryption`` record) is unreadable without
        its KEK, so import **refuses** rather than falls through to raw ciphertext when no sealer is
        provided. The converse holds too: a sealer says the archive is expected sealed, so a
        manifest with no ``encryption`` record is refused rather than read as plaintext. One KMS
        call unwraps the data key the whole archive was sealed under; the AEAD the sealer carries
        must be the one the archive names, or the refusal is up front rather than an opaque
        authentication failure on the first frame.
        """

        enc = manifest.encryption

        if enc is None:
            if self.sealer is not None:
                raise exc.precondition(
                    "Archive is not sealed (its manifest carries no encryption record), but a "
                    "sealer was provided, so a sealed archive was expected. Import a plaintext "
                    "archive with no sealer."
                )

            return None

        if self.sealer is None:
            raise exc.precondition(
                "Archive is encrypted (its manifest carries an encryption record) but no sealer was "
                "provided to unwrap its data key. Pass ArchiveImporter(sealer=...) with a KMS that "
                f"resolves key {enc.key_id!r}."
            )

        if enc.algorithm != self.sealer.aead.algorithm:
            raise exc.precondition(
                f"Archive was sealed with {enc.algorithm!r}, but the provided sealer uses "
                f"{self.sealer.aead.algorithm!r}. Import needs the AEAD the archive was written with."
            )

        if self.policy is not None:
            suite = v1_suite(enc.algorithm, chunked=True).id

            if not self.policy.permits("read", suite):
                raise exc.validation("Crypto suite not permitted", code="core.crypto.policy_denied")

        if not 1 <= enc.chunk_size <= self.max_chunk_size:
            raise exc.validation(
                f"Archive chunk size must be in [1, {self.max_chunk_size}], got {enc.chunk_size}. "
                "Raise ArchiveImporter(max_chunk_size=...) to import an archive sealed with a "
                "larger chunk.",
                code="core.crypto.chunked_bad_chunk_size",
            )

        dek = await self.sealer.unwrap(
            wrapped=base64.b64decode(enc.wrapped_dek),
            key_id=enc.key_id,
            key_version=enc.key_version,
        )

        # Frames are bounded by the chunk size the archive was written with, not this sealer's.
        return ArchiveCipher(dek=dek, aead=self.sealer.aead, chunk_size=enc.chunk_size)

    # ....................... #

    async def _prepare_cipher_v3(self, manifest: SignedManifest) -> ArchiveCipher | None:
        """Format-3 encryption: absence, suite policy and suite match before any unwrap."""

        enc = manifest.encryption

        if enc is None:
            if self.sealer is not None:
                raise archive_rejected(
                    "Archive has no encryption record, but a sealer was provided, so a sealed "
                    "archive was expected.",
                    check="encryption_record",
                    path="manifest.json",
                )

            return None

        if self.sealer is None:
            raise archive_rejected(
                "Archive is encrypted but no sealer was provided to unwrap its data key.",
                check="encryption_record",
                path="manifest.json",
            )

        descriptor = SUITE_CATALOGUE.get(SuiteId(enc.suite))

        if (
            descriptor is None
            or descriptor.encoding != "fzec1"
            or descriptor.purpose != CryptoPurpose.AEAD_STORAGE
        ):
            raise archive_rejected(
                "Encryption record names a suite that is not a catalogued chunked AEAD.",
                check="encryption_suite",
                path="manifest.json",
            )

        if self.policy is not None and not self.policy.permits("read", enc.suite):
            raise exc.validation("Crypto suite not permitted", code="core.crypto.policy_denied")

        expected_suite = v1_suite(self.sealer.aead.algorithm, chunked=True).id

        if enc.suite != expected_suite:
            raise archive_rejected(
                f"Archive was sealed with suite {enc.suite!r}, but the provided sealer uses "
                f"{self.sealer.aead.algorithm!r}. Import needs the AEAD the archive was written "
                f"with.",
                check="encryption_suite",
                path="manifest.json",
            )

        if not 1 <= enc.chunk_size <= self.max_chunk_size:
            raise exc.validation(
                f"Archive chunk size must be in [1, {self.max_chunk_size}], got {enc.chunk_size}. "
                "Raise ArchiveImporter(max_chunk_size=...) to import an archive sealed with a "
                "larger chunk.",
                code="core.crypto.chunked_bad_chunk_size",
            )

        try:
            wrapped = base64.b64decode(enc.wrapped_dek, validate=True)
        except (binascii.Error, ValueError) as error:
            raise archive_rejected(
                "Encryption record's wrapped DEK is not valid base64.",
                check="encryption_record",
                path="manifest.json",
            ) from error

        dek = await self.sealer.unwrap(
            wrapped=wrapped, key_id=enc.key_id, key_version=enc.key_version
        )

        return ArchiveCipher(dek=dek, aead=self.sealer.aead, chunk_size=enc.chunk_size)

    # ....................... #

    async def _import_document(
        self,
        ctx: ExecutionContext,
        src: Path,
        archive_file: ArchiveFile | SignedArchiveFile,
        registry: FrozenSpecRegistry,
        compression: Compression,
        cipher: ArchiveCipher | None,
        section: ScopeSection,
    ) -> DocumentImport:
        """Replay one ``documents/<name>`` data file into its spec's command port."""

        name = Path(archive_file.path).name.removesuffix(data_suffix(compression))
        entry = registry.find(SpecPlane.DOCUMENT, name)

        if entry is None:
            # The fingerprint gate makes this unreachable for a well-formed archive; guard anyway,
            # because decoding rows against a spec the target does not have is silent corruption.
            raise exc.precondition(
                f"Archive carries document {name!r}, which this runtime does not bind. It cannot "
                f"be imported here."
            )

        # The DOCUMENT plane admits only ``DocumentSpec`` (the inventory maps the type to the
        # plane), and the entry was just found — narrow without re-checking, as ``export`` and
        # ``quiesce`` do with their planes.
        spec = cast("DocumentSpec[Any, Any, Any, Any]", entry.spec)

        if spec.write is None:
            raise exc.precondition(
                f"Archive carries document {name!r}, which this runtime binds read-only. It "
                f"cannot be imported here."
            )

        create_codec = default_model_codec(spec.write["create_cmd"])

        async def keyed_creates() -> AsyncIterator[KeyedCreate[Any]]:
            async for row in read_rows(
                archive_path(src, archive_file.path),
                compression=compression,
                cipher=cipher,
                base_aad=section.file_aad(archive_file.path),
            ):
                yield keyed_create(row, create_codec)

        return await ingest_documents(
            query=ctx.document.query(spec),
            command=ctx.document.command(spec),
            name=section_label(section, name),
            rows=keyed_creates(),
            on_conflict=self.on_conflict,
            batch_size=self.batch_size,
        )

    # ....................... #

    async def _import_storage(
        self,
        ctx: ExecutionContext,
        src: Path,
        index_file: ArchiveFile | SignedArchiveFile,
        registry: FrozenSpecRegistry,
        compression: Compression,
        cipher: ArchiveCipher | None,
        section: ScopeSection,
        *,
        v3_objects: dict[str, tuple[int, str]] | None = None,
    ) -> StorageImport:
        """Replay one ``blobs/<route>/index`` file — each blob back to its archived key.

        ``overwrite_stream`` is the only write that takes a caller-supplied key, so the object
        lands under the *same* key it left with — which is what keeps a document field that
        references a blob (``avatar_key``) pointing at something real after import. On an
        encrypting target route the bytes re-seal under the target's keys as they are written (the
        same KEK escape documents get). Each blob's bytes are verified against the sha256 the
        index recorded before a single one is uploaded under an intact-looking key.
        """

        route = Path(index_file.path).parent.name  # .../blobs/<route>/index.jsonl.gz -> <route>
        entry = registry.find(SpecPlane.STORAGE, route)

        if entry is None:
            raise exc.precondition(
                f"Archive carries blobs for route {route!r}, which this runtime does not bind. It "
                f"cannot be imported here."
            )

        spec = cast("StorageSpec", entry.spec)
        command = ctx.storage.command(spec)
        objects = f"{section.prefix}blobs/{route}/objects/"

        uploaded = 0

        async for row in read_rows(
            archive_path(src, index_file.path),
            compression=compression,
            cipher=cipher,
            base_aad=section.file_aad(index_file.path),
        ):
            key = str(row["key"])
            sha256 = str(row["sha256"])

            if _SHA256_HEX.fullmatch(sha256) is None:
                # The object's file name is its digest, so anything else names no object.
                raise exc.precondition(
                    f"Archive blob index {index_file.path!r} names an object by {sha256[:16]!r}, "
                    "which is not a SHA-256 digest."
                )

            if v3_objects is not None:
                listed = v3_objects.get(sha256)

                if listed is None:
                    raise archive_rejected(
                        "Index row names an object outside its route's object list.",
                        check="index",
                        path=index_file.path,
                    )

                if int(row["size"]) != listed[0]:
                    raise archive_rejected(
                        "Index row's size disagrees with its route's object list.",
                        check="index",
                        path=index_file.path,
                    )

                verify_strict_file(
                    src,
                    objects + sha256,
                    expected_size=listed[0],
                    expected_digest=listed[1],
                    check="blob_digest",
                )

            chunks = read_blob(
                archive_path(src, objects + sha256),
                expected_sha256=sha256,
                chunk_size=DEFAULT_CHUNK_SIZE,
                cipher=cipher,
                base_aad=section.blob_aad(route, key),
            )
            await command.overwrite_stream(
                key,
                chunks,
                content_type=row.get("content_type"),
                tags=cast("dict[str, str]", row.get("tags") or {}),
            )
            uploaded += 1

        return StorageImport(name=section_label(section, route), uploaded=uploaded)

    # ....................... #

    async def _import_counter(
        self,
        ctx: ExecutionContext,
        src: Path,
        archive_file: ArchiveFile | SignedArchiveFile,
        registry: FrozenSpecRegistry,
        compression: Compression,
        cipher: ArchiveCipher | None,
        section: ScopeSection,
    ) -> CounterImport:
        """Replay one ``counters/<name>`` file — each partition ``reset`` to its archived value.

        ``reset`` sets an absolute value, so it is idempotent and ``on_conflict`` does not gate the
        counter plane (as with blobs and graph). Restoring the counters is exactly what stops a
        migration from reissuing sequence numbers the source has already handed out.
        """

        name = Path(archive_file.path).name.removesuffix(data_suffix(compression))
        entry = registry.find(SpecPlane.COUNTER, name)

        if entry is None:
            raise exc.precondition(
                f"Archive carries counter {name!r}, which this runtime does not bind. It cannot be "
                f"imported here."
            )

        spec = cast("CounterSpec", entry.spec)
        port = ctx.counter(spec)

        restored = 0
        async for row in read_rows(
            archive_path(src, archive_file.path),
            compression=compression,
            cipher=cipher,
            base_aad=section.file_aad(archive_file.path),
        ):
            value, suffix = counter_reset_args(row)
            await port.reset(value, suffix=suffix)
            restored += 1

        return CounterImport(name=section_label(section, name), restored=restored)

    # ....................... #

    async def _import_graph(
        self,
        ctx: ExecutionContext,
        src: Path,
        files: list[ArchiveFile | SignedArchiveFile],
        registry: FrozenSpecRegistry,
        compression: Compression,
        cipher: ArchiveCipher | None,
        section: ScopeSection,
    ) -> list[GraphImport]:
        """Replay one section's graph files, grouped by module and ordered vertices-before-edges.

        An edge references its endpoint vertices, so a module's node kinds must all land before any
        of its edge kinds — which is why graph files are collected up front and grouped here rather
        than replayed in manifest order like documents and blobs.
        """

        modules: dict[
            str, tuple[list[ArchiveFile | SignedArchiveFile], list[ArchiveFile | SignedArchiveFile]]
        ] = {}

        for archive_file in files:
            # <section>graph / <module> / nodes|edges / <kind><suffix>
            parts = Path(archive_file.path.removeprefix(section.prefix)).parts
            module = parts[1]
            node_files, edge_files = modules.setdefault(module, ([], []))
            (node_files if parts[2] == "nodes" else edge_files).append(archive_file)

        return [
            await self._import_graph_module(
                ctx, src, module, nodes, edges, registry, compression, cipher, section
            )
            for module, (nodes, edges) in modules.items()
        ]

    # ....................... #

    async def _import_graph_module(
        self,
        ctx: ExecutionContext,
        src: Path,
        module: str,
        node_files: list[ArchiveFile | SignedArchiveFile],
        edge_files: list[ArchiveFile | SignedArchiveFile],
        registry: FrozenSpecRegistry,
        compression: Compression,
        cipher: ArchiveCipher | None,
        section: ScopeSection,
    ) -> GraphImport:
        """Restore one graph module: every vertex kind, then every edge kind.

        A vertex decodes through its kind's declared create model (its key field rides along, so the
        vertex re-creates itself); an edge is rebuilt from its endpoints plus its properties into the
        permissive command the adapter reads. Both ``ensure`` verbs are idempotent, so a re-run
        converges — ``on_conflict`` does not gate the graph plane (as with blobs).
        """

        entry = registry.find(SpecPlane.GRAPH, module)

        if entry is None:
            raise exc.precondition(
                f"Archive carries graph {module!r}, which this runtime does not bind. It cannot be "
                f"imported here."
            )

        spec = cast("GraphModuleSpec", entry.spec)
        command = ctx.graph.command(spec)

        vertices = 0
        for archive_file in node_files:
            kind = Path(archive_file.path).name.removesuffix(data_suffix(compression))
            node = spec.graph_node_by_kind(kind)

            if node is None or node.create is None:
                # Unreachable for a well-formed archive (the fingerprint gate + the export's refusal
                # of a read-only node kind); guard anyway, because decoding onto a kind the target
                # cannot create is silent corruption.
                raise exc.precondition(
                    f"Archive carries graph vertex {module}.{kind!r}, which this runtime cannot "
                    f"create. It cannot be imported here."
                )

            create_codec = default_model_codec(node.create)

            async for row in read_rows(
                archive_path(src, archive_file.path),
                compression=compression,
                cipher=cipher,
                base_aad=section.file_aad(archive_file.path),
            ):
                await command.ensure_vertex(
                    kind, create_codec.decode_mapping(row), return_new=False
                )
                vertices += 1

        edges = 0
        for archive_file in edge_files:
            kind = Path(archive_file.path).name.removesuffix(data_suffix(compression))

            async for row in read_rows(
                archive_path(src, archive_file.path),
                compression=compression,
                cipher=cipher,
                base_aad=section.file_aad(archive_file.path),
            ):
                await command.ensure_edge(kind, edge_create_from_row(row), return_new=False)
                edges += 1

        return GraphImport(name=section_label(section, module), vertices=vertices, edges=edges)


# ....................... #


async def import_archive(
    runtime: ExecutionRuntime,
    src: Path,
    *,
    on_conflict: OnConflict = "skip",
    tenant: UUID | None = None,
    sealer: ArchiveSealer | None = None,
    expect_tenants: Sequence[UUID] | Literal["untenanted"] | None = None,
    trust: ArchiveTrust | None = None,
    policy: CryptoPolicy | None = None,
    bounds: ArchiveBounds | None = None,
) -> ImportReport:
    """Convenience over :class:`ArchiveImporter`: pull the registry and the active context off
    *runtime* and import.

    A thin adapter, mirroring ``quiesce(runtime)``: it reads the target's own inventory
    (`runtime.spec_registry`, refusing to run without one) and the context of the **already-open
    scope**. Call it inside ``async with runtime.scope():``. For finer control, use
    :class:`ArchiveImporter` directly.

    A **per-tenant** archive requires *tenant* — the out-of-band confirmation of whose partition
    the payload lands in; the manifest names a tenant but is plaintext and unauthenticated, so it
    is cross-checked, never trusted. *expect_tenants* is the same confirmation for a
    **full-system** archive's section list (a deleted section otherwise vanishes with every
    archive-internal check passing). Pass a *sealer* to read an encrypted archive (RFC §9);
    import fails closed without one when the manifest says the archive is sealed, and refuses an
    unsealed archive when one is passed.
    """

    registry = require_registry(runtime)

    importer = ArchiveImporter(
        on_conflict=on_conflict,
        tenant=tenant,
        sealer=sealer,
        expect_tenants=expect_tenants,
        trust=trust,
        policy=policy,
    )

    if bounds is not None:
        importer = attrs.evolve(importer, bounds=bounds)

    return await importer(runtime.get_context(), registry, src)


# ....................... #


def _assert_compatible(
    manifest: Manifest | SignedManifest,
    registry: FrozenSpecRegistry,
    *,
    expected_version: str = FORMAT_VERSION,
) -> None:
    """Refuse an archive this runtime cannot faithfully import — before any row is read."""

    if manifest.format_version != expected_version:
        raise exc.precondition(
            f"Archive format version {manifest.format_version!r} is not readable by this version "
            f"(expected {expected_version!r})."
        )

    target = registry.fingerprint()

    if manifest.registry_fingerprint != target:
        raise exc.precondition(
            "Archive was exported from an application whose spec shapes differ from this target "
            f"(archive {manifest.registry_fingerprint[:16]}…, target {target[:16]}…). Import "
            f"requires fingerprint-compatible specs; cross-version transforms are out of scope."
        )


# ....................... #


def _assert_scope_confirmed(manifest: Manifest | SignedManifest, tenant: UUID | None) -> None:
    """Require the caller to confirm a per-tenant archive's target tenant out of band.

    The manifest is plaintext: one edited field would otherwise re-home the whole payload into
    another tenant's partition with every checksum passing and (for a sealed archive) the DEK
    still unwrapping. The confirmation is what import *binds*; the manifest is only cross-checked
    against it.
    """

    if manifest.scope.kind == "tenant":
        if manifest.scope.tenant_id is None:
            raise exc.precondition(
                "Archive manifest declares a tenant scope but names no tenant — it is malformed."
            )

        if tenant is None:
            raise exc.precondition(
                f"Archive is a per-tenant export (manifest names tenant "
                f"{manifest.scope.tenant_id}). Pass tenant=… to confirm the partition it restores "
                f"into — the manifest is plaintext and unauthenticated, so it cannot be the sole "
                f"authority on where this payload lands."
            )

        if tenant != manifest.scope.tenant_id:
            raise exc.precondition(
                f"Archive was exported for tenant {manifest.scope.tenant_id}, but the import was "
                f"confirmed for tenant {tenant}. Re-homing an archive into a different tenant is "
                f"refused — re-export for the intended tenant instead."
            )

        return

    if tenant is not None:
        raise exc.precondition(
            "Archive is a full-system export; tenant= confirms per-tenant archives only. Its "
            "tenant sections restore into the tenants recorded in their own paths."
        )


# ....................... #


def _assert_tenants_expected(
    manifest: Manifest | SignedManifest,
    expected: Sequence[UUID] | Literal["untenanted"] | None,
) -> None:
    """Cross-check a full-system archive's declared tenant sections against the caller's anchor.

    Every archive-internal check is scoped to the sections the manifest itself declares —
    a tenant deleted from ``scope.tenants`` *and* from ``tenants/<uuid>/`` leaves checksums,
    coverage, and the unlisted-file sweep all passing, and the import reports success with a
    tenant silently gone. Only a set the target holds independently can catch that.
    """

    if expected is None:
        return

    if manifest.scope.kind == "tenant":
        raise exc.precondition(
            "expect_tenants= anchors a full-system archive's tenant sections; this archive is "
            "a per-tenant export — its out-of-band confirmation is tenant=…"
        )

    declared = manifest.scope.tenants

    if expected == "untenanted":
        if declared is not None:
            raise exc.precondition(
                f"Archive declares {len(declared)} tenant section(s), but the import expected an "
                f"untenanted deployment. A tenant section this target does not know cannot be "
                f"silently restored."
            )

        return

    _assert_tenant_sets_match(declared=declared, expected=expected)


def _assert_tenant_sets_match(
    *,
    declared: Sequence[UUID] | None,
    expected: Sequence[UUID],
) -> None:
    """Refuse when the archive's declared tenant sections differ from the expected set."""

    declared_set = set(declared or ())
    expected_set = set(expected)
    missing = sorted(str(t) for t in expected_set - declared_set)
    extra = sorted(str(t) for t in declared_set - expected_set)

    if declared is not None and not missing and not extra:
        return

    raise exc.precondition(
        "Archive tenant sections do not match the expected tenant set"
        + (f"; missing from the archive: {missing}" if missing else "")
        + (f"; not expected by the target: {extra}" if extra else "")
        + (
            "; the archive declares no tenant sections at all (untenanted layout)"
            if declared is None
            else ""
        )
        + ". The manifest's section list is a plaintext claim — a deleted section leaves "
        "every archive-internal check passing — so the import refuses whenever it "
        "disagrees with the set the target expects."
    )


# ....................... #


def _manifest_sections(
    manifest: Manifest | SignedManifest, tenant: UUID | None
) -> list[tuple[ScopeSection, list[ArchiveFile | SignedArchiveFile]]]:
    """The scope sections this archive was written in, each with its manifest files.

    Mirrors the export's ``scope_sections`` exactly — same prefixes, same AAD scheme — so a
    sealed frame written under a section decrypts only under the same section on import. A file
    that belongs to no section is refused: an unattributable file is tampering or corruption,
    never something to import "somewhere".
    """

    if manifest.scope.kind == "tenant":
        # _assert_scope_confirmed has already required and cross-checked the confirmation;
        # the section binds the CONFIRMED tenant, so the manifest never picks the partition.
        sections = [ScopeSection(tenant_id=tenant, prefix="", aad_prefix=f"tenant:{tenant}|")]

    elif manifest.scope.tenants is None:
        sections = [ScopeSection(tenant_id=None, prefix="", aad_prefix="")]

    else:
        # Export dedupes the scope's tenants, but the manifest is unauthenticated input:
        # a duplicated entry would mint two sections on one prefix that both resolve the
        # same files — replaying the partition twice (and aborting mid-run under
        # on_conflict="fail" after the first pass already changed the target).
        if len(set(manifest.scope.tenants)) != len(manifest.scope.tenants):
            raise exc.precondition(
                "Archive manifest declares duplicate tenant sections — refusing to replay "
                "the same partition more than once."
            )

        sections = [
            ScopeSection(tenant_id=one, prefix=f"tenants/{one}/", aad_prefix="")
            for one in manifest.scope.tenants
        ]

    # Longest prefix first, so the untenanted "" prefix never swallows a tenant section's files.
    ordered = sorted(sections, key=lambda section: len(section.prefix), reverse=True)
    assigned: dict[str, list[ArchiveFile | SignedArchiveFile]] = {
        section.prefix: [] for section in sections
    }

    for archive_file in manifest.files:
        owner = next((one for one in ordered if archive_file.path.startswith(one.prefix)), None)

        if owner is None or (owner.prefix == "" and archive_file.path.startswith("tenants/")):
            raise exc.precondition(
                f"Archive file {archive_file.path!r} belongs to no scope section the manifest "
                f"declares — the archive and its manifest disagree."
            )

        assigned[owner.prefix].append(archive_file)

    return [(section, assigned[section.prefix]) for section in sections]


# ....................... #


def _verify_files(src: Path, manifest: Manifest) -> None:
    """Refuse a file the manifest lists twice, then check every listed file's checksum.

    The exporter lists each file once, so a repeated entry is refused. :func:`archive_path`
    refuses every non-canonical spelling, so equal strings are the only way left to list one
    file twice.
    """

    counts = Counter(archive_file.path for archive_file in manifest.files)
    repeated = sorted(path for path, count in counts.items() if count > 1)

    if repeated:
        raise exc.precondition(
            "Archive manifest lists a file more than once — refusing to replay it: "
            + ", ".join(repr(path) for path in repeated)
        )

    for archive_file in manifest.files:
        verify_file(archive_path(src, archive_file.path), archive_file.sha256)


# ....................... #


def _expected_section_paths(
    section: ScopeSection, plan: ExportPlan, compression: Compression
) -> list[str]:
    """Every archive path the target's export plan would have written into *section* —
    documents, blob indexes, counters, and each graph module's node and edge files."""

    suffix = data_suffix(compression)
    expected: list[str] = []
    expected.extend(f"{section.prefix}documents/{e.name}{suffix}" for e in plan.documents)
    expected.extend(f"{section.prefix}blobs/{e.name}/index{suffix}" for e in plan.storage)
    expected.extend(f"{section.prefix}counters/{e.name}{suffix}" for e in plan.counters)

    for entry in plan.graph:
        spec = cast("GraphModuleSpec", entry.spec)
        expected.extend(
            section.prefix + node_file(entry.name, str(node.name), compression)
            for node in spec.nodes
        )
        expected.extend(
            section.prefix + edge_file(entry.name, str(edge.name), compression)
            for edge in spec.edges
        )

    return expected


# ....................... #


def _is_blob_object(relative: Path) -> bool:
    """Whether *relative* is where the exporter writes a blob: ``…blobs/<route>/objects/<name>``."""

    parts = relative.parts

    return len(parts) >= 4 and parts[-2] == "objects" and parts[-4] == "blobs"


def _check_blob_object(src: Path, relative: Path) -> None:
    """A blob object is a regular file inside the archive, named by a SHA-256 digest."""

    archive_path(src, relative.as_posix())

    if not _SHA256_HEX.fullmatch(relative.name):
        raise exc.precondition(
            f"Archive blob object {relative.as_posix()!r} is not named by a SHA-256 digest."
        )


# ....................... #


def _assert_archive_complete(
    src: Path,
    manifest: Manifest,
    plan: ExportPlan,
    sections: list[tuple[ScopeSection, list[ArchiveFile | SignedArchiveFile]]],
) -> None:
    """Cross-check the artifact against the manifest **and** the target's own export plan.

    The "a missing plane and an empty one look alike" doctrine is worthless if it is only
    enforced against the author's specs: delete a data file *and* its manifest entry and a
    manifest-driven import runs clean, reporting success with the plane silently absent. Two
    checks close that:

    - **Plan coverage.** Every file the target's own ``plan_export`` would have written (an
      empty plane still writes its file) must be listed in the manifest, per section. A planned
      file with no manifest entry means the archive lost a plane, however it happened.
    - **No unlisted payload.** Every data file present in the directory must be in the manifest.
      An extra file is tampering or a mixed-up directory — never something to silently ignore
      next to checksummed neighbours.

    The same sweep refuses any link in the archive, and any blob object that is not a regular
    file named by a SHA-256 digest, so neither is found only after rows were written.
    """

    listed = {archive_file.path for archive_file in manifest.files}
    missing = [
        path
        for section, _files in sections
        for path in _expected_section_paths(section, plan, manifest.compression)
        if path not in listed
    ]

    if missing:
        raise exc.precondition(
            "Archive is incomplete: the target's spec inventory expects data files the manifest "
            "never lists — a missing plane must not import as an empty one:\n"
            + "\n".join(f"  - {path}" for path in sorted(missing))
        )

    unlisted: list[str] = []

    for path in src.rglob("*"):
        relative = path.relative_to(src)
        name = relative.as_posix()

        # The exporter writes no link, and a linked directory would hide what is under it.
        if path.is_symlink():
            raise exc.precondition(f"Archive path {name!r} is a link; an archive holds none.")

        if _is_blob_object(relative):
            _check_blob_object(src, relative)

        elif (
            path.is_file()
            and path.name != "manifest.json"
            and "specs" not in relative.parts[:1]
            and "objects" not in relative.parts
            and name not in listed
        ):
            unlisted.append(name)

    unlisted.sort()

    if unlisted:
        raise exc.precondition(
            "Archive contains data files its manifest never recorded — refusing to import a "
            "directory that disagrees with its own table of contents:\n"
            + "\n".join(f"  - {path}" for path in unlisted)
        )


# ----------------------- #
# Format 3 helpers (RFC 0113)


def _file_exists(path: Path) -> bool:
    """Whether *path* exists, without following a final symlink."""

    return os.path.lexists(path)


def _requires_signed_archives(policy: CryptoPolicy) -> bool:
    return any(
        requirement.purpose == CryptoPurpose.SIGNATURE
        and requirement.scope in (CryptoScope.ARCHIVE, None)
        for requirement in policy.requirements
    )


def _error_path(error: CoreException) -> str | None:
    if not error.details:
        return None
    path = error.details.get("path")
    return path if isinstance(path, str) else None


def _signature_invalid() -> CoreException:
    return exc.authentication("Signature verification failed", code="core.crypto.signature_invalid")


async def _verify_signature_set(
    raw_manifest: bytes, signatures: Sequence[Signature], trust: ArchiveTrust
) -> None:
    keyset = trust.pinned if trust.pinned is not None else trust.keyset
    await SignatureVerifier(keyset=keyset).verify(
        domain=MANIFEST_SIGNING_DOMAIN,
        payload=raw_manifest,
        signatures=signatures,
    )

    for signature in signatures:
        entry = trust.keyset.find(signature.provider, signature.key_id, signature.key_version)
        if entry is not None and entry.status == "revoked":
            raise _signature_invalid()


def _read_bounded_regular(path: Path, max_bytes: int, label: str, *, check: str) -> bytes:
    try:
        info = os.lstat(path)

    except FileNotFoundError as error:
        raise archive_rejected("file is missing", check=check, path=label) from error

    if stat.S_ISLNK(info.st_mode):
        raise archive_rejected("path is a link", check=check, path=label)

    if not stat.S_ISREG(info.st_mode):
        raise archive_rejected("path is not a regular file", check=check, path=label)

    if info.st_size > max_bytes:
        raise archive_rejected(
            f"file is {info.st_size} bytes, over the {max_bytes}-byte bound",
            check="bounds",
            path=label,
        )

    with open_nofollow(path) as handle:
        raw = handle.read(max_bytes + 1)

    if len(raw) > max_bytes:
        raise archive_rejected(
            f"file exceeds the {max_bytes}-byte bound", check="bounds", path=label
        )

    return raw


def _check_overlong_strings(value: Any, max_bytes: int, path: str) -> None:
    if isinstance(value, str):
        if len(value.encode("utf-8", errors="surrogatepass")) > max_bytes:
            raise archive_rejected("string exceeds length bound", check="bounds", path=path)
        return

    if isinstance(value, dict):
        for key, item in value.items():
            _check_overlong_strings(key, max_bytes, path)
            _check_overlong_strings(item, max_bytes, path)
        return

    if isinstance(value, list):
        for item in value:
            _check_overlong_strings(item, max_bytes, path)


def _parse_signed_manifest(raw: bytes, bounds: ArchiveBounds) -> SignedManifest:
    try:
        data = strict_json_loads(raw)
    except ValueError as error:
        raise archive_rejected(
            "manifest failed strict JSON parse", check="parse", path="manifest.json"
        ) from error

    _check_overlong_strings(data, bounds.max_string_bytes, "manifest.json")

    if isinstance(data, dict):
        for key in ("files", "support_files"):
            items = data.get(key)
            if isinstance(items, list) and len(items) > bounds.max_files:
                raise archive_rejected(
                    "too many file entries", check="bounds", path="manifest.json"
                )

    try:
        manifest = SignedManifest.model_validate(data)
    except ValidationError as error:
        raise archive_rejected(
            "manifest failed strict validation (unknown or invalid field)",
            check="parse",
            path="manifest.json",
        ) from error

    if len(manifest.files) + len(manifest.support_files) > bounds.max_files:
        raise archive_rejected("too many file entries", check="bounds", path="manifest.json")

    if manifest.created_at.tzinfo is None or manifest.created_at.utcoffset() is None:
        raise archive_rejected(
            "created_at must be timezone-aware", check="created_at", path="manifest.json"
        )

    if manifest.created_at.utcoffset() != timedelta(0):
        raise archive_rejected("created_at must be UTC", check="created_at", path="manifest.json")

    for entry in manifest.files:
        if not is_sha384_digest(entry.digest):
            raise archive_rejected(
                "file digest is not sha384:<hex>", check="digest", path=entry.path
            )

    for support in manifest.support_files:
        if not is_sha384_digest(support.digest):
            raise archive_rejected(
                "support file digest is not sha384:<hex>", check="digest", path=support.path
            )

    return manifest


def _check_v3_claims(manifest: SignedManifest, trust: ArchiveTrust) -> None:
    keyset = trust.pinned if trust.pinned is not None else trust.keyset
    claim = manifest.signature_policy

    if claim.trust_domain != keyset.trust_domain:
        raise archive_rejected(
            "signature_policy trust domain differs from the verifying keyset",
            check="signature_policy",
            path="manifest.json",
        )

    if claim.epoch > keyset.epoch:
        raise archive_rejected(
            "signature_policy epoch is above the verifying keyset's epoch",
            check="signature_policy",
            path="manifest.json",
        )

    created = manifest.created_at
    now = utcnow()

    if trust.max_age is not None and now - created > trust.max_age:
        raise archive_rejected(
            "archive is older than the allowed max_age", check="max_age", path="manifest.json"
        )

    if created - now > _FUTURE_SKEW:
        raise archive_rejected(
            "created_at is in the future", check="created_at", path="manifest.json"
        )


def _section_owner(path: str, sections: Sequence[ScopeSection]) -> tuple[ScopeSection, str]:
    ordered = sorted(sections, key=lambda section: len(section.prefix), reverse=True)

    for section in ordered:
        if path.startswith(section.prefix):
            if section.prefix == "" and path.startswith("tenants/"):
                break
            return section, path.removeprefix(section.prefix)

    raise archive_rejected(
        "path belongs to no scope section the manifest declares",
        check="path_section",
        path=path,
    )


def _assert_plan_coverage(
    manifest: Manifest | SignedManifest,
    plan: ExportPlan,
    sections: list[tuple[ScopeSection, list[ArchiveFile | SignedArchiveFile]]],
) -> None:
    listed = {archive_file.path for archive_file in manifest.files}
    expected = {
        path
        for section, _files in sections
        for path in _expected_section_paths(section, plan, manifest.compression)
    }
    missing = sorted(expected - listed)
    extra = sorted(listed - expected)

    if missing:
        raise archive_rejected(
            "archive is incomplete: the target's spec inventory expects data files the manifest "
            "never lists: " + ", ".join(missing),
            check="coverage",
            path="manifest.json",
        )

    if extra:
        raise archive_rejected(
            "archive lists data files the target's spec inventory does not plan: "
            + ", ".join(extra),
            check="coverage",
            path="manifest.json",
        )


def _object_list_location(path: str, sections: Sequence[ScopeSection]) -> tuple[str, str] | None:
    ordered = sorted(sections, key=lambda section: len(section.prefix), reverse=True)

    for section in ordered:
        if not path.startswith(section.prefix):
            continue

        inner = path.removeprefix(section.prefix)
        parts = inner.split("/")

        if len(parts) == 3 and parts[0] == "blobs" and parts[1] and parts[2] == "objects.jsonl":
            return section.prefix, parts[1]

    return None


def _assert_v3_paths(
    src: Path,
    manifest: SignedManifest,
    sections: list[tuple[ScopeSection, list[ArchiveFile | SignedArchiveFile]]],
) -> None:
    file_paths = [entry.path for entry in manifest.files]

    if file_paths != sorted(file_paths):
        raise archive_rejected(
            "files are not in canonical path order",
            check="file_order",
            path="manifest.json",
        )

    support_paths = [support.path for support in manifest.support_files]

    if support_paths != sorted(support_paths):
        raise archive_rejected(
            "support_files are not in canonical path order",
            check="file_order",
            path="manifest.json",
        )

    seen: dict[str, str] = {}

    for path in (*file_paths, *support_paths):
        validate_relative_path(path, check="path")
        folded = path.casefold()

        if folded in seen:
            raise archive_rejected(
                "duplicate path (possibly case-only)", check="duplicate_path", path=path
            )

        seen[folded] = path

    scope_sections_ = [section for section, _files in sections]
    suffix = data_suffix(manifest.compression)

    for entry in manifest.files:
        _, inner = _section_owner(entry.path, scope_sections_)
        parts = inner.split("/")

        allowed = (
            (parts[0] in ("documents", "counters") and len(parts) == 2)
            or (parts[0] == "graph" and len(parts) == 4 and parts[2] in ("nodes", "edges"))
            or (parts[0] == "blobs" and len(parts) == 3 and parts[2] == f"index{suffix}")
        )

        if not allowed:
            raise archive_rejected(
                "data file path is outside the expected section layout",
                check="path_section",
                path=entry.path,
            )

        strict_archive_file(src, entry.path, check="path")

    for support in manifest.support_files:
        if support.path.startswith("specs/"):
            parts = support.path.split("/")
            if len(parts) != 2 or not parts[1].endswith(".json"):
                raise archive_rejected(
                    "spec support path is malformed", check="support_path", path=support.path
                )

        elif _object_list_location(support.path, scope_sections_) is None:
            raise archive_rejected(
                "support file is neither a spec shape nor an object list",
                check="support_path",
                path=support.path,
            )

        strict_archive_file(src, support.path, check="path")


def _parse_object_list(raw: bytes, *, path: str) -> dict[str, tuple[int, str]]:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise archive_rejected(
            "object list is not UTF-8", check="object_list", path=path
        ) from error

    entries: dict[str, tuple[int, str]] = {}
    previous: str | None = None

    for line in text.splitlines():
        if not line.strip():
            raise archive_rejected("object list has a blank line", check="object_list", path=path)

        try:
            row = strict_json_loads(line.encode("utf-8"))
        except ValueError as error:
            raise archive_rejected(
                "object list row failed strict parse",
                check="object_list",
                path=path,
            ) from error

        if not isinstance(row, dict) or set(row) != _OBJECT_LIST_ROWS:
            raise archive_rejected(
                "object list row has wrong fields", check="object_list", path=path
            )

        sha256 = row["sha256"]
        size = row["size"]
        digest = row["sha384"]

        if not isinstance(sha256, str) or _SHA256_HEX.fullmatch(sha256) is None:
            raise archive_rejected(
                "object list row sha256 is malformed", check="object_list", path=path
            )

        if isinstance(size, bool) or not isinstance(size, int) or size < 0:
            raise archive_rejected(
                "object list row size is malformed", check="object_list", path=path
            )

        if not isinstance(digest, str) or not is_sha384_digest(digest):
            raise archive_rejected(
                "object list row sha384 is malformed", check="object_list", path=path
            )

        if previous is not None and sha256 <= previous:
            raise archive_rejected(
                "object list rows are not strictly sorted and unique",
                check="object_list",
                path=path,
            )

        previous = sha256
        entries[sha256] = (size, digest)

    return entries


def _verify_v3_bytes(
    src: Path, manifest: SignedManifest, bounds: ArchiveBounds
) -> tuple[dict[tuple[str, str], dict[str, tuple[int, str]]], int]:
    for entry in manifest.files:
        verify_strict_file(
            src,
            entry.path,
            expected_size=entry.size,
            expected_digest=entry.digest,
            check="digest",
        )

    for support in manifest.support_files:
        parts = support.path.split("/")
        if (
            parts[-1] == "objects.jsonl"
            and len(parts) >= 3
            and support.size > bounds.max_object_list_bytes
        ):
            raise archive_rejected(
                "object list exceeds size bound", check="bounds", path=support.path
            )

    for support in manifest.support_files:
        verify_strict_file(
            src,
            support.path,
            expected_size=support.size,
            expected_digest=support.digest,
            check="digest",
        )

    object_lists: dict[tuple[str, str], dict[str, tuple[int, str]]] = {}
    # Object-list locations are parameterised by section prefixes; derive them from support paths.
    for support in manifest.support_files:
        parts = support.path.split("/")
        if parts[-1] != "objects.jsonl" or len(parts) < 3:
            continue
        with open_nofollow(src / support.path) as handle:
            raw = handle.read(bounds.max_object_list_bytes + 1)
        if len(raw) > bounds.max_object_list_bytes:
            raise archive_rejected(
                "object list exceeds size bound", check="bounds", path=support.path
            )
        entries = _parse_object_list(raw, path=support.path)

        # <prefix>blobs/<route>/objects.jsonl
        route = parts[-2]
        prefix = support.path[: -len(f"blobs/{route}/objects.jsonl")]
        key = (prefix, route)

        if key in object_lists:
            raise archive_rejected(
                "duplicate object list for a route", check="object_list", path=support.path
            )

        object_lists[key] = entries

        for sha256, (size, digest) in entries.items():
            blob_rel = f"{prefix}blobs/{route}/objects/{sha256}"
            verify_strict_file(
                src,
                blob_rel,
                expected_size=size,
                expected_digest=digest,
                check="blob_digest",
            )
            actual_name = file_sha256(archive_path(src, blob_rel))
            if actual_name != sha256:
                raise archive_rejected(
                    f"blob SHA-256 name mismatch (listed {sha256[:12]}…, file {actual_name[:12]}…)",
                    check="blob_name",
                    path=blob_rel,
                )

    return object_lists, sum(len(entries) for entries in object_lists.values())


def _assert_no_unlisted_v3(
    src: Path,
    manifest: SignedManifest,
    object_lists: dict[tuple[str, str], dict[str, tuple[int, str]]],
) -> None:
    allowed = {"manifest.json", "manifest.sig"}
    allowed.update(entry.path for entry in manifest.files)
    allowed.update(support.path for support in manifest.support_files)

    for (prefix, route), entries in object_lists.items():
        for sha256 in entries:
            allowed.add(f"{prefix}blobs/{route}/objects/{sha256}")

    for path in walk_archive_files(src):
        relative = path.relative_to(src).as_posix()
        if relative not in allowed:
            raise archive_rejected(
                "archive contains a file its manifest does not account for",
                check="unlisted_file",
                path=relative,
            )


def _assert_v3_index_inventory(
    manifest: SignedManifest,
    sections: list[tuple[ScopeSection, list[ArchiveFile | SignedArchiveFile]]],
    object_lists: dict[tuple[str, str], dict[str, tuple[int, str]]],
) -> None:
    """Every declared storage index has an object list, and every list has an index."""

    scope_sections_ = [section for section, _files in sections]
    used: set[tuple[str, str]] = set()

    for archive_file in manifest.files:
        section, inner = _section_owner(archive_file.path, scope_sections_)
        parts = inner.split("/")

        if parts[0] != "blobs" or len(parts) != 3 or not parts[2].startswith("index"):
            continue

        route = parts[1]
        key = (section.prefix, route)

        if key not in object_lists:
            raise archive_rejected(
                "storage route index has no plaintext object list",
                check="index",
                path=archive_file.path,
            )

        used.add(key)

    for key in object_lists:
        if key not in used:
            raise archive_rejected(
                "object list belongs to no storage route index",
                check="index",
                path=f"{key[0]}blobs/{key[1]}/objects.jsonl",
            )


async def _check_v3_indexes(
    src: Path,
    manifest: SignedManifest,
    sections: list[tuple[ScopeSection, list[ArchiveFile | SignedArchiveFile]]],
    cipher: ArchiveCipher | None,
    object_lists: dict[tuple[str, str], dict[str, tuple[int, str]]],
    bounds: ArchiveBounds,
) -> None:
    _assert_v3_index_inventory(manifest, sections, object_lists)
    scope_sections_ = [section for section, _files in sections]
    used: set[tuple[str, str]] = set()

    for archive_file in manifest.files:
        section, inner = _section_owner(archive_file.path, scope_sections_)
        parts = inner.split("/")

        if parts[0] != "blobs" or len(parts) != 3 or not parts[2].startswith("index"):
            continue

        route = parts[1]
        key = (section.prefix, route)
        entries = object_lists.get(key)

        if entries is None:
            raise archive_rejected(
                "storage route index has no plaintext object list",
                check="index",
                path=archive_file.path,
            )

        named: set[str] = set()
        row_count = 0
        path, _info = strict_archive_file(src, archive_file.path, check="index")

        async for row in read_rows(
            path,
            compression=manifest.compression,
            cipher=cipher,
            base_aad=section.file_aad(archive_file.path),
            max_line_bytes=bounds.max_index_row_bytes,
            path_label=archive_file.path,
        ):
            row_count += 1

            if row_count > bounds.max_files:
                raise archive_rejected(
                    "storage index has too many rows",
                    check="index",
                    path=archive_file.path,
                )

            _check_overlong_strings(row, bounds.max_string_bytes, archive_file.path)

            if not isinstance(row, dict):
                raise archive_rejected(
                    "index row is not an object", check="index", path=archive_file.path
                )

            if not isinstance(row.get("key"), str):
                raise archive_rejected(
                    "index row is missing its string key",
                    check="index",
                    path=archive_file.path,
                )

            content_type = row.get("content_type")
            if content_type is not None and not isinstance(content_type, str):
                raise archive_rejected(
                    "index row content_type must be a string or null",
                    check="index",
                    path=archive_file.path,
                )

            tags = row.get("tags")
            if tags is not None and (
                not isinstance(tags, dict)
                or not all(
                    isinstance(tag_key, str) and isinstance(tag_value, str)
                    for tag_key, tag_value in tags.items()
                )
            ):
                raise archive_rejected(
                    "index row tags must be a string-to-string mapping",
                    check="index",
                    path=archive_file.path,
                )

            sha256 = row.get("sha256")
            size = row.get("size")

            if not isinstance(sha256, str) or _SHA256_HEX.fullmatch(sha256) is None:
                raise archive_rejected(
                    "index row does not name its object by SHA-256",
                    check="index",
                    path=archive_file.path,
                )

            if isinstance(size, bool) or not isinstance(size, int) or size < 0:
                raise archive_rejected(
                    "index row size is malformed", check="index", path=archive_file.path
                )

            listed = entries.get(sha256)

            if listed is None or listed[0] != size:
                raise archive_rejected(
                    "index row and object list disagree",
                    check="index",
                    path=archive_file.path,
                )

            named.add(sha256)

        if named != set(entries):
            raise archive_rejected(
                "object list has entries no index row names",
                check="index",
                path=archive_file.path,
            )

        used.add(key)

    for key in object_lists:
        if key not in used:
            raise archive_rejected(
                "object list belongs to no storage route index",
                check="index",
                path=f"{key[0]}blobs/{key[1]}/objects.jsonl",
            )


# ----------------------- #
# Offline verification (RFC 0113 §5.8)


async def verify_archive(
    src: Path,
    trust: ArchiveTrust,
    *,
    bounds: ArchiveBounds | None = None,
) -> ArchiveVerification:
    """Verify an archive offline: no context, registry, KMS or network; never decrypts.

    Reports every failure with its check and path. Step 5's target match is always ``unknown``;
    step 9 is ``unknown`` for a sealed archive, and blob completeness is ``unknown`` for a sealed
    format-2 archive.
    """

    limits = bounds if bounds is not None else ArchiveBounds()
    failures: list[VerificationFailure] = []

    def fail(check: str, summary: str, *, path: str | None = None, code: str | None = None) -> None:
        failures.append(VerificationFailure(check=check, summary=summary, path=path, code=code))

    def failed_result(
        *,
        authenticity: Authenticity | None = None,
        export_id: UUID | None = None,
        created_at: Any = None,
        signers: tuple[SignerIdentity, ...] = (),
        scope: Any = None,
        fingerprint: str | None = None,
        file_count: int = 0,
        blob_count: int = 0,
        index_check: Literal["pass", "fail", "unknown"] = "unknown",
        blob_completeness: Literal["pass", "fail", "unknown"] = "unknown",
    ) -> ArchiveVerification:
        return ArchiveVerification(
            authenticity=authenticity,
            export_id=export_id,
            created_at=created_at,
            signers=signers,
            scope=scope,
            registry_fingerprint=fingerprint,
            file_count=file_count,
            blob_count=blob_count,
            failures=tuple(failures),
            target_match="unknown",
            index_check=index_check,
            blob_completeness=blob_completeness,
        )

    sig_path = src / "manifest.sig"
    manifest_path = src / "manifest.json"

    try:
        if _file_exists(sig_path):
            assert_archive_root(src)
            raw_manifest = _read_bounded_regular(
                manifest_path, limits.max_manifest_bytes, "manifest.json", check="bounds"
            )
            raw_sig = _read_bounded_regular(
                sig_path, limits.max_signature_bytes, "manifest.sig", check="bounds"
            )
            try:
                signatures = parse_signature_file(
                    raw_sig, max_signatures=limits.max_signature_count
                )
            except ValueError as error:
                fail("signature_file", str(error), path="manifest.sig")
                return failed_result()
            try:
                await _verify_signature_set(raw_manifest, signatures, trust)
            except CoreException as error:
                fail("authenticity", error.summary, path="manifest.sig", code=error.code)
                return failed_result()
            try:
                manifest = _parse_signed_manifest(raw_manifest, limits)
            except CoreException as error:
                fail("parse", error.summary, path="manifest.json", code=error.code)
                return failed_result()
            signers = tuple(
                SignerIdentity(
                    suite=s.suite,
                    provider=s.provider,
                    key_id=s.key_id,
                    key_version=s.key_version,
                )
                for s in signatures
            )
            try:
                _check_v3_claims(manifest, trust)
            except CoreException as error:
                fail(
                    "claims",
                    error.summary,
                    path=_error_path(error) or "manifest.json",
                    code=error.code,
                )

            scope = manifest.scope
            sections = _v3_sections(manifest)
            object_lists: dict[tuple[str, str], dict[str, tuple[int, str]]] = {}
            blob_count = 0

            try:
                _assert_v3_paths(src, manifest, sections)
            except CoreException as error:
                fail("paths", error.summary, path=_error_path(error), code=error.code)

            bytes_ok = True

            try:
                object_lists, blob_count = _verify_v3_bytes(src, manifest, limits)
            except CoreException as error:
                bytes_ok = False
                fail("files", error.summary, path=_error_path(error), code=error.code)

            try:
                _assert_no_unlisted_v3(src, manifest, object_lists)
            except CoreException as error:
                fail("paths", error.summary, path=_error_path(error), code=error.code)

            index_check: Literal["pass", "fail", "unknown"] = "unknown"
            blob_completeness: Literal["pass", "fail", "unknown"] = "unknown"

            if manifest.encryption is not None:
                descriptor = SUITE_CATALOGUE.get(SuiteId(manifest.encryption.suite))
                if (
                    descriptor is None
                    or descriptor.encoding != "fzec1"
                    or descriptor.purpose != CryptoPurpose.AEAD_STORAGE
                ):
                    fail(
                        "encryption_suite",
                        "encryption record names a non-catalogued chunked AEAD",
                        path="manifest.json",
                    )
                    index_check = "unknown"
                    blob_completeness = "unknown"
                else:
                    index_check = "unknown"
                    try:
                        _assert_v3_index_inventory(manifest, sections, object_lists)
                        blob_completeness = "pass" if bytes_ok else "fail"
                    except CoreException as error:
                        fail(
                            "index",
                            error.summary,
                            path=_error_path(error),
                            code=error.code,
                        )
                        blob_completeness = "fail"

            else:
                try:
                    await _check_v3_indexes(src, manifest, sections, None, object_lists, limits)
                    index_check = "pass"
                    blob_completeness = "pass" if bytes_ok else "fail"
                except CoreException as error:
                    fail("index", error.summary, path=_error_path(error), code=error.code)
                    index_check = "fail"
                    blob_completeness = "fail"

            return failed_result(
                authenticity="verified",
                export_id=manifest.export_id,
                created_at=manifest.created_at,
                signers=signers,
                scope=scope,
                fingerprint=manifest.registry_fingerprint,
                file_count=len(manifest.files),
                blob_count=blob_count,
                index_check=index_check,
                blob_completeness=blob_completeness,
            )

        # Unsigned path — format 2 only.
        legacy_path = archive_path(src, "manifest.json")

        if not legacy_path.exists():
            raise exc.precondition(f"No manifest.json in {src}.")

        raw_text = legacy_path.read_text()

        try:
            probe = json.loads(raw_text)
        except ValueError:
            probe = None

        if isinstance(probe, dict) and probe.get("format_version") == FORMAT_VERSION_SIGNED:
            fail(
                "authenticity",
                "format 3 manifest has no manifest.sig",
                path="manifest.sig",
                code="archive_signature_missing",
            )
            return failed_result()

        if isinstance(probe, dict) and probe.get("format_version") != FORMAT_VERSION:
            version = probe.get("format_version")
            fail(
                "format_version",
                f"Archive format version {version!r} is not readable by this version "
                f"(expected {FORMAT_VERSION!r}).",
                path="manifest.json",
                code="core.precondition",
            )
            return failed_result()

        manifest_v2 = Manifest.model_validate_json(raw_text)

        if not trust.allow_legacy_unsigned:
            fail(
                "authenticity",
                "archive is unsigned and allow_legacy_unsigned is false",
                path="manifest.json",
                code="archive_unsigned_refused",
            )
            return failed_result()

        index_check = "unknown"
        blob_completeness = "unknown"
        blob_count = _count_v2_objects(src)

        try:
            _wire_check_v2(src, manifest_v2)
        except CoreException as error:
            fail("files", error.summary, path=_error_path(error), code=error.code)

        if manifest_v2.encryption is None:
            try:
                await _verify_v2_unsealed_blobs(src, manifest_v2)
                index_check = "pass"
                blob_completeness = "pass"
            except CoreException as error:
                fail("index", error.summary, path=_error_path(error), code=error.code)
                index_check = "fail"
                blob_completeness = "fail"
        else:
            index_check = "unknown"
            blob_completeness = "unknown"

        return failed_result(
            authenticity="legacy_unsigned",
            scope=manifest_v2.scope,
            fingerprint=manifest_v2.registry_fingerprint,
            file_count=len(manifest_v2.files),
            blob_count=blob_count,
            index_check=index_check,
            blob_completeness=blob_completeness,
        )

    except CoreException as error:
        fail("bounds", error.summary, code=error.code)
        return failed_result()
    except Exception as error:  # malformed input must report a failure, never crash offline
        fail("parse", str(error))
        return failed_result()


def _v3_sections(
    manifest: SignedManifest,
) -> list[tuple[ScopeSection, list[ArchiveFile | SignedArchiveFile]]]:
    if manifest.scope.kind == "tenant":
        tenant = manifest.scope.tenant_id
        sections = [
            ScopeSection(
                tenant_id=tenant,
                prefix="",
                aad_prefix=f"tenant:{tenant}|",
            )
        ]
    elif manifest.scope.tenants is None:
        sections = [ScopeSection(tenant_id=None, prefix="", aad_prefix="")]
    else:
        sections = [
            ScopeSection(tenant_id=one, prefix=f"tenants/{one}/", aad_prefix="")
            for one in manifest.scope.tenants
        ]

    cast_files = cast("list[ArchiveFile | SignedArchiveFile]", list(manifest.files))

    return [(section, cast_files) for section in sections]


def _wire_check_v2(src: Path, manifest: Manifest) -> None:
    listed = {entry.path for entry in manifest.files}
    counts = Counter(entry.path for entry in manifest.files)
    if any(count > 1 for count in counts.values()):
        raise exc.precondition("Archive manifest lists a file more than once.")
    for entry in manifest.files:
        verify_file(archive_path(src, entry.path), entry.sha256)
    for path in walk_archive_files(src):
        relative = path.relative_to(src).as_posix()
        parts = path.relative_to(src).parts
        if relative == "manifest.json" or (parts and parts[0] == "specs"):
            continue
        if len(parts) >= 4 and parts[-4] == "blobs" and parts[-2] == "objects":
            continue
        if relative not in listed:
            raise exc.precondition(f"Archive contains unlisted file {relative!r}.")


async def _verify_v2_unsealed_blobs(src: Path, manifest: Manifest) -> None:
    for entry in manifest.files:
        relative = Path(entry.path)
        parts = relative.parts
        if not (len(parts) >= 3 and parts[-3] == "blobs" and parts[-1].startswith("index")):
            continue
        parent = Path(*parts[:-1])
        rows_path = archive_path(src, entry.path)
        async for row in read_rows(rows_path, compression=manifest.compression):
            sha256 = str(row["sha256"])
            if _SHA256_HEX.fullmatch(sha256) is None:
                raise exc.precondition("Archive blob index row names no SHA-256 object.")
            verify_file(archive_path(src, (parent / "objects" / sha256).as_posix()), sha256)


def _count_v2_objects(src: Path) -> int:
    total = 0
    for pattern in ("blobs/**/objects/*", "tenants/*/blobs/**/objects/*"):
        for path in src.glob(pattern):
            if path.is_file():
                total += 1
    return total
