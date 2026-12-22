"""``ArchiveExporter`` — walk an application's system-of-record state into a portable archive."""

from __future__ import annotations

import base64
import os
import shutil
import stat
import tempfile
from pathlib import Path
from typing import Any, cast

import attrs
import orjson

from forze._version import __version__
from forze.application.contracts.counter import CounterSpec
from forze.application.contracts.crypto import CryptoPolicy, CryptoPurpose, CryptoScope
from forze.application.contracts.crypto.signing import DigitalSigningPort, Keyset
from forze.application.contracts.deps import implements
from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.graph import GraphEdgeExportAware, GraphModuleSpec
from forze.application.contracts.inventory import (
    FrozenSpecRegistry,
    SpecRegistryEntry,
    entry_shape,
)
from forze.application.contracts.storage import StorageSpec
from forze.application.execution import ExecutionRuntime
from forze.application.execution.context import ExecutionContext
from forze.application.integrations.crypto.signing import SignatureVerifier, sign_payload
from forze.base.crypto import v1_suite
from forze.base.exceptions import exc
from forze.base.primitives import utcnow, uuid4
from forze.base.validators import require_bool_flags
from forze_kits.integrations._logger import logger
from forze_kits.integrations.progress import ProgressReporter
from forze_kits.integrations.quiesce import QuiesceReport

from ._core import (
    DEFAULT_CHUNK,
    ScopeSection,
    assert_scope_permitted,
    counter_row,
    list_keys,
    portable_row,
    require_registry,
    scope_sections,
    section_binding,
    section_label,
)
from ._crypt import ArchiveCipher, ArchiveSealer
from ._graph import edge_file, exported_edge_row, node_file
from .format import (
    Compression,
    JsonlWriter,
    archive_rejected,
    assert_archive_root,
    data_suffix,
    write_blob,
    write_blob_v3,
)
from .manifest import (
    MANIFEST_SIGNING_DOMAIN,
    ArchiveEncryption,
    ArchiveFile,
    Consistency,
    Manifest,
    ScopeManifest,
    SignaturePolicyClaim,
    SignedArchiveEncryption,
    SignedArchiveFile,
    SignedManifest,
    SignedScopeManifest,
    SupportFile,
    serialize_signature_file,
    sha384_digest,
)
from .planes import ExportPlan, plan_export
from .report import CounterExport, DocumentExport, ExportReport, GraphExport, StorageExport
from .scope import ExportScope, TenantScope

# ----------------------- #


async def _report(
    progress: ProgressReporter | None,
    done: int,
    units: int,
    section: ScopeSection,
    name: str,
) -> int:
    """Count one finished (section, spec) unit and report it; return the new count.

    Returns the count rather than mutating a closure variable so the walk's four loops share
    one rule — a plane that forgot to advance would show a bar that stalls on exactly the
    plane it was walking.
    """

    done += 1

    if progress is not None:
        await progress.advance(done, units, section_label(section, name))

    return done


# ....................... #


@attrs.frozen(kw_only=True)
class _ResolvedScope:
    """What a scope resolves to for the manifest and the walk."""

    consistency: Consistency
    manifest: ScopeManifest
    attestation: dict[str, Any] | None


# ....................... #


@attrs.frozen(kw_only=True)
class ArchiveExporter:
    """Export documents into a portable archive — the configurable, scope-free core.

    It takes exactly what it uses — an already-scoped :class:`ExecutionContext` for port
    resolution, and the :class:`FrozenSpecRegistry` that names what to carry (the registry is not
    reachable from the context, so it is passed) — and **nothing more**: it does not own the
    runtime, and it does not open a scope. That is the caller's, matching every other port-level
    helper (``reencrypt_documents``, ``rebuild_search_index``) and the ``quiesce`` orchestrator,
    all of which run inside a scope the caller controls. Opening one here would re-run lifecycle
    startup/shutdown underneath a live application.

    The artifact is **plaintext by construction** — rows are the decrypted read models, so it
    never depends on the source's keys and re-seals under the target's on import. Treat the
    directory as credential-adjacent.
    """

    chunk_size: int = DEFAULT_CHUNK
    """Keyset page size for ``find_stream`` — one page in memory per spec, whatever the size."""

    allow_fuzzy: bool = False
    """Permit a full-system export whose quiesce did not attest. Off by default: such an artifact
    is stamped ``consistency: fuzzy`` (importable, but not point-consistent), and producing one at
    all is a deliberate choice, not a silent fallback."""

    compression: Compression = "gzip"
    """Codec for the JSONL data files (RFC §5). ``gzip`` needs no extra; ``zstd`` needs the
    ``forze[zstd]`` extra and fails closed without it; ``none`` stores rows uncompressed. Recorded
    in the manifest so import decodes with the same one. Blobs stay raw regardless."""

    include_identity: bool = False
    """Carry identity/credential specs (sessions, API keys, invite/reset tokens, roles, grants) in a
    **per-tenant** export. Off by default: a data-portability request wants the tenant's business
    data, not their session tokens (RFC §9 / decision #10). Ignored under :class:`FullScope`, which
    always carries identity — moving a live system means moving its sessions."""

    sealer: ArchiveSealer | None = None
    """Seal the archive at rest (RFC §9). When set, a per-archive data key encrypts every data file
    and blob object (``FZEc``), and the key is wrapped under the sealer's KEK — so the artifact is no
    longer a plaintext credential store. Off by default (the artifact is plaintext, guarded by the
    filesystem); ``migrate`` needs no sealer, being ports-to-ports with nothing at rest."""

    acknowledge_plaintext: bool = False
    """Permit an **unsealed** export whose payload is credential-adjacent — identity specs
    included, or specs declaring field encryption (whose values are decrypted into the archive by
    design; that decryption is what makes the bricked-KEK escape possible). Off by default: such
    an export writes every session token and sealed field as plaintext JSONL, so producing one
    without a :attr:`sealer` must be a stated decision, never a default."""

    signers: tuple[DigitalSigningPort, ...] = ()
    """Signatures to write into format 3. Empty means format 2, byte for byte as before."""

    keyset: Keyset | None = None
    """The keyset the signers' keys are in; required with :attr:`signers`."""

    policy: CryptoPolicy | None = None
    """Optional crypto policy: signed-archive and encryption-suite requirements are enforced."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_fuzzy", "include_identity", "acknowledge_plaintext")

        if self.signers and self.keyset is None:
            raise exc.configuration("Signed export needs a keyset with its signers.")

    # ....................... #

    async def __call__(
        self,
        ctx: ExecutionContext,
        registry: FrozenSpecRegistry,
        dest: Path,
        *,
        scope: ExportScope,
        progress: ProgressReporter | None = None,
    ) -> ExportReport:
        """Export *registry*'s carryable planes under *scope* into the archive directory *dest*.

        Call inside the caller's ``async with runtime.scope():``. :class:`TenantScope` runs the
        walk inside the tenant's bound identity. :class:`FullScope` walks each **declared**
        tenant bound, one archive section per tenant (or a single unbound walk when the operator
        declared the deployment untenanted), and embeds its quiesce attestation — refusing to
        stamp ``consistency: quiesced`` from a report that did not attest, unless
        :attr:`allow_fuzzy` opts into a ``fuzzy`` one.

        Pass a *progress* reporter to make the walk watchable — the plan is the denominator, so
        the fraction is (section, spec) pairs finished rather than rows written: an export's row
        count is not knowable without walking it, and a bar that jumped from 0 to 1 when the last
        collection happened to be the big one would be worse than honest coarse-grained ticks.
        The job's own ``start``/``finish``/``fail`` stay with the caller (see
        ``ProgressReporter.track()``): a migration legitimately runs an export and an import
        under one job.
        """

        signed = bool(self.signers)

        if self.policy is not None and _requires_signed_archives(self.policy) and not signed:
            raise exc.validation(
                "Crypto policy requires signed archives, but this export has no signers.",
                code="core.crypto.policy_denied",
            )

        # A per-tenant export omits identity/credential specs unless the caller opts in; a
        # full-system export always carries them (a live system needs its sessions).
        exclude_identity = isinstance(scope, TenantScope) and not self.include_identity

        plan = plan_export(registry, exclude_identity=exclude_identity)
        self._refuse_unacknowledged_plaintext(plan, identity_included=not exclude_identity)
        resolved = self._resolve_scope(scope)
        sections = scope_sections(scope)
        cipher, encryption, encryption_suite = await self._prepare_encryption()
        signed_encryption = (
            SignedArchiveEncryption(
                suite=encryption_suite,
                key_id=encryption.key_id,
                key_version=encryption.key_version,
                wrapped_dek=encryption.wrapped_dek,
                chunk_size=encryption.chunk_size,
            )
            if signed and encryption is not None and encryption_suite is not None
            else None
        )

        staging: Path | None = None
        work_dest = dest

        if signed:
            staging = _prepare_signed_staging(dest)
            work_dest = staging

        try:
            report = await self._export_into(
                ctx,
                registry,
                work_dest,
                plan=plan,
                resolved=resolved,
                sections=sections,
                cipher=cipher,
                encryption=encryption,
                signed_encryption=signed_encryption,
                signed=signed,
                exclude_identity=exclude_identity,
                progress=progress,
            )

            if staging is not None:
                _publish_signed_staging(staging, dest)
                staging = None

            return report

        finally:
            if staging is not None:
                _discard_staging(staging)

    # ....................... #

    async def _export_into(
        self,
        ctx: ExecutionContext,
        registry: FrozenSpecRegistry,
        dest: Path,
        *,
        plan: ExportPlan,
        resolved: _ResolvedScope,
        sections: tuple[ScopeSection, ...],
        cipher: ArchiveCipher | None,
        encryption: ArchiveEncryption | None,
        signed_encryption: SignedArchiveEncryption | None,
        signed: bool,
        exclude_identity: bool,
        progress: ProgressReporter | None,
    ) -> ExportReport:
        """Walk the plan into *dest* and write its manifest — the export body."""

        logger.info(
            "Exporting",
            scope=resolved.manifest.kind,
            consistency=resolved.consistency,
            documents=len(plan.documents),
            rebuild=len(plan.rebuild),
            sections=len(sections),
            identity_included=not exclude_identity,
            encrypted=encryption is not None,
            signed=signed,
        )

        files: list[ArchiveFile | SignedArchiveFile] = []
        support_files: list[SupportFile] = []
        docs: list[DocumentExport] = []
        blobs: list[StorageExport] = []
        graphs: list[GraphExport] = []
        counters: list[CounterExport] = []

        # One unit per (section, spec) plus one for the manifest, so the bar cannot sit at
        # 100% while the export is still writing the file that makes the archive readable.
        per_section = len(plan.documents) + len(plan.storage) + len(plan.graph) + len(plan.counters)
        units = len(sections) * per_section + 1
        done = 0

        for section in sections:
            with section_binding(ctx, section):
                for entry in plan.documents:
                    archive_file, outcome = (
                        await self._export_document(ctx, dest, entry, cipher, section, signed=True)
                        if signed
                        else await self._export_document(ctx, dest, entry, cipher, section)
                    )
                    files.append(archive_file)
                    docs.append(outcome)
                    done = await _report(progress, done, units, section, entry.name)

                for entry in plan.storage:
                    index_file, blob_outcome = await self._export_storage(
                        ctx,
                        dest,
                        entry,
                        cipher,
                        section,
                        signed=signed,
                        support_files=support_files,
                    )
                    files.append(index_file)
                    blobs.append(blob_outcome)
                    done = await _report(progress, done, units, section, entry.name)

                for entry in plan.graph:
                    graph_files, graph_outcome = await self._export_graph(
                        ctx, dest, entry, cipher, section, signed=signed
                    )
                    files.extend(graph_files)
                    graphs.append(graph_outcome)
                    done = await _report(progress, done, units, section, entry.name)

                for entry in plan.counters:
                    counter_file, counter_outcome = await self._export_counter(
                        ctx, dest, entry, cipher, section, signed=signed
                    )
                    files.append(counter_file)
                    counters.append(counter_outcome)
                    done = await _report(progress, done, units, section, entry.name)

        for entry in (*plan.documents, *plan.storage, *plan.graph, *plan.counters):
            support = _write_spec_shape(dest, entry, signed=signed)
            if support is not None:
                support_files.append(support)

        if signed:
            await _write_signed_manifest(
                dest,
                registry.fingerprint(),
                resolved,
                plan,
                sorted(files, key=lambda item: item.path),
                self.compression,
                identity_included=not exclude_identity,
                encryption=signed_encryption,
                support_files=sorted(support_files, key=lambda item: item.path),
                signers=self.signers,
                keyset=cast("Keyset", self.keyset),
            )
        else:
            _write_manifest(
                dest,
                registry.fingerprint(),
                resolved,
                plan,
                cast("list[ArchiveFile]", files),
                self.compression,
                identity_included=not exclude_identity,
                encryption=encryption,
            )

        if progress is not None:
            await progress.advance(units, units, "manifest written")

        logger.info(
            "Export complete",
            rows=sum(o.rows for o in docs),
            blobs=sum(b.blobs for b in blobs),
            graph=sum(g.vertices + g.edges for g in graphs),
            counters=sum(c.partitions for c in counters),
        )

        return ExportReport(
            documents=tuple(docs),
            storage=tuple(blobs),
            graph=tuple(graphs),
            counters=tuple(counters),
            rebuild=plan.rebuild,
        )

    # ....................... #

    def _resolve_scope(self, scope: ExportScope) -> _ResolvedScope:
        """Turn a scope into its manifest facts.

        Refuse an unattested whole-system capture up front (unless :attr:`allow_fuzzy`), so the
        gate fires before a byte is written. The attestation check and the section walk are shared
        with the direct ``migrate`` (``assert_scope_permitted`` / ``scope_sections`` in ``_core``),
        so an export and a migration of the same scope refuse — and partition — by exactly the
        same rule.
        """

        assert_scope_permitted(scope, allow_fuzzy=self.allow_fuzzy)

        if isinstance(scope, TenantScope):
            return _ResolvedScope(
                consistency="tenant",
                manifest=ScopeManifest(kind="tenant", tenant_id=scope.tenant_id),
                attestation=None,
            )

        report = scope.quiesce
        tenants = None if scope.tenants == "untenanted" else list(scope.tenants)

        return _ResolvedScope(
            consistency="quiesced" if report.attested else "fuzzy",
            manifest=ScopeManifest(kind="full", tenant_id=None, tenants=tenants),
            attestation=_attestation_json(report),
        )

    # ....................... #

    def _refuse_unacknowledged_plaintext(
        self, plan: ExportPlan, *, identity_included: bool
    ) -> None:
        """Refuse to write credential-adjacent payload as plaintext without a stated decision.

        The archive decrypts sealed fields on read **by design** — that is what makes the
        bricked-KEK escape possible, and what lets a target re-seal under its own keys. The
        dangerous part is doing it *silently*: an export carrying identity specs (sessions, API
        keys) or specs that declare field encryption would land every one of those values as
        plaintext JSONL under nothing but filesystem permissions. A :attr:`sealer` removes the
        exposure; :attr:`acknowledge_plaintext` records that the operator chose to keep it.
        """

        if self.sealer is not None or self.acknowledge_plaintext:
            return

        sensitive: list[str] = []

        for entry in (*plan.documents, *plan.storage, *plan.graph, *plan.counters):
            if entry.identity:
                sensitive.append(f"{entry.ref.label()} (identity/credential material)")

            elif _declares_sealed_fields(entry.spec):
                sensitive.append(f"{entry.ref.label()} (declares encrypted fields)")

        if not sensitive:
            return

        raise exc.precondition(
            "This export would write credential-adjacent data as PLAINTEXT: "
            + "; ".join(sorted(sensitive))
            + ". Sealed fields are decrypted into the archive by design (that is what lets a "
            "target re-seal them under its own keys), so the artifact needs protection of its "
            "own. Pass sealer=ArchiveSealer(...) to encrypt the archive at rest, or "
            "acknowledge_plaintext=True to state that a plaintext artifact is the intent."
        )

    # ....................... #

    async def _prepare_encryption(
        self,
    ) -> tuple[ArchiveCipher | None, ArchiveEncryption | None, str | None]:
        """Mint the per-archive data key and its manifest record, or ``(None, None, None)``.

        One KMS call (``generate_data_key``) mints and wraps the key together; the plaintext half
        drives the cipher, the wrapped half rides in the manifest for import to unwrap. The suite
        id is checked against :attr:`policy` before the KMS is asked for a key.
        """

        if self.sealer is None:
            return None, None, None

        suite = v1_suite(self.sealer.aead.algorithm, chunked=True).id

        if self.policy is not None and not self.policy.permits("issue", suite):
            raise exc.validation("Crypto suite not permitted", code="core.crypto.policy_denied")

        dek = await self.sealer.mint()

        encryption = ArchiveEncryption(
            algorithm=self.sealer.aead.algorithm,
            key_id=dek.key_id,
            key_version=dek.key_version,
            wrapped_dek=base64.b64encode(dek.wrapped).decode("ascii"),
            chunk_size=self.sealer.chunk_size,
        )

        return self.sealer.cipher(dek.plaintext), encryption, suite

    # ....................... #

    async def _export_document(
        self,
        ctx: ExecutionContext,
        dest: Path,
        entry: SpecRegistryEntry,
        cipher: ArchiveCipher | None,
        section: ScopeSection,
        *,
        signed: bool = False,
    ) -> tuple[ArchiveFile | SignedArchiveFile, DocumentExport]:
        """Stream one document spec's rows into ``[tenants/<t>/]documents/<name>.jsonl.gz``."""

        # ``plan_export`` admits only document specs with a write model; narrow to that here
        # without re-checking (an ``assert`` would be stripped under ``-O``, invariant is upstream).
        spec = cast("DocumentSpec[Any, Any, Any, Any]", entry.spec)

        rel = f"{section.prefix}documents/{entry.name}{data_suffix(self.compression)}"
        query = ctx.document.query(spec)

        with JsonlWriter(
            dest / rel, compression=self.compression, cipher=cipher, base_aad=section.file_aad(rel)
        ) as sink:
            async for batch in query.find_stream(chunk_size=self.chunk_size):
                for doc in batch:
                    sink.write(portable_row(doc))

        return (
            _archive_file(rel, sink, signed=signed),
            DocumentExport(name=section_label(section, entry.name), rows=sink.rows),
        )

    # ....................... #

    async def _export_storage(
        self,
        ctx: ExecutionContext,
        dest: Path,
        entry: SpecRegistryEntry,
        cipher: ArchiveCipher | None,
        section: ScopeSection,
        *,
        signed: bool = False,
        support_files: list[SupportFile] | None = None,
    ) -> tuple[ArchiveFile | SignedArchiveFile, StorageExport]:
        """Stream one storage route's objects — raw bytes under ``objects/``, one index row each.

        Format 3 also writes the route's plaintext, never-sealed ``objects.jsonl`` (one row per
        stored object: ``sha256``, ``size``, ``sha384``), sorted and unique, and commits it in
        ``support_files``. Sealed or not, this is what lets an importer verify every blob before
        any key is unwrapped.
        """

        spec = cast("StorageSpec", entry.spec)
        route = entry.name
        query = ctx.storage.query(spec)

        prefix = f"{section.prefix}blobs/{route}/"
        objects_dir = dest / prefix / "objects"
        index_rel = f"{prefix}index{data_suffix(self.compression)}"

        keys = await list_keys(query)
        stored: dict[str, tuple[int, str]] = {}

        with JsonlWriter(
            dest / index_rel,
            compression=self.compression,
            cipher=cipher,
            base_aad=section.file_aad(index_rel),
        ) as index:
            for key in keys:
                head = await query.head(key, include_tags=True)
                streamed = await query.download_stream(key)

                if signed:
                    sha256, size, digest = await write_blob_v3(
                        streamed.chunks,
                        objects_dir,
                        cipher=cipher,
                        base_aad=section.blob_aad(route, key),
                    )
                    stored[sha256] = (size, digest)
                else:
                    sha256, size = await write_blob(
                        streamed.chunks,
                        objects_dir,
                        cipher=cipher,
                        base_aad=section.blob_aad(route, key),
                    )

                index.write(
                    {
                        "key": key,
                        "sha256": sha256,
                        "size": size,
                        "content_type": head.content_type,
                        "tags": dict(head.tags),
                    }
                )

        if signed:
            object_list_rel = f"{prefix}objects.jsonl"
            raw = b"".join(
                orjson.dumps(
                    {"sha256": sha256, "size": size, "sha384": digest},
                    option=orjson.OPT_SORT_KEYS | orjson.OPT_APPEND_NEWLINE,
                )
                for sha256, (size, digest) in sorted(stored.items())
            )
            object_list = dest / object_list_rel
            object_list.parent.mkdir(parents=True, exist_ok=True)
            object_list.write_bytes(raw)

            if support_files is not None:
                support_files.append(
                    SupportFile(path=object_list_rel, size=len(raw), digest=sha384_digest(raw))
                )

        return (
            _archive_file(index_rel, index, signed=signed),
            StorageExport(name=section_label(section, route), blobs=index.rows),
        )

    # ....................... #

    async def _export_graph(
        self,
        ctx: ExecutionContext,
        dest: Path,
        entry: SpecRegistryEntry,
        cipher: ArchiveCipher | None,
        section: ScopeSection,
        *,
        signed: bool = False,
    ) -> tuple[list[ArchiveFile | SignedArchiveFile], GraphExport]:
        """Stream one graph module — one file per node and edge kind, vertices then edges.

        Vertices walk via ``find_vertices_stream`` (their key field is in the read model, so a
        vertex re-creates itself). Edges walk via ``find_edges_export_stream``, which carries the
        endpoints ``find_edges_stream`` drops — an edge cannot be re-created without them. The
        export refuses **up front** if the wired adapter cannot surface edge endpoints, before a
        single vertex file is written: the plane-completeness rule, checked at the one point the
        capability is knowable (it is the adapter's, not the spec's, so ``plan_export`` cannot see
        it), so a graph is never written half-way.
        """

        spec = cast("GraphModuleSpec", entry.spec)
        module = entry.name
        query = ctx.graph.query(spec)

        if spec.edges and not implements(query, GraphEdgeExportAware):
            raise exc.precondition(
                f"Cannot export graph {module!r}: its query backend streams edges for reading but "
                f"cannot surface their endpoints (no GraphEdgeExportAware), so the edges could not "
                f"be re-created on import. This backend does not support the graph export plane."
            )

        files: list[ArchiveFile | SignedArchiveFile] = []
        vertices = 0
        edges = 0

        for node in spec.nodes:
            rel = section.prefix + node_file(module, str(node.name), self.compression)

            with JsonlWriter(
                dest / rel,
                compression=self.compression,
                cipher=cipher,
                base_aad=section.file_aad(rel),
            ) as sink:
                async for batch in query.find_vertices_stream(
                    str(node.name), chunk_size=self.chunk_size
                ):
                    for vertex in batch:
                        sink.write(portable_row(vertex))

            files.append(_archive_file(rel, sink, signed=signed))
            vertices += sink.rows

        export_query = cast("GraphEdgeExportAware", query)

        for edge in spec.edges:
            rel = section.prefix + edge_file(module, str(edge.name), self.compression)

            with JsonlWriter(
                dest / rel,
                compression=self.compression,
                cipher=cipher,
                base_aad=section.file_aad(rel),
            ) as sink:
                async for edge_batch in export_query.find_edges_export_stream(
                    str(edge.name), chunk_size=self.chunk_size
                ):
                    for exported in edge_batch:
                        sink.write(exported_edge_row(exported))

            files.append(_archive_file(rel, sink, signed=signed))
            edges += sink.rows

        return files, GraphExport(
            name=section_label(section, module), vertices=vertices, edges=edges
        )

    # ....................... #

    async def _export_counter(
        self,
        ctx: ExecutionContext,
        dest: Path,
        entry: SpecRegistryEntry,
        cipher: ArchiveCipher | None,
        section: ScopeSection,
        *,
        signed: bool = False,
    ) -> tuple[ArchiveFile | SignedArchiveFile, CounterExport]:
        """Enumerate one counter spec's partitions into ``counters/<name>`` — one row per suffix.

        A counter is durable state — *the* state behind every invoice, order and ticket number an
        application has handed out — so an export that left it at zero would silently reissue
        sequence numbers already in customers' hands. ``list_counters`` enumerates the partition
        the **bound identity** resolves — which is why this runs once per scope section: a
        tenant-aware counter route holds one partition set per tenant, and a walk that enumerated
        only the unbound default would carry one tenant's sequences and zero everyone else's.
        The values are point-in-time, which the full-system quiesce is what makes safe to carry.
        """

        spec = cast("CounterSpec", entry.spec)
        rel = f"{section.prefix}counters/{entry.name}{data_suffix(self.compression)}"

        entries = await ctx.counter.admin(spec).list_counters()

        with JsonlWriter(
            dest / rel, compression=self.compression, cipher=cipher, base_aad=section.file_aad(rel)
        ) as sink:
            for counter in entries:
                sink.write(counter_row(counter))

        return (
            _archive_file(rel, sink, signed=signed),
            CounterExport(name=section_label(section, entry.name), partitions=sink.rows),
        )


# ....................... #


async def export_archive(
    runtime: ExecutionRuntime,
    dest: Path,
    *,
    scope: ExportScope,
    chunk_size: int = DEFAULT_CHUNK,
    allow_fuzzy: bool = False,
    compression: Compression = "gzip",
    include_identity: bool = False,
    sealer: ArchiveSealer | None = None,
    acknowledge_plaintext: bool = False,
    signers: tuple[DigitalSigningPort, ...] = (),
    keyset: Keyset | None = None,
    policy: CryptoPolicy | None = None,
    progress: ProgressReporter | None = None,
) -> ExportReport:
    """Convenience over :class:`ArchiveExporter`: pull the registry and the active context off
    *runtime* and export.

    A thin adapter, mirroring ``quiesce(runtime)``: it reads the runtime's own inventory
    (`runtime.spec_registry`) — a single source of truth, so an export can never disagree with the
    reconciliation the runtime already ran, and it **refuses to run without one** — and the
    context of the **already-open scope**. Call it inside
    ``async with runtime.scope():``. For finer control (a re-used exporter config, a caller that
    already holds a context), use :class:`ArchiveExporter` directly.

    Pass a *sealer* to encrypt the archive at rest (RFC §9): the artifact is otherwise plaintext,
    so a full-system one is a credential store. An unsealed export whose payload is
    credential-adjacent (identity specs included, or specs declaring field encryption) is
    **refused** unless *acknowledge_plaintext* states that a plaintext artifact is the intent.
    """

    registry = require_registry(runtime)

    return await ArchiveExporter(
        chunk_size=chunk_size,
        allow_fuzzy=allow_fuzzy,
        compression=compression,
        include_identity=include_identity,
        sealer=sealer,
        acknowledge_plaintext=acknowledge_plaintext,
        signers=signers,
        keyset=keyset,
        policy=policy,
    )(runtime.get_context(), registry, dest, scope=scope, progress=progress)


# ....................... #


def _declares_sealed_fields(spec: Any) -> bool:
    """Whether *spec* declares any field-encryption policy — the values an export decrypts.

    Structural on purpose: a ``DocumentSpec`` carries one policy, a ``GraphModuleSpec`` one per
    node/edge kind, and any future spec that grows an ``encryption`` attribute with an
    ``is_empty`` is picked up without this list needing to know it.
    """

    def _sealed(policy: Any) -> bool:
        return policy is not None and not getattr(policy, "is_empty", False)

    if _sealed(getattr(spec, "encryption", None)):
        return True

    return any(
        _sealed(getattr(kind, "encryption", None))
        for kind in (*getattr(spec, "nodes", ()), *getattr(spec, "edges", ()))
    )


# ....................... #


def _archive_file(rel: str, sink: JsonlWriter, *, signed: bool) -> ArchiveFile | SignedArchiveFile:
    """Build the manifest file entry for a finished writer — format 2 or format 3."""

    if not signed:
        return ArchiveFile(
            path=rel, sha256=sink.sha256, rows=sink.rows, content_digest=sink.content_digest
        )

    return SignedArchiveFile(
        path=rel,
        sha256=sink.sha256,
        rows=sink.rows,
        content_digest=sink.content_digest,
        size=sink.size,
        digest=sink.sha384,
    )


def _requires_signed_archives(policy: CryptoPolicy) -> bool:
    """Whether *policy* has a signature requirement covering archives."""

    return any(
        requirement.purpose == CryptoPurpose.SIGNATURE
        and requirement.scope in (CryptoScope.ARCHIVE, None)
        for requirement in policy.requirements
    )


def _write_spec_shape(
    dest: Path, entry: SpecRegistryEntry, *, signed: bool = False
) -> SupportFile | None:
    """Write the portable spec shape the registry fingerprint hashes, for human/debug inspection.

    Format 2 leaves it outside the manifest (derived from the same fingerprint); format 3 commits
    to its size and SHA-384 in ``support_files``.
    """

    rel = f"specs/{entry.plane.value}.{entry.name}.json"
    path = dest / rel
    raw = orjson.dumps(entry_shape(entry), option=orjson.OPT_SORT_KEYS)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)

    if not signed:
        return None

    return SupportFile(path=rel, size=len(raw), digest=sha384_digest(raw))


# ....................... #


def _attestation_json(report: QuiesceReport) -> dict[str, Any]:
    """The quiesce report as a JSON snapshot for the manifest — the attestation the artifact was
    written under, so an importer (and an operator) can see exactly what "quiesced" rested on."""

    return {
        "attested": report.attested,
        "settled": report.settled,
        "admission_held": report.admission_held,
        "taken_at": report.taken_at.isoformat(),
        "tenants": (None if report.tenants is None else [str(tenant) for tenant in report.tenants]),
        "planes": [
            {"name": plane.name, "state": plane.state, "detail": plane.detail}
            for plane in report.planes
        ],
    }


# ....................... #


def _write_manifest(
    dest: Path,
    fingerprint: str,
    resolved: _ResolvedScope,
    plan: ExportPlan,
    files: list[ArchiveFile],
    compression: Compression,
    *,
    identity_included: bool,
    encryption: ArchiveEncryption | None,
) -> None:
    """Write ``manifest.json`` last — its presence is what marks the archive complete.

    Ensures the archive directory exists (a zero-document export never opened a data-file writer
    to create it).
    """

    dest.mkdir(parents=True, exist_ok=True)
    _clear_format2_stale(dest)

    manifest = Manifest(
        forze_version=__version__,
        registry_fingerprint=fingerprint,
        compression=compression,
        scope=resolved.manifest,
        consistency=resolved.consistency,
        encryption=encryption,
        identity_included=identity_included,
        files=files,
        rebuild=list(plan.rebuild),
        quiesce_attestation=resolved.attestation,
    )
    (dest / "manifest.json").write_text(manifest.model_dump_json(indent=2))


async def _write_signed_manifest(
    dest: Path,
    fingerprint: str,
    resolved: _ResolvedScope,
    plan: ExportPlan,
    files: list[ArchiveFile | SignedArchiveFile],
    compression: Compression,
    *,
    identity_included: bool,
    encryption: SignedArchiveEncryption | None,
    support_files: list[SupportFile],
    signers: tuple[DigitalSigningPort, ...],
    keyset: Keyset,
) -> None:
    """Sign the exact manifest bytes, write ``manifest.sig``, then ``manifest.json`` last."""

    manifest = SignedManifest(
        forze_version=__version__,
        registry_fingerprint=fingerprint,
        compression=compression,
        scope=SignedScopeManifest(
            kind=resolved.manifest.kind,
            tenant_id=resolved.manifest.tenant_id,
            tenants=resolved.manifest.tenants,
        ),
        consistency=resolved.consistency,
        encryption=encryption,
        identity_included=identity_included,
        files=cast("list[SignedArchiveFile]", files),
        rebuild=list(plan.rebuild),
        quiesce_attestation=resolved.attestation,
        export_id=uuid4(),
        created_at=utcnow(),
        signature_policy=SignaturePolicyClaim(trust_domain=keyset.trust_domain, epoch=keyset.epoch),
        support_files=support_files,
    )
    raw = manifest.model_dump_json(indent=2).encode("utf-8")

    signatures = await sign_payload(
        list(signers), keyset=keyset, domain=MANIFEST_SIGNING_DOMAIN, payload=raw
    )
    await SignatureVerifier(keyset=keyset).verify(
        domain=MANIFEST_SIGNING_DOMAIN, payload=raw, signatures=signatures
    )

    _write_signed_manifest_files(dest, raw, serialize_signature_file(signatures))


def _write_signed_manifest_files(dest: Path, raw_manifest: bytes, raw_signature: bytes) -> None:
    """Write ``manifest.sig`` then ``manifest.json`` last, each atomically."""

    dest.mkdir(parents=True, exist_ok=True)

    sig_tmp = dest / f".manifest.sig.{os.getpid()}.tmp"
    sig_tmp.write_bytes(raw_signature)
    os.replace(sig_tmp, dest / "manifest.sig")

    manifest_tmp = dest / f".manifest.json.{os.getpid()}.tmp"
    manifest_tmp.write_bytes(raw_manifest)
    os.replace(manifest_tmp, dest / "manifest.json")


def _lstat_within(dest: Path, relative: str) -> os.stat_result | None:
    """lstat *relative* under *dest*, refusing any symlink in its components."""

    current = dest

    for index, part in enumerate(relative.split("/")):
        current = current / part

        try:
            info = os.lstat(current)

        except FileNotFoundError:
            return None

        if stat.S_ISLNK(info.st_mode):
            raise archive_rejected("destination path is a link", check="path", path=relative)

        if index < relative.count("/") and not stat.S_ISDIR(info.st_mode):
            return None

    return info


def _collect_blob_cleanup(dest: Path, blobs_rel: str) -> tuple[list[Path], list[Path]]:
    """Collect stale signed blob objects and object lists under *blobs_rel* safely."""

    dirs: list[Path] = []
    files: list[Path] = []
    blobs_stat = _lstat_within(dest, blobs_rel)

    if blobs_stat is None or not stat.S_ISDIR(blobs_stat.st_mode):
        return dirs, files

    with os.scandir(dest / blobs_rel) as entries:
        for entry in entries:
            route_rel = f"{blobs_rel}/{entry.name}"
            route_stat = _lstat_within(dest, route_rel)

            if route_stat is None or not stat.S_ISDIR(route_stat.st_mode):
                continue

            objects_rel = f"{route_rel}/objects"
            objects_stat = _lstat_within(dest, objects_rel)

            if objects_stat is not None and stat.S_ISDIR(objects_stat.st_mode):
                dirs.append(dest / objects_rel)

            list_rel = f"{route_rel}/objects.jsonl"
            list_stat = _lstat_within(dest, list_rel)

            if list_stat is not None and stat.S_ISREG(list_stat.st_mode):
                files.append(dest / list_rel)

    return dirs, files


def _collect_signed_cleanup(dest: Path) -> tuple[list[Path], list[Path]]:
    """Every stale signed object directory and object list under *dest*, link-checked."""

    dirs, files = _collect_blob_cleanup(dest, "blobs")
    tenants_stat = _lstat_within(dest, "tenants")

    if tenants_stat is not None and stat.S_ISDIR(tenants_stat.st_mode):
        with os.scandir(dest / "tenants") as entries:
            for entry in entries:
                section_rel = f"tenants/{entry.name}"
                section_stat = _lstat_within(dest, section_rel)

                if section_stat is None or not stat.S_ISDIR(section_stat.st_mode):
                    continue

                section_dirs, section_files = _collect_blob_cleanup(dest, f"{section_rel}/blobs")
                dirs.extend(section_dirs)
                files.extend(section_files)

    return dirs, files


_ARCHIVE_DATA_SUFFIXES = (".jsonl", ".jsonl.gz", ".jsonl.zst")
_ARCHIVE_INDEX_NAMES = frozenset({"index.jsonl", "index.jsonl.gz", "index.jsonl.zst"})


def _archive_entries(dest: Path, relative: str) -> list[tuple[str, os.stat_result]]:
    directory = dest / relative if relative else dest
    entries: list[tuple[str, os.stat_result]] = []

    with os.scandir(directory) as scanned:
        for entry in scanned:
            child_rel = f"{relative}/{entry.name}" if relative else entry.name
            info = _lstat_within(dest, child_rel)

            if info is None:  # pragma: no cover - raced away during validation
                continue

            entries.append((entry.name, info))

    return entries


def _reject_unowned(relative: str, reason: str) -> None:
    raise archive_rejected(
        f"destination contains an entry outside the archive layout: {reason}",
        check="path",
        path=relative,
    )


def _check_archive_blob_route(dest: Path, route_rel: str) -> None:
    for name, info in _archive_entries(dest, route_rel):
        rel = f"{route_rel}/{name}"

        if name == "objects":
            if not stat.S_ISDIR(info.st_mode):
                _reject_unowned(rel, "objects is not a directory")

            for object_name, object_info in _archive_entries(dest, rel):
                object_rel = f"{rel}/{object_name}"
                if not stat.S_ISREG(object_info.st_mode) or not _is_sha256_name(object_name):
                    _reject_unowned(object_rel, "object is not a SHA-256 file")

        elif name == "objects.jsonl" or name in _ARCHIVE_INDEX_NAMES:
            if not stat.S_ISREG(info.st_mode):
                _reject_unowned(rel, "archive file is not a regular file")

        else:
            _reject_unowned(rel, "unexpected blob route entry")


def _is_sha256_name(name: str) -> bool:
    return len(name) == 64 and all(char in "0123456789abcdef" for char in name)


def _check_archive_section(dest: Path, prefix: str, *, root: bool) -> None:
    for name, info in _archive_entries(dest, prefix):
        rel = f"{prefix}/{name}" if prefix else name

        if root and name in ("manifest.json", "manifest.sig"):
            if not stat.S_ISREG(info.st_mode):
                _reject_unowned(rel, "manifest is not a regular file")

        elif root and name == "specs":
            if not stat.S_ISDIR(info.st_mode):
                _reject_unowned(rel, "specs is not a directory")

            for spec_name, spec_info in _archive_entries(dest, rel):
                spec_rel = f"{rel}/{spec_name}"
                if not stat.S_ISREG(spec_info.st_mode) or not spec_name.endswith(".json"):
                    _reject_unowned(spec_rel, "unexpected spec entry")

        elif name in ("documents", "counters"):
            if not stat.S_ISDIR(info.st_mode):
                _reject_unowned(rel, f"{name} is not a directory")

            for file_name, file_info in _archive_entries(dest, rel):
                file_rel = f"{rel}/{file_name}"
                if not stat.S_ISREG(file_info.st_mode) or not file_name.endswith(
                    _ARCHIVE_DATA_SUFFIXES
                ):
                    _reject_unowned(file_rel, "unexpected data file")

        elif name == "graph":
            if not stat.S_ISDIR(info.st_mode):
                _reject_unowned(rel, "graph is not a directory")

            for module_name, module_info in _archive_entries(dest, rel):
                module_rel = f"{rel}/{module_name}"
                if not stat.S_ISDIR(module_info.st_mode):
                    _reject_unowned(module_rel, "graph module is not a directory")

                for kind_name, kind_info in _archive_entries(dest, module_rel):
                    kind_rel = f"{module_rel}/{kind_name}"
                    if kind_name not in ("nodes", "edges") or not stat.S_ISDIR(kind_info.st_mode):
                        _reject_unowned(kind_rel, "unexpected graph kind directory")

                    for file_name, file_info in _archive_entries(dest, kind_rel):
                        file_rel = f"{kind_rel}/{file_name}"
                        if not stat.S_ISREG(file_info.st_mode) or not file_name.endswith(
                            _ARCHIVE_DATA_SUFFIXES
                        ):
                            _reject_unowned(file_rel, "unexpected graph data file")

        elif name == "blobs":
            if not stat.S_ISDIR(info.st_mode):
                _reject_unowned(rel, "blobs is not a directory")

            for route_name, route_info in _archive_entries(dest, rel):
                route_rel = f"{rel}/{route_name}"
                if not stat.S_ISDIR(route_info.st_mode):
                    _reject_unowned(route_rel, "blob route is not a directory")
                _check_archive_blob_route(dest, route_rel)

        elif root and name == "tenants":
            if not stat.S_ISDIR(info.st_mode):
                _reject_unowned(rel, "tenants is not a directory")

            for section_name, section_info in _archive_entries(dest, rel):
                section_rel = f"{rel}/{section_name}"
                if not stat.S_ISDIR(section_info.st_mode):
                    _reject_unowned(section_rel, "tenant section is not a directory")
                _check_archive_section(dest, section_rel, root=False)

        else:
            _reject_unowned(rel, "unexpected destination entry")


def _assert_archive_layout(dest: Path) -> None:
    """Refuse a nonempty destination holding anything outside the archive layout."""

    _check_archive_section(dest, "", root=True)


def _prepare_signed_staging(dest: Path) -> Path:
    """Validate an existing destination and create a 0700 staging sibling for replacement."""

    parent = dest.parent
    parent.mkdir(parents=True, exist_ok=True)

    if os.path.lexists(dest):
        assert_archive_root(dest)
        _collect_signed_cleanup(dest)
        _assert_archive_layout(dest)

    staging = Path(tempfile.mkdtemp(prefix=f".{dest.name}.staging-", dir=parent))
    assert_archive_root(staging)
    return staging


def _discard_staging(staging: Path) -> None:
    try:
        info = os.lstat(staging)
    except FileNotFoundError:
        return

    if stat.S_ISLNK(info.st_mode):
        staging.unlink()
    elif stat.S_ISDIR(info.st_mode):
        shutil.rmtree(staging)


def _publish_signed_staging(staging: Path, dest: Path) -> None:
    """Replace *dest* with the completed *staging* archive, preserving the old until swap."""

    if not os.path.lexists(dest):
        os.replace(staging, dest)
        return

    backup = staging.with_name(f".{dest.name}.old-{uuid4().hex}")
    os.replace(dest, backup)

    try:
        os.replace(staging, dest)
    except BaseException:
        os.replace(backup, dest)
        raise

    shutil.rmtree(backup)


def _clear_format2_stale(dest: Path) -> None:
    """Clear format-3 selectors/inventories a prior signed export left in *dest*."""

    _dirs, files = _collect_signed_cleanup(dest)

    for path in files:
        path.unlink()

    sig = dest / "manifest.sig"

    try:
        sig_stat = os.lstat(sig)

    except FileNotFoundError:
        return

    if stat.S_ISREG(sig_stat.st_mode) or stat.S_ISLNK(sig_stat.st_mode):
        sig.unlink()
