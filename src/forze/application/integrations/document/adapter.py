"""Document adapter orchestrating query/command ports over gateways."""

from collections.abc import Callable, Sequence
from functools import cached_property
from uuid import UUID

import attrs
from pydantic import BaseModel

from forze.application.contracts.document import (
    DocumentCommandPort,
    DocumentQueryPort,
    DocumentSpec,
    validate_query_parameters,
)
from forze.application.contracts.document.gateways import (
    DocumentReadGatewayPort,
    DocumentWriteGatewayPort,
)
from forze.application.contracts.domain import DomainEventDispatcherPort, drain_domain_events
from forze.application.contracts.querying import (
    QuerySortExpression,
    read_fields_for_model,
    resolve_effective_sorts,
)
from forze.base.exceptions import exc
from forze.base.primitives import clamp

from ..._logger import logger
from ._base import DocumentNotFoundTagging
from ._command import DocumentCommandMixin
from ._limits import (
    DEFAULT_MAX_CHUNKED_COMMAND_PAGES,
    DEFAULT_MAX_SCAN_PAGES,
    DEFAULT_MAX_STREAM_PAGES,
    MAX_BATCH_SIZE,
    MAX_STREAM_CHUNK_SIZE,
    MIN_BATCH_SIZE,
    MIN_STREAM_CHUNK_SIZE,
)
from ._query import DocumentQueryMixin
from ._types import C, D, R, U
from .cache import DocumentCache, defer_cache_fill

# ----------------------- #


@attrs.define(slots=True, kw_only=True, frozen=True)
class DocumentAdapter(
    DocumentNotFoundTagging,
    DocumentQueryMixin[R],
    DocumentCommandMixin[R, D, C, U],
    DocumentQueryPort[R],
    DocumentCommandPort[R, D, C, U],
):
    """Orchestrate document query/command ports over pluggable persistence gateways.

    MRO places :class:`~._query.DocumentQueryMixin` before
    :class:`~._command.DocumentCommandMixin` so command helpers (e.g.
    :meth:`~._command.DocumentCommandMixin.update_matching_strict`) can call
    :meth:`~._query.DocumentQueryMixin.project_many`.
    """

    spec: DocumentSpec[R, D, C, U]
    read_gw: DocumentReadGatewayPort[R]
    write_gw: DocumentWriteGatewayPort[D, C, U] | None = attrs.field(default=None)
    document_cache: DocumentCache[R]
    batch_size: int = 200
    set_based_batch_size: int = 2_000
    """Rows per chunk of a set-based ``upsert_many``. Its statements cost per statement rather
    than per row, so it takes far larger chunks than :attr:`batch_size`."""

    enforce_primary_key_cursor_sort: bool = False

    max_scan_pages: int | None = DEFAULT_MAX_SCAN_PAGES  # type: ignore[override]
    """Max batches a read without ``limit`` fetches; ``None`` for unlimited."""

    max_stream_pages: int | None = DEFAULT_MAX_STREAM_PAGES  # type: ignore[override]
    """Max cursor pages per stream; ``None`` for unlimited."""

    max_chunked_command_pages: int | None = DEFAULT_MAX_CHUNKED_COMMAND_PAGES  # type: ignore[override]
    """Max pages for :meth:`update_matching_strict`; ``None`` for unlimited."""

    dispatcher_provider: Callable[[], DomainEventDispatcherPort | None] = attrs.field(
        default=lambda: None
    )
    """Resolve the in-process domain-event dispatcher (or ``None`` when unregistered).

    Injected by the integration factory from ``ctx.domain()``; defaults to a no-op so a
    non-aggregate document never requires a dispatcher.
    """

    # ....................... #

    def with_parameters(self, params: BaseModel) -> "DocumentAdapter[R, D, C, U]":
        """Bind typed query parameters (default: validate the contract, then fail closed).

        Validates *params* against the spec's ``query_params`` contract, then refuses — a backend
        that can apply query parameters (as query-scoped session settings the relation reads)
        overrides this to return a param-bound clone. The default keeps unsupporting backends
        honest: they reject the call instead of silently ignoring the parameters.
        """

        validate_query_parameters(self.spec, params)
        raise exc.precondition(
            f"Document route {str(self.spec.name)!r}: this backend does not support query "
            "parameters.",
            code="query_parameters_unsupported",
        )

    # ....................... #

    def __attrs_post_init__(self) -> None:
        """Check compatibility of document cache with read gateway and specification."""

        if self.document_cache.read_model_type is not self.read_gw.model_type:
            raise exc.configuration(
                "Document document cache read model type mismatches read gateway model type."
            )

        if self.document_cache.document_name != self.spec.name:
            raise exc.configuration(
                "Document document cache name mismatches document specification name."
            )

        for name in ("batch_size", "set_based_batch_size"):
            size = getattr(self, name)

            if not MIN_BATCH_SIZE <= size <= MAX_BATCH_SIZE:
                raise exc.configuration(
                    f"{name} must be between {MIN_BATCH_SIZE} and {MAX_BATCH_SIZE}, got {size}."
                )

    # ....................... #

    @property
    def tenant_aware(self) -> bool:
        """Whether the backing storage partitions rows by tenant.

        Simply returns ``self.read_gw.tenant_aware``; this property performs no
        validation itself. When a ``write_gw`` is present, read/write tenant-awareness
        consistency is enforced separately by
        :func:`~forze.application.integrations.document.hydration.validate_read_write_gateway_compat`,
        so the read gateway's value reflects the adapter as a whole.
        """

        return self.read_gw.tenant_aware

    # ....................... #

    @cached_property
    def hydrate_from_write(self) -> bool:  # type: ignore[override]
        """Whether reads hydrate missing domain state from the write model.

        Computed once on first access via :meth:`_compute_hydrate_from_write`;
        subclasses override that hook (default ``False``)."""

        return self._compute_hydrate_from_write()

    # ....................... #

    def _compute_hydrate_from_write(self) -> bool:
        """Hook for backends that can hydrate reads from the write model."""

        return False

    # ....................... #

    @cached_property
    def _read_fields(self) -> frozenset[str]:  # type: ignore[override]
        return read_fields_for_model(self.spec.read)

    # ....................... #

    def _resolve_sorts(
        self,
        sorts: QuerySortExpression | None,
    ) -> QuerySortExpression:
        return resolve_effective_sorts(
            sorts=sorts,
            default_sort=self.spec.default_sort,
            read_fields=self._read_fields,
            spec_name=self.spec.name,
            model=self.spec.read,
        )

    # ....................... #

    @cached_property
    def eff_batch_size(self) -> int:  # type: ignore[override]
        # Bounds are enforced at construction (see ``__attrs_post_init__``), so a
        # resolved adapter always carries a legal ``batch_size``.
        return self.batch_size

    # ....................... #

    def _eff_stream_chunk_size(self, chunk_size: int) -> int:
        effective = clamp(chunk_size, MIN_STREAM_CHUNK_SIZE, MAX_STREAM_CHUNK_SIZE)

        if effective != chunk_size:
            logger.warning(
                "Stream chunk size %d out of bounds [%d, %d]; clamped to %d",
                chunk_size,
                MIN_STREAM_CHUNK_SIZE,
                MAX_STREAM_CHUNK_SIZE,
                effective,
            )

        return effective

    # ....................... #

    async def _to_read(self, domain: D | None, *, pk: UUID | None = None) -> R:
        if self.hydrate_from_write and domain is not None:
            return self.read_gw.read_codec.transform(domain)

        doc_pk = domain.id if domain is not None else pk

        if doc_pk is None:
            raise exc.internal(
                "Cannot load read model after write: domain row missing and no primary key.",
                code="document_hydration_failed",
            )

        return await self.read_gw.get(doc_pk)

    # ....................... #

    async def _to_read_many(
        self,
        domains: Sequence[D | None],
        *,
        pks: Sequence[UUID] | None = None,
    ) -> Sequence[R]:
        if not domains:
            if pks:
                return await self.read_gw.get_many(list(pks))

            return []

        if self.hydrate_from_write and all(d is not None for d in domains):
            return self.read_gw.read_codec.transform_many(domains)  # type: ignore[arg-type]

        if pks is not None and len(pks) != len(domains):
            raise exc.internal(
                "Primary keys length must match domain rows for read-back.",
                code="document_hydration_failed",
            )

        keys: list[UUID] = []

        for i, domain in enumerate(domains):
            if domain is not None:
                keys.append(domain.id)
            elif pks is not None:
                keys.append(pks[i])
            else:
                raise exc.internal(
                    "Cannot load read models after write: domain row missing and no primary key.",
                    code="document_hydration_failed",
                )

        return await self.read_gw.get_many(keys)

    # ....................... #

    def _require_write(self) -> DocumentWriteGatewayPort[D, C, U]:
        if self.write_gw is None:
            raise exc.configuration("Write gateway is not configured")

        return self.write_gw

    # ....................... #

    async def _finalize_single_write(
        self,
        domain: D,
        *,
        return_new: bool,
        pk: UUID | None = None,
    ) -> R | None:
        await drain_domain_events(
            [domain],
            dispatcher_provider=lambda: self.dispatcher_provider(),
            document_name=self.spec.name,
        )

        if not return_new:
            return None

        res = await self._to_read(domain, pk=pk)

        await defer_cache_fill(
            self.document_cache,
            (getattr(res, "id", ""),),
            lambda _kept: self.document_cache.set_one(res),
        )

        return res

    # ....................... #

    async def _finalize_bulk_write(
        self,
        domains: Sequence[D],
        *,
        return_new: bool,
        pks: Sequence[UUID] | None = None,
    ) -> Sequence[R] | None:
        await drain_domain_events(
            domains,
            dispatcher_provider=lambda: self.dispatcher_provider(),
            document_name=self.spec.name,
        )

        if not return_new:
            return None

        res = await self._to_read_many(domains, pks=pks)
        await defer_cache_fill(
            self.document_cache,
            [getattr(x, "id", "") for x in res],
            lambda kept: self.document_cache.set_many([res[i] for i in kept]),
        )

        return res
