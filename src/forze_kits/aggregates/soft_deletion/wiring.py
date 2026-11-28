"""Reusable soft-delete wiring: read-side exclusion, delete/restore ops, optional purge.

The `soft_deletion` package already ships the DELETE/RESTORE ops (`build_soft_deletion_registry`)
and the `is_deleted` mixins. The gaps this closes — the reusable core of stored_file's soft-delete,
generalized to any aggregate on the mixin — are:

* **read-side exclusion**: the generated LIST family filters out soft-deleted rows (`is_deleted`
  merged into every list op's filter), and GET 404s a soft-deleted row instead of returning it
  (or, with ``get_deleted="read"``, returns it flagged);
* **optional purge**: an after-commit hook run when a row is soft-deleted (e.g. drop its blob).

Read exclusion for LIST rides the document factory's **mapper** seam, so it is applied at *build*
time (``build_document_registry(spec, mappers=wiring.read_mappers())``); the ops-merge, GET
override, and purge are applied *after* build (``wiring.bind(reg, tx_route=…)``). Requires the
domain + update command on the ``is_deleted`` mixins (a type precondition, not magic).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, Any, Final, Literal, cast, final, get_args

import attrs
from pydantic import BaseModel

from forze.application.contracts.execution import (
    Handler,
    OnSuccess,
    OnSuccessFactory,
    OnSuccessStep,
)
from forze.application.contracts.mapping import Mapper
from forze.application.contracts.querying import QueryFilterExpression
from forze.application.execution.operations.registry import OperationRegistry
from forze.base.exceptions import exc
from forze.base.primitives import StrKey, StrKeyNamespace
from forze_kits.aggregates.document.dto import DocumentIdDTO
from forze_kits.aggregates.document.operations import DocumentKernelOp
from forze_kits.aggregates.document.value_objects import DocumentMappers
from forze_kits.domain.soft_deletion.constants import SOFT_DELETE_FIELD
from forze_kits.mapping import compose_mapper_factories

from .factories import build_soft_deletion_registry
from .operations import SoftDeletionKernelOp

if TYPE_CHECKING:
    from forze.application.contracts.document import DocumentQueryPort, DocumentSpec
    from forze.application.execution.context import ExecutionContext

# ----------------------- #

PurgeHook = Callable[["ExecutionContext", Any], Awaitable[None]]
"""After-commit purge: ``(ctx, soft_deleted_read_model) -> None``, run when a row is deleted."""

_PURGE_STEP_ID: Final[StrKey] = "soft_delete_purge"

GetDeleted = Literal["not_found", "read"]
"""What GET answers for a soft-deleted row: ``"not_found"`` (404) or ``"read"`` (the row, flagged)."""

ListDeleted = Literal["hidden", "on_filter"]
"""Whether a list may return soft-deleted rows: ``"hidden"`` (never) or ``"on_filter"`` (when its
filter names ``is_deleted`` itself)."""


def _exclusion() -> QueryFilterExpression:
    """A fresh ``is_deleted == False`` equality predicate (never a shared mutable)."""

    return {"$values": {SOFT_DELETE_FIELD: False}}


def _merge_exclusion(filters: QueryFilterExpression | None) -> QueryFilterExpression:
    """Conjoin the soft-deleted exclusion with the caller's *filters* (if any)."""

    if filters is None:
        return _exclusion()

    return {"$and": [_exclusion(), filters]}


def exclude_soft_deleted_mapper(ctx: ExecutionContext) -> Mapper[Any, Any]:
    """A request mapper that conjoins the soft-deleted exclusion into ``filters``.

    Shape-agnostic across every ``filters``-carrying request DTO: one mapper serves the
    document LIST family (LIST / RAW_LIST / LIST_CURSOR / RAW_LIST_CURSOR / AGG_LIST) and
    the search request DTOs alike.
    """

    async def _map(source: Any) -> Any:
        return source.model_copy(update={"filters": _merge_exclusion(source.filters)})

    return _map


def _names_soft_delete_field(filters: object) -> bool:
    """Whether *filters* constrains ``is_deleted`` anywhere: a ``$values`` key, either side of a
    ``$fields`` compare, at any depth of ``$and`` / ``$or`` / ``$not``. A key inside an element
    quantifier (``$any`` …) names the element's field, not the row's, so it does not count."""

    if not isinstance(filters, Mapping):
        return False

    tree = cast(Mapping[str, Any], filters)
    values = tree.get("$values")

    if isinstance(values, Mapping) and SOFT_DELETE_FIELD in values:
        return True

    fields = tree.get("$fields")

    if isinstance(fields, Mapping):
        for left, right in cast(Mapping[str, Any], fields).items():
            rights = (
                cast(Mapping[str, Any], right).values() if isinstance(right, Mapping) else [right]
            )

            if left == SOFT_DELETE_FIELD or SOFT_DELETE_FIELD in rights:
                return True

    nested = [*tree.get("$and", ()), *tree.get("$or", ()), tree.get("$not")]

    return any(_names_soft_delete_field(node) for node in nested)


def exclude_soft_deleted_unless_filtered_mapper(ctx: ExecutionContext) -> Mapper[Any, Any]:
    """:func:`exclude_soft_deleted_mapper`, except for a request whose ``filters`` name
    ``is_deleted`` themselves, which passes as it is — how a trash screen lists the rows it can
    restore. Every other list still hides them."""

    exclude = exclude_soft_deleted_mapper(ctx)

    async def _map(source: Any) -> Any:
        return source if _names_soft_delete_field(source.filters) else await exclude(source)

    return _map


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class SoftDeleteAwareGet[R: BaseModel](Handler[DocumentIdDTO, R]):
    """GET that rejects a soft-deleted row — the read-side exclusion for fetch-by-id.

    Post-reads the ``is_deleted`` flag off the returned read model (``getattr`` — inert when the
    read model does not expose it, in which case only LIST excludes at the column). Mirrors
    stored_file's ``ensure_readable``.
    """

    doc: DocumentQueryPort[R]
    """Document query port for the guarded get."""

    # ....................... #

    async def __call__(self, args: DocumentIdDTO) -> R:
        row = await self.doc.get(pk=args.id)

        if getattr(row, SOFT_DELETE_FIELD, False):
            raise exc.not_found("Document was deleted")

        return row


# ....................... #


def _purge_factory(purge: PurgeHook) -> OnSuccessFactory:
    def _factory(ctx: ExecutionContext) -> OnSuccess[Any, Any]:
        async def _hook(args: Any, result: Any) -> None:
            await purge(ctx, result)

        return _hook

    return _factory


# ....................... #


@final
@attrs.frozen(kw_only=True)
class SoftDeleteWiring:
    """The reusable soft-delete wiring for one document aggregate, emitted as separate artifacts.

    :meth:`read_mappers` feeds the document factory at build time (LIST exclusion); :meth:`bind`
    is applied after build (merges DELETE/RESTORE, overrides GET, attaches the optional purge).
    """

    spec: DocumentSpec[Any, Any, Any, Any]
    """The soft-deletable document aggregate (domain + update cmd on the ``is_deleted`` mixin)."""

    purge: PurgeHook | None = None
    """Optional after-commit purge run when a row is soft-deleted."""

    get_deleted: GetDeleted = "not_found"
    """What GET answers for a soft-deleted row. ``"not_found"`` (default) answers 404, as if the row
    were gone; ``"read"`` returns it with ``is_deleted`` set, so a reference to it still resolves,
    and needs the read model to expose a stored ``is_deleted``. The list operations exclude it
    either way, unless :attr:`list_deleted` lets a filter ask for it."""

    list_deleted: ListDeleted = "hidden"
    """Whether a list returns soft-deleted rows. ``"hidden"`` (default) leaves them out of every
    list; ``"on_filter"`` leaves a list whose filter names ``is_deleted`` itself as it is, so
    ``{"$values": {"is_deleted": True}}`` lists the rows a restore can bring back, while every
    other list still hides them."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.get_deleted not in get_args(GetDeleted):
            raise exc.configuration(
                f"get_deleted must be one of {list(get_args(GetDeleted))}, "
                f"not {self.get_deleted!r}."
            )

        if self.list_deleted not in get_args(ListDeleted):
            raise exc.configuration(
                f"list_deleted must be one of {list(get_args(ListDeleted))}, "
                f"not {self.list_deleted!r}."
            )

        # A lenient flag is hydrated from its default, so it would read False on a deleted row.
        if self.get_deleted == "read" and (
            SOFT_DELETE_FIELD not in self.spec.read.model_fields
            or SOFT_DELETE_FIELD in self.spec.resolved_lenient_read_fields
        ):
            raise exc.configuration(
                f"get_deleted='read' on {self.spec.name!r} returns soft-deleted rows, so its read "
                f"model must expose a stored {SOFT_DELETE_FIELD!r}; without it a client cannot "
                "tell a deleted row from a live one.",
            )

    # ....................... #

    def read_mappers(
        self, base: DocumentMappers[Any, Any, Any, Any] | None = None
    ) -> DocumentMappers[Any, Any, Any, Any]:
        """List mappers that exclude soft-deleted rows — pass to ``build_document_registry``.

        Runs the exclusion *after* each list-family mapper *base* already carries rather than
        replacing it, so a caller's own restriction still applies; create/update mappers are
        preserved. With ``list_deleted="on_filter"`` a filter naming ``is_deleted`` passes as it is.
        """

        base = base if base is not None else DocumentMappers()
        exclude = (
            exclude_soft_deleted_unless_filtered_mapper
            if self.list_deleted == "on_filter"
            else exclude_soft_deleted_mapper
        )

        return attrs.evolve(
            base,
            list=compose_mapper_factories(base.list, exclude),
            projected_list=compose_mapper_factories(base.projected_list, exclude),
            cursor_list=compose_mapper_factories(base.cursor_list, exclude),
            projected_cursor_list=compose_mapper_factories(base.projected_cursor_list, exclude),
            aggregated_list=compose_mapper_factories(base.aggregated_list, exclude),
        )

    # ....................... #

    def ops(self, *, ns: StrKeyNamespace | None = None) -> OperationRegistry:
        """The DELETE + RESTORE ops (empty when the spec is not update-capable)."""

        return build_soft_deletion_registry(self.spec, ns=ns)

    # ....................... #

    def bind(
        self,
        reg: OperationRegistry,
        *,
        tx_route: StrKey = "default",
        ns: StrKeyNamespace | None = None,
    ) -> OperationRegistry:
        """Merge DELETE/RESTORE, override GET per :attr:`get_deleted`, attach the optional purge.

        The purge is an after-commit best-effort hook on DELETE — the delete row commits, then the
        purge runs (a failure is logged, not raised); it makes DELETE transactional on *tx_route*.
        """

        ns = ns or self.spec.default_namespace
        reg = type(reg).merge(reg, build_soft_deletion_registry(self.spec, ns=ns))

        get_key = ns.key(DocumentKernelOp.GET)
        if self.get_deleted == "not_found" and get_key in reg.operation_keys():
            spec = self.spec
            reg = reg.set_handler(
                get_key,
                lambda ctx: SoftDeleteAwareGet(doc=ctx.doc.query(spec)),
                override=True,
            )

        if self.purge is not None:
            reg = (
                reg.bind(ns.key(SoftDeletionKernelOp.DELETE))
                .bind_tx()
                .set_route(tx_route)
                .after_commit(OnSuccessStep(id=_PURGE_STEP_ID, factory=_purge_factory(self.purge)))
                .finish(deep=True)
            )

        return reg


# ....................... #


def soft_delete_wiring(
    spec: DocumentSpec[Any, Any, Any, Any],
    *,
    purge: PurgeHook | None = None,
    get_deleted: GetDeleted = "not_found",
    list_deleted: ListDeleted = "hidden",
) -> SoftDeleteWiring:
    """Build the reusable soft-delete wiring for *spec* (read exclusion + delete/restore + purge).

    :param get_deleted: What GET answers for a soft-deleted row (see
        :attr:`SoftDeleteWiring.get_deleted`).
    :param list_deleted: Whether a list returns soft-deleted rows its filter asks for (see
        :attr:`SoftDeleteWiring.list_deleted`).
    """

    return SoftDeleteWiring(
        spec=spec, purge=purge, get_deleted=get_deleted, list_deleted=list_deleted
    )
