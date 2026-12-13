"""Reusable versioned-facts wiring: current-only reads, the correction command, lineage reads.

The read side is the half that makes the kit worth having. Every generated LIST filters
``is_current = true`` and GET 404s a superseded row, so an aggregate that opted into correction
lineage reads like an aggregate that never had it — the chain is reachable only by asking for it.

Read exclusion for LIST rides the document factory's **mapper** seam, so it is applied at *build*
time (``build_document_registry(spec, mappers=wiring.read_mappers())``); the ops-merge and the GET
override are applied *after* build (``wiring.bind(reg)``). Requires the domain + update command on
the versioning mixins (a type precondition, not magic).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final, final

import attrs
from pydantic import BaseModel

from forze.application.contracts.execution import Handler
from forze.application.contracts.mapping import Mapper, MapperFactory
from forze.application.contracts.querying import QueryFilterExpression
from forze.application.execution.operations.registry import OperationRegistry
from forze.base.exceptions import exc
from forze.base.primitives import StrKey, StrKeyNamespace
from forze.base.serialization import stored_field_names_for
from forze_kits.aggregates.document.dto import DocumentIdDTO
from forze_kits.aggregates.document.operations import DocumentKernelOp
from forze_kits.aggregates.document.value_objects import DocumentDTOs, DocumentMappers
from forze_kits.domain.soft_deletion.constants import SOFT_DELETE_FIELD
from forze_kits.domain.versioned.constants import (
    IS_CURRENT_FIELD,
    ROOT_ID_FIELD,
    SUPERSEDED_AT_FIELD,
    SUPERSEDES_ID_FIELD,
    VERSION_FIELD,
)
from forze_kits.mapping import PydanticPipelineMapperFactory, compose_mapper_factories

from .factories import build_versioned_registry
from .handlers import SeedFirstVersion
from .operations import VersionedKernelOp
from .policy import VersionedPolicy

if TYPE_CHECKING:
    from forze.application.contracts.document import DocumentQueryPort, DocumentSpec
    from forze.application.execution.context import ExecutionContext

# ----------------------- #


_REQUIRED_READ_FIELDS: Final = (
    ROOT_ID_FIELD,
    VERSION_FIELD,
    SUPERSEDES_ID_FIELD,
    IS_CURRENT_FIELD,
    SUPERSEDED_AT_FIELD,
)
"""What the read side and the correction command read off a versioned aggregate's read model."""

_KIT_OWNED_FIELDS: Final = frozenset(_REQUIRED_READ_FIELDS)
"""Lineage fields the kit fills on every write, so their absence from a read model is its own
refusal above rather than a carrying problem."""


def _current_only() -> QueryFilterExpression:
    """A fresh ``is_current == True`` equality predicate (never a shared mutable)."""

    return {"$values": {IS_CURRENT_FIELD: True}}


def _merge_current(filters: QueryFilterExpression | None) -> QueryFilterExpression:
    """Conjoin the current-version restriction with the caller's *filters* (if any)."""

    if filters is None:
        return _current_only()

    return {"$and": [_current_only(), filters]}


def _without_lineage(inner: MapperFactory[Any, Any]) -> MapperFactory[Any, Any]:
    """An update mapper that drops the lineage fields from the command *inner* produces.

    The update command carries ``is_current`` and ``superseded_at`` because the kit's own retire
    write needs them, and that command is also what the generated ``UPDATE`` writes — so without
    this a caller can retire the only version of a fact through an ordinary update, leaving no
    current version, no successor and no correction record. Which is the thing the aggregate
    exists to make impossible.

    Stripped from the *output*, after an author's mapper: stripping its input would leave a
    mapper free to set them itself. Dropped rather than refused: a patch that happens to carry a
    default is not an attack, and a caller cannot tell which fields a kit reserves. The
    correction command writes through the port directly, so it is unaffected.

    Rebuilt without validating: the command is a mapper's validated output, and validating it
    again would re-key it through its aliases (dropping every aliased field) and run its
    validators a second time.
    """

    def _factory(ctx: ExecutionContext) -> Mapper[Any, Any]:
        mapper = inner(ctx)

        async def _map(source: Any) -> Any:
            cmd = await mapper(source)
            reserved = _KIT_OWNED_FIELDS & cmd.model_fields_set

            if not reserved:
                return cmd

            # Left out, the reserved fields take their defaults and read as unset. Keyed as
            # ``model_construct`` looks them up, alias first, so no value lands on a field whose
            # alias is another field's name.
            fields = type(cmd).model_fields

            return type(cmd).model_construct(
                _fields_set=cmd.model_fields_set - reserved,
                **{
                    fields[name].alias or name: value for name, value in cmd if name not in reserved
                },
            )

        return _map

    return _factory


# ....................... #


def _after(base: Any) -> Any:
    """A mapper factory running *base* first, then the current-version restriction.

    Composition rather than replacement, because the list-family mapper slots are shared: the
    soft-deletion arm installs its exclusion on the same ones, and a kit declaring both must
    apply both.
    """

    return compose_mapper_factories(base, current_versions_only_mapper)


# ....................... #


def current_versions_only_mapper(ctx: ExecutionContext) -> Mapper[Any, Any]:
    """A request mapper that conjoins the current-version restriction into ``filters``.

    Shape-agnostic across every ``filters``-carrying request DTO, so one mapper serves the whole
    document LIST family and the search request DTOs alike.
    """

    async def _map(source: Any) -> Any:
        return source.model_copy(update={"filters": _merge_current(source.filters)})

    return _map


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class CurrentVersionGet[R: BaseModel](Handler[DocumentIdDTO, R]):
    """GET that rejects a superseded version — the read-side restriction for fetch-by-id.

    A superseded row is still addressable, which is the point of correcting rather than
    overwriting; what it is not is the answer to "give me this fact". Reaching an old version is
    what ``history`` and ``as_of`` are for, and both name the fact rather than the version.

    Also rejects a soft-deleted row, because this handler *replaces* the one soft-delete
    installs rather than running after it — an aggregate composing both arms would otherwise
    serve deleted rows, with nothing in either arm's own tests to show it.
    """

    doc: DocumentQueryPort[R]
    """Document query port for the guarded get."""

    soft_deleted: bool = False
    """Whether to refuse a soft-deleted row: soft deletion is wired on this aggregate and its GET
    answers 404 for a deleted row (``get_deleted="not_found"``).

    Off by default, because ``is_deleted`` is an ordinary field name a domain may use for
    something of its own — refusing a row for carrying it would be this handler inventing a
    lifecycle the author did not declare."""

    # ....................... #

    async def __call__(self, args: DocumentIdDTO) -> R:
        row = await self.doc.get(pk=args.id)

        # Fail closed on a read model that does not expose the flag: `versioned_wiring` refuses
        # to build one, so this default is unreachable rather than lenient — and were it
        # reachable, serving a row whose currency cannot be established is the wrong answer.
        if not getattr(row, IS_CURRENT_FIELD, False):
            raise exc.not_found(
                "This version of the fact was superseded — read the fact's current version, or "
                "its history.",
            )

        # Soft deletion, when the aggregate composes both. This override replaces the one
        # soft-delete installed, so without re-checking here the guard is silently dropped and a
        # deleted row is served — the two arms agree on GET and only the last one to bind runs.
        if self.soft_deleted and getattr(row, SOFT_DELETE_FIELD, False):
            raise exc.not_found("Document was deleted")

        return row


# ....................... #


@final
@attrs.frozen(kw_only=True)
class VersionedWiring:
    """The reusable versioned-facts wiring for one document aggregate.

    :meth:`read_mappers` feeds the document factory at build time (LIST restriction); :meth:`bind`
    is applied after build (merges CORRECT/HISTORY/AS_OF, overrides GET).
    """

    spec: DocumentSpec[Any, Any, Any, Any]
    """The versioned document aggregate (domain + update cmd on the versioning mixins)."""

    policy: VersionedPolicy
    """Where correction records are stored."""

    soft_deleted: bool = False
    """Whether the aggregate also composes soft deletion with a GET that 404s a deleted row, so
    the GET guard checks its flag."""

    dtos: DocumentDTOs[Any, Any, Any] | None = None
    """Inbound DTOs, when they are not the spec's own commands."""

    create_mapper: MapperFactory[Any, Any] | None = None
    """The author's create mapper, which the first-version CREATE maps through when given."""

    update_mapper: MapperFactory[Any, Any] | None = None
    """The author's update mapper. :meth:`mappers` hands it to ``UPDATE`` and :meth:`ops` to
    ``CORRECT``, so both read an inbound DTO the same way — declared here, once, rather than on
    the mappers passed to :meth:`mappers`."""

    # ....................... #

    def _update_mapping(self, author: MapperFactory[Any, Any] | None) -> MapperFactory[Any, Any]:
        """*author*, or the inbound DTO validated into the update command, lineage stripped."""

        if author is None:
            write = self.spec.write

            if write is None:
                raise exc.internal("A versioned update mapping needs a writable spec.")

            update_cmd = write["update_cmd"]  # pyright: ignore[reportTypedDictNotRequiredAccess]
            update_dto = (
                self.dtos.update
                if self.dtos is not None and self.dtos.update is not None
                else update_cmd
            )
            author = PydanticPipelineMapperFactory(in_=update_dto, out=update_cmd)

        return _without_lineage(author)

    # ....................... #

    def mappers(
        self, base: DocumentMappers[Any, Any, Any, Any] | None = None
    ) -> DocumentMappers[Any, Any, Any, Any]:
        """The document factory's mappers, with what versioning adds to them.

        Two things: the list family restricts reads to current versions, and the update command
        drops lineage fields a caller supplied.

        Runs *after* whatever mapper *base* already carries rather than replacing it: an
        aggregate composing soft deletion has an exclusion mapper on the same slot, and
        overwriting it lists rows that are current and deleted. Each mapper conjoins into the
        filter the previous one produced, so the restrictions accumulate.
        """

        base = base if base is not None else DocumentMappers()

        # One source for each: CREATE is overridden by :meth:`bind` and CORRECT built by
        # :meth:`ops` from the wiring's own mappers, so a different one on *base* would map one
        # operation and silently not the other.
        for slot, own in (("create", self.create_mapper), ("update", self.update_mapper)):
            if getattr(base, slot) not in (None, own):
                raise exc.configuration(
                    f"Pass the {slot} mapper to versioned_wiring({slot}_mapper=...), not to "
                    "mappers(): the versioned operations are built from the wiring's own.",
                )

        return attrs.evolve(
            base,
            update=(
                self._update_mapping(self.update_mapper)
                if self.spec.supports_update()
                else base.update
            ),
            list=_after(base.list),
            projected_list=_after(base.projected_list),
            cursor_list=_after(base.cursor_list),
            projected_cursor_list=_after(base.projected_cursor_list),
            aggregated_list=_after(base.aggregated_list),
        )

    # ....................... #

    def ops(self, *, ns: StrKeyNamespace | None = None) -> OperationRegistry:
        """The CORRECT + HISTORY + AS_OF ops (empty when the spec is not update-capable)."""

        return build_versioned_registry(
            self.spec,
            self.policy,
            dtos=self.dtos,
            update_mapper=(
                self._update_mapping(self.update_mapper) if self.spec.supports_update() else None
            ),
            ns=ns,
        )

    # ....................... #

    def bind(
        self,
        reg: OperationRegistry,
        *,
        tx_route: StrKey = "default",
        ns: StrKeyNamespace | None = None,
    ) -> OperationRegistry:
        """Merge the lineage ops and override the two document ops versioning changes.

        CREATE becomes a first-version insert and GET rejects a superseded row — both override
        an operation the document factory already registered, which is why they are applied here
        rather than merged. CORRECT runs in one transaction on *tx_route*.
        """

        ns = ns or self.spec.default_namespace
        spec = self.spec
        reg = type(reg).merge(reg, self.ops(ns=ns))

        correct_key = ns.key(VersionedKernelOp.CORRECT)

        if correct_key in reg.operation_keys():
            # The correction writes four times across two aggregates; without one transaction a
            # failure between them leaves a fact with two current versions or none.
            reg = reg.bind(correct_key).bind_tx().set_route(tx_route).finish(deep=True)

        create_key = ns.key(DocumentKernelOp.CREATE)

        if create_key in reg.operation_keys() and spec.write is not None:
            create_cmd = spec.write["create_cmd"]
            create_dto = (
                self.dtos.create
                if self.dtos is not None and self.dtos.create is not None
                else create_cmd
            )
            seed_mapper = (
                self.create_mapper
                if self.create_mapper is not None
                else PydanticPipelineMapperFactory(in_=create_dto, out=create_cmd)
            )

            reg = reg.set_handler(
                create_key,
                lambda ctx: SeedFirstVersion(
                    doc=ctx.doc.command(spec),
                    mapper=seed_mapper(ctx),
                ),
                override=True,
            )

        get_key = ns.key(DocumentKernelOp.GET)

        if get_key in reg.operation_keys():
            reg = reg.set_handler(
                get_key,
                lambda ctx: CurrentVersionGet(
                    doc=ctx.doc.query(spec), soft_deleted=self.soft_deleted
                ),
                override=True,
            )

        return reg


# ....................... #


_CORRECTION_ATTRIBUTION: Final = ("actor_id", "subject_id", "actor_ids")
"""What a correction records about who made it and for whom."""


def _assert_correction_attribution(corrections: DocumentSpec[Any, Any, Any, Any]) -> None:
    """Refuse a correction spec that cannot store and read back who made a correction.

    The kit writes the performer, the subject and the delegation chain on every correction. A
    field the domain model does not declare, or that :attr:`~DocumentSpec.write_omit_fields`
    names, is never stored; one the read model does not declare, or that is lenient, is
    rehydrated from its default on every read. Either way "who corrected this, and for whom"
    reads back empty although the kit recorded it.

    :raises CoreException: ``configuration`` naming the fields that do not round-trip.
    """

    domain = corrections.write["domain"].model_fields if corrections.write is not None else {}
    dropped = corrections.resolved_lenient_read_fields | corrections.write_omit_fields
    missing = sorted(
        name
        for name in _CORRECTION_ATTRIBUTION
        if name not in corrections.read.model_fields or name not in domain or name in dropped
    )

    if missing:
        raise exc.configuration(
            f"Correction spec {corrections.name!r} does not store and read back {missing}. "
            "Every correction records who made it and for whom; declare those fields on the "
            "domain and read models, and keep them out of lenient_read_fields and "
            "write_omit_fields (read_conformity='lenient' makes defaulted fields lenient).",
            details={"document": corrections.name, "missing": missing},
        )


# ....................... #


def versioned_wiring(
    spec: DocumentSpec[Any, Any, Any, Any],
    policy: VersionedPolicy,
    *,
    soft_deleted: bool = False,
    dtos: DocumentDTOs[Any, Any, Any] | None = None,
    create_mapper: MapperFactory[Any, Any] | None = None,
    update_mapper: MapperFactory[Any, Any] | None = None,
) -> VersionedWiring:
    """Build the reusable versioned-facts wiring for *spec*.

    Refuses at construction on any of three counts, each of which would otherwise surface as a
    wrong answer rather than an error: a spec that does not declare both storage guarantees (the
    kit's correctness rests on them rather than on its own write path), a read model that does
    not expose everything the kit reads off it, and a correction spec that cannot store and read
    back who made a correction.
    """

    VersionedPolicy.assert_guarantees(spec)
    _assert_read_model(spec)
    _assert_correction_attribution(policy.corrections)

    return VersionedWiring(
        spec=spec,
        policy=policy,
        soft_deleted=soft_deleted,
        dtos=dtos,
        create_mapper=create_mapper,
        update_mapper=update_mapper,
    )


# ....................... #


def _assert_read_model(spec: DocumentSpec[Any, Any, Any, Any]) -> None:
    """Refuse a versioned aggregate whose read model hides what the kit has to read.

    Two separate reasons, both of which produce a *wrong answer* rather than a failure:

    The lineage fields are what the read side and the correction command work from — a read model
    without ``is_current`` leaves the GET guard with nothing to check, and one without ``version``
    leaves the expected-version comparison nothing to compare.

    And a correction builds the successor from the predecessor's **read model**, so a field that
    is persisted but not exposed there cannot be carried across: the successor would silently
    take the create command's default and lose a value the fact asserted. Better to refuse the
    declaration than to lose data on the first correction.

    :raises CoreException: ``configuration`` naming what is missing.
    """

    read_fields = set(spec.read.model_fields)
    missing = [name for name in _REQUIRED_READ_FIELDS if name not in read_fields]

    if missing:
        raise exc.configuration(
            f"Document {spec.name!r} is declared versioned, and its read model does not expose "
            f"{sorted(missing)}. The read side and the correction command work from those "
            "fields; without them a superseded row reads as current and a stale correction "
            "reads as fresh.",
            details={"document": spec.name, "missing": sorted(missing)},
        )

    if spec.write is None:
        return

    # `write_omit_fields` needs no subtracting here: a spec may only omit a field its *read*
    # model declares, so an omitted field is in `read_fields` already and can never be counted
    # lost.
    carried = stored_field_names_for(spec.write["create_cmd"]) - _KIT_OWNED_FIELDS
    lost = sorted(carried - read_fields)

    if lost:
        raise exc.configuration(
            f"Document {spec.name!r} persists {lost} through its create command without exposing "
            "them on its read model, so a correction could not carry them to the successor — it "
            "builds the new version from the old one's read model, and would silently fall back "
            "to the command's defaults. Expose them, or move them out of the create command.",
            details={"document": spec.name, "not_readable": lost},
        )
