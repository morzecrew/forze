"""What ``forze schema diff`` makes of a catalog against the bookkeeping triggers.

The functions and triggers are declared in :mod:`.bookkeeping`; this reads what the catalog
holds for them, partition trees included, and says what to create, what to warn about and
what a table already keeps itself.
"""

from collections.abc import Iterable, Mapping, Sequence
from typing import Final, final

import attrs

from ..introspect import PartitionCoverage, PostgresIntrospector, TriggerInfo
from .bookkeeping import (
    BUMP_FUNCTION,
    BUMP_TRIGGER,
    FUNCTION_PURPOSES,
    FUNCTION_SOURCES,
    HISTORY_FUNCTION,
    HISTORY_INSERT_TRIGGER,
    HISTORY_UPDATE_TRIGGER,
    WRITTEN_ROWS,
    BookkeepingBinding,
    create_function,
    create_triggers,
    history_arguments,
    route_header,
    schema_functions,
)
from .quoting import qualified, quote_ident
from .render import Block

# ----------------------- #

# tgtype bits (pg_trigger.h): ROW 1, BEFORE 2, INSERT 4, DELETE 8, UPDATE 16.
_ROW, _BEFORE, _INSERT, _DELETE, _UPDATE = 1, 2, 4, 8, 16
_BUMP_TYPE: Final = _ROW | _BEFORE | _UPDATE
_HISTORY_TRIGGERS: Final = frozenset({HISTORY_INSERT_TRIGGER, HISTORY_UPDATE_TRIGGER})


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class BookkeepingCatalog:
    """What the catalog holds for the bookkeeping bindings, read in one snapshot."""

    functions: Mapping[tuple[str, str], str | None]
    """Each shared function's ``prosrc`` by ``(schema, name)``, ``None`` when it is missing."""

    triggers: Mapping[tuple[str, str], tuple[TriggerInfo, ...] | None]
    """Each write table's triggers by ``(schema, name)``, ``None`` when the table is missing."""

    not_trigger_functions: frozenset[tuple[str, str]] = frozenset()
    """Shared function names taken by an argument-less function that returns no ``trigger``."""

    partitions: Mapping[tuple[str, str], tuple[PartitionCoverage, ...]] = attrs.field(factory=dict)
    """By partitioned write table, each leaf partition and what keeps its revision."""


async def read_bookkeeping_catalog(
    introspector: PostgresIntrospector,
    bindings: Sequence[BookkeepingBinding],
) -> BookkeepingCatalog:
    """Read the functions and triggers *bindings* need."""

    functions: dict[tuple[str, str], str | None] = {}
    not_triggers: set[tuple[str, str]] = set()

    for key in schema_functions(bindings):
        found = await introspector.function_source(schema=key[0], name=key[1])
        functions[key] = None if found is None else found[0]

        if found is not None and not found[1]:
            not_triggers.add(key)

    triggers: dict[tuple[str, str], tuple[TriggerInfo, ...] | None] = {}
    partitions: dict[tuple[str, str], tuple[PartitionCoverage, ...]] = {}

    for binding in bindings:
        key = (binding.schema, binding.table)
        kind = await introspector.find_relation(schema=binding.schema, relation=binding.table)
        triggers[key] = (
            None
            if kind is None
            else await introspector.triggers(schema=binding.schema, relation=binding.table)
        )

        if kind == "partitioned_table":
            partitions[key] = await introspector.partition_revision_coverage(
                schema=binding.schema, relation=binding.table
            )

    return BookkeepingCatalog(
        functions=functions,
        triggers=triggers,
        not_trigger_functions=frozenset(not_triggers),
        partitions=partitions,
    )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class BookkeepingDelta:
    """The output of a bookkeeping diff for one schema's functions or one route's triggers."""

    label: str
    """What was compared, printed in the header."""

    statements: tuple[Block, ...] = ()
    """Statements to apply."""

    refusals: tuple[Block, ...] = ()
    """Commented refusals. Each one needs a person."""

    warnings: tuple[Block, ...] = ()
    """Commented warnings about state the diff could not decide on."""

    notes: tuple[Block, ...] = ()
    """Commented hints that ask nothing."""

    # ....................... #

    @property
    def blocks(self) -> tuple[Block, ...]:
        """Every block, in print order."""

        return (*self.statements, *self.refusals, *self.warnings, *self.notes)

    def header(self, *, version: str) -> str:
        """``forze <version> · <label>``, as comment text."""

        return f"forze {version} · {self.label}"


def _expected(
    binding: BookkeepingBinding,
) -> dict[str, tuple[int, str, tuple[str, ...], str | None]]:
    """Each forze trigger *binding* needs: its type bits, function, arguments and transition
    table name."""

    out: dict[str, tuple[int, str, tuple[str, ...], str | None]] = {
        BUMP_TRIGGER: (_BUMP_TYPE, BUMP_FUNCTION, (), None)
    }

    if arguments := history_arguments(binding):
        out[HISTORY_INSERT_TRIGGER] = (_INSERT, HISTORY_FUNCTION, arguments, WRITTEN_ROWS)
        out[HISTORY_UPDATE_TRIGGER] = (_UPDATE, HISTORY_FUNCTION, arguments, WRITTEN_ROWS)

    return out


def _matches(
    binding: BookkeepingBinding,
    trigger: TriggerInfo,
    expected: tuple[int, str, tuple[str, ...], str | None],
) -> bool:
    tgtype, function, arguments, new_table = expected
    # A clone runs its parent's function, in the parent's schema, whatever the partition's.
    schema = trigger.function[0] if trigger.inherited else binding.schema

    return (
        trigger.enabled
        and not trigger.columns
        and not trigger.conditional
        and trigger.tgtype == tgtype
        and trigger.function == (schema, function)
        and trigger.arguments == arguments
        and trigger.new_table == new_table
    )


def _own_bump(triggers: Sequence[TriggerInfo], *, restricted: bool = False) -> list[str]:
    """Enabled ``BEFORE UPDATE … FOR EACH ROW`` triggers other than forze's: a revision bump the
    application keeps itself, beside which a second would bump twice. With *restricted*, those
    with an ``UPDATE OF`` column list instead, which bump on some updates only."""

    return [
        t.name
        for t in triggers
        if t.enabled
        and t.name != BUMP_TRIGGER
        and t.tgtype & _BUMP_TYPE == _BUMP_TYPE
        and t.columns == restricted
    ]


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class _OwnHistory:
    """The table's own triggers that may write history, by the forze trigger whose job each
    does."""

    inserts: tuple[str, ...] = ()
    """Writing a created row: an ``AFTER INSERT`` trigger, which can only write the new row."""

    updates: tuple[str, ...] = ()
    """Writing an updated row: an ``AFTER UPDATE`` trigger."""

    unclear: tuple[str, ...] = ()
    """``AFTER UPDATE`` triggers with none on ``INSERT``: each may write the superseded row,
    which a created row forze wrote would collide with, so forze adds neither beside them."""

    partial: tuple[str, ...] = ()
    """``AFTER UPDATE OF`` triggers, with none on every update: they miss an update of any other
    column, and forze's beside them would write their updates twice."""


def _typed(triggers: Sequence[TriggerInfo], mask: int, bits: int) -> tuple[str, ...]:
    """The names of *triggers* whose ``tgtype`` holds *bits* among the bits of *mask*."""

    return tuple(t.name for t in triggers if t.tgtype & mask == bits)


def _others(triggers: Sequence[TriggerInfo]) -> list[TriggerInfo]:
    """The enabled *triggers* that are not forze's history triggers."""

    return [t for t in triggers if t.enabled and t.name not in _HISTORY_TRIGGERS]


def _every_column(triggers: Sequence[TriggerInfo]) -> list[TriggerInfo]:
    """The *triggers* with no ``UPDATE OF`` column list."""

    return [t for t in triggers if not t.columns]


def _own_history(triggers: Sequence[TriggerInfo]) -> _OwnHistory:
    """The enabled triggers other than forze's that may write history. A row trigger on both
    ``UPDATE`` and ``DELETE`` writes each superseded row, which does both jobs."""

    own = _others(triggers)

    if superseded := _typed(own, _ROW | _UPDATE | _DELETE, _ROW | _UPDATE | _DELETE):
        return _OwnHistory(inserts=superseded, updates=superseded)

    # AFTER only: a BEFORE trigger on the same event keeps the row, as a revision bump does.
    inserts = _typed(own, _BEFORE | _INSERT, _INSERT)
    updates = _typed(_every_column(own), _BEFORE | _UPDATE, _UPDATE)
    partial = _typed(own, _BEFORE | _UPDATE, _UPDATE)

    if not updates:
        return _OwnHistory(inserts=inserts, updates=partial, partial=partial)

    if not inserts:
        return _OwnHistory(inserts=updates, updates=updates, unclear=updates)

    return _OwnHistory(inserts=inserts, updates=updates)


def _diff_functions(
    bindings: Sequence[BookkeepingBinding],
    catalog: BookkeepingCatalog,
) -> list[BookkeepingDelta]:
    deltas: list[BookkeepingDelta] = []

    for schema, function in schema_functions(bindings):
        found = catalog.functions.get((schema, function))
        name = qualified(schema, function)

        if (schema, function) in catalog.not_trigger_functions:
            why = (
                f"{name}() exists and returns no trigger, so it cannot be replaced; drop it "
                "once nothing depends on it:"
            )
            deltas.append(
                BookkeepingDelta(
                    label=f"{name}()",
                    refusals=(
                        Block(
                            comments=(why,),
                            commented=(f"DROP FUNCTION {name}();",),
                            finding="bookkeeping_function_not_trigger",
                        ),
                    ),
                )
            )
            continue

        if found is not None and found.strip() == FUNCTION_SOURCES[function].strip():
            continue

        why = f"{name} is missing." if found is None else f"{name} is not forze's current body."
        deltas.append(
            BookkeepingDelta(
                label=f"{name}()",
                statements=(
                    Block(
                        comments=(why, FUNCTION_PURPOSES[function]),
                        statement=create_function(schema, function),
                    ),
                ),
            )
        )

    return deltas


def _differs(binding: BookkeepingBinding, trigger: TriggerInfo, created: str) -> Block:
    table = qualified(binding.schema, binding.table)
    name = quote_ident(trigger.name)
    why = (
        f"trigger {name} on {table} is not the one forze declares (disabled, restricted by "
        "UPDATE OF or WHEN, or another event, function or argument)."
    )

    if trigger.inherited:
        return Block(
            comments=(why, "It is inherited from the partitioned table: change it there."),
            finding="bookkeeping_trigger_differs",
        )

    return Block(
        comments=(why, "Replace it once nothing depends on it:"),
        commented=(f"DROP TRIGGER {name} ON {table};", created),
        finding="bookkeeping_trigger_differs",
    )


def _warning(finding: str, text: str) -> Block:
    return Block(comments=(text,), finding=finding)


def _names(items: Iterable[str]) -> str:
    return ", ".join(quote_ident(item) for item in sorted(items))


def _unbumped(partitions: Sequence[PartitionCoverage]) -> list[str]:
    """The leaves among *partitions* that no revision trigger on every update fires on."""

    return [p.name for p in partitions if p.leaf and not p.bumped]


def _own_bumps(partitions: Sequence[PartitionCoverage]) -> list[str]:
    """The *partitions*, leaves or partitioned ones, that define a revision trigger themselves,
    beside which a clone of one on the table above would run too."""

    return [p.name for p in partitions if p.own]


def _table_warnings(
    table: str, triggers: Sequence[TriggerInfo], leaves: Sequence[PartitionCoverage]
) -> list[Block]:
    """What is wrong with the table's revision bump as a whole: a leaf partition without one,
    one of the table's own restricted to some columns, or forze's beside one of its own or of a
    partition's."""

    warnings: list[Block] = []

    if unbumped := _unbumped(leaves):
        warnings.append(
            _warning(
                "bookkeeping_partition_unbumped",
                f"partition(s) {_names(unbumped)} of {table} have no enabled revision trigger, "
                "so updates there leave rev as it was; startup refuses the table. Enable the "
                "trigger on each.",
            )
        )

    if restricted := _own_bump(triggers, restricted=True):
        warnings.append(
            _warning(
                "bookkeeping_bump_restricted",
                f"{table} bumps rev with {_names(restricted)} only on an update of its columns; "
                "startup refuses it. Drop it for forze's, or make it fire on every update.",
            )
        )

    own = [*_own_bump(triggers), *_own_bumps(leaves)]

    if own and BUMP_TRIGGER in {t.name for t in triggers}:
        warnings.append(
            _warning(
                "bookkeeping_bumped_twice",
                f"{table} has forze's {quote_ident(BUMP_TRIGGER)} and revision trigger(s) of "
                f"its own or its partitions' ({_names(own)}): each update bumps rev more than "
                "once. Keep one.",
            )
        )

    return warnings


def _kept(table: str, name: str, own: Sequence[str]) -> Block:
    return Block(
        comments=(
            (
                f"{table} keeps this with its own trigger(s) {_names(own)}; forze adds no "
                f"{quote_ident(name)} beside it."
            ),
        ),
    )


def _bump_kept(
    table: str, triggers: Sequence[TriggerInfo], leaves: Sequence[PartitionCoverage], parent: str
) -> Block | None:
    """Why forze adds no revision trigger to *table* although it has none: the table bumps
    itself, even on some columns only, its partitions do, or its bound partitioned *parent*
    gets one that Postgres clones onto it. ``None`` when nothing does."""

    if own := [*_own_bump(triggers), *_own_bump(triggers, restricted=True)]:
        return _kept(table, BUMP_TRIGGER, own)

    if own_leaves := _own_bumps(leaves):
        return Block(
            comments=(
                (
                    f"partition(s) {_names(own_leaves)} of {table} bump rev with their own trigger; "
                    f"forze adds no {quote_ident(BUMP_TRIGGER)} on {table}, whose clone would bump "
                    "them twice."
                ),
            ),
        )

    if parent:
        return Block(
            comments=(
                (
                    f"{table} is a partition of {parent}, bound too: the {quote_ident(BUMP_TRIGGER)} "
                    f"on {parent} reaches it."
                ),
            ),
        )

    return None


def _history_kept(
    table: str, binding: BookkeepingBinding, triggers: Sequence[TriggerInfo]
) -> tuple[dict[str, Block | None], list[Block]]:
    """Why forze adds no history trigger of each name, and a warning when the table's own
    history cannot be told apart. A name mapped to an empty block is withheld unnoted."""

    if binding.history is None:
        return {}, []

    history = _own_history(triggers)

    if history.unclear:
        warning = _warning(
            "bookkeeping_history_unclear",
            f"{table} writes history on UPDATE with {_names(history.unclear)} and on no "
            "INSERT. Forze cannot tell whether it writes the new row or the superseded one, "
            "so adds no history trigger beside it: write the created row too, or let forze's "
            "replace it.",
        )
        withheld = Block()

        return {HISTORY_INSERT_TRIGGER: withheld, HISTORY_UPDATE_TRIGGER: withheld}, [warning]

    kept: dict[str, Block | None] = {
        name: _kept(table, name, own) if own else None
        for name, own in (
            (HISTORY_INSERT_TRIGGER, history.inserts),
            (HISTORY_UPDATE_TRIGGER, history.updates),
        )
    }

    if not history.partial:
        return kept, []

    warning = _warning(
        "bookkeeping_history_partial",
        f"{table} writes history on UPDATE OF some columns only, with "
        f"{_names(history.partial)}: an update of any other column writes none. Forze adds no "
        "UPDATE history trigger beside it, which would write those updates twice: make it fire "
        "on every update, or let forze's replace it.",
    )

    return kept | {HISTORY_UPDATE_TRIGGER: Block()}, [warning]


def _diff_triggers(
    binding: BookkeepingBinding,
    triggers: Sequence[TriggerInfo],
    leaves: Sequence[PartitionCoverage] = (),
    parent: str = "",
) -> BookkeepingDelta:
    table = qualified(binding.schema, binding.table)
    by_name = {t.name: t for t in triggers}
    created = dict(create_triggers(binding))
    kept, history_warnings = _history_kept(table, binding, triggers)
    kept[BUMP_TRIGGER] = _bump_kept(table, triggers, leaves, parent)
    statements: list[Block] = []
    warnings = [*_table_warnings(table, triggers, leaves), *history_warnings]
    notes: list[Block] = []

    for name, expected in _expected(binding).items():
        found = by_name.get(name)
        note = kept.get(name)

        if found is not None:
            warnings.extend(
                ()
                if _matches(binding, found, expected)
                else (_differs(binding, found, created[name]),)
            )

        elif note is None:
            statements.append(
                Block(comments=(f"{quote_ident(name)} is missing",), statement=created[name])
            )

        elif note.comments:
            notes.append(note)

    return BookkeepingDelta(
        label=route_header(binding),
        statements=tuple(statements),
        warnings=tuple(warnings),
        notes=tuple(notes),
    )


def diff_bookkeeping(
    bindings: Sequence[BookkeepingBinding],
    catalog: BookkeepingCatalog,
) -> list[BookkeepingDelta]:
    """Compare what *bindings* need with what the catalog holds: the shared functions first,
    then each route's triggers.

    A missing function, or one whose body is not forze's, is created or replaced; a function
    of its name that returns no trigger is a refusal. A missing trigger is created, unless the
    table keeps that job with a trigger of its own, which is noted, or bumps with one restricted
    to some columns, which is a warning. A forze-named trigger that differs, a partition's
    included, is a warning, its replacement commented, as is a leaf partition left without an
    enabled revision trigger. A
    missing table is a refusal: its triggers cannot be created before it.
    """

    deltas = _diff_functions(bindings, catalog)
    # A partition bound beside its bound partitioned table takes that table's bump as a clone,
    # whichever order the routes come in.
    parents = {
        (leaf.schema, leaf.name): qualified(binding.schema, binding.table)
        for binding in bindings
        for leaf in catalog.partitions.get((binding.schema, binding.table), ())
    }

    for binding in bindings:
        key = (binding.schema, binding.table)
        triggers = catalog.triggers.get(key)

        if triggers is None:
            table = qualified(binding.schema, binding.table)
            deltas.append(
                BookkeepingDelta(
                    label=route_header(binding),
                    refusals=(
                        Block(
                            comments=(
                                f"{table} is missing; create it, then its bookkeeping triggers.",
                            ),
                            finding="bookkeeping_table_missing",
                        ),
                    ),
                )
            )
            continue

        delta = _diff_triggers(
            binding, triggers, catalog.partitions.get(key, ()), parents.get(key, "")
        )

        if delta.blocks:
            deltas.append(delta)

    return deltas
