"""The triggers a document route with ``bookkeeping_strategy="database"`` needs.

Under that strategy the write gateway leaves ``rev`` and, on a set-based update,
``last_update_at`` to the database, and writes no history row itself. Forze declares what
keeps them, as it declares an owned table's columns:

* ``forze_bump_revision()``, one function per schema shared by every table in it, run by a
  ``BEFORE UPDATE … FOR EACH ROW`` trigger. It bumps ``rev`` by one, and moves
  ``last_update_at`` to the statement's time when the update left it as it was. Only a row
  trigger can change the row being written, so it is row-level.
* ``forze_write_history(schema, table, source)``, for a route that names a history table,
  run by two ``AFTER … FOR EACH STATEMENT`` triggers, on ``INSERT`` and on ``UPDATE``. Each
  writes every row the statement wrote, one ``INSERT … SELECT`` over its transition table,
  where a row trigger would run one insert per row. A trigger with a transition table fires on
  one event, so there are two.

The table is the application's unless forze prints it; the triggers go after it.
"""

from collections.abc import Iterable, Mapping, Sequence
from typing import Final, final

import attrs

from ..introspect import PostgresIntrospector, TriggerInfo
from .quoting import qualified, quote_ident
from .render import Block

# ----------------------- #

BUMP_FUNCTION: Final = "forze_bump_revision"
"""The shared function that bumps ``rev`` and moves ``last_update_at``."""

HISTORY_FUNCTION: Final = "forze_write_history"
"""The shared function that writes history rows from a statement's transition table."""

BUMP_TRIGGER: Final = "forze_bump_revision"
HISTORY_INSERT_TRIGGER: Final = "forze_history_insert"
HISTORY_UPDATE_TRIGGER: Final = "forze_history_update"

WRITTEN_ROWS: Final = "forze_written"
"""The name a history trigger gives its transition table."""

BUMP_SOURCE: Final = """
BEGIN
    NEW.rev := OLD.rev + 1;

    IF NEW.last_update_at IS NOT DISTINCT FROM OLD.last_update_at THEN
        NEW.last_update_at := statement_timestamp();
    END IF;

    RETURN NEW;
END;
"""
"""The body of :data:`BUMP_FUNCTION`, exactly as ``pg_proc.prosrc`` holds it."""

HISTORY_SOURCE: Final = """
BEGIN
    EXECUTE format(
        'INSERT INTO %I.%I (source, id, rev, created_at, data) '
        || 'SELECT $1, w.id, w.rev, w.last_update_at, to_jsonb(w) FROM forze_written AS w',
        TG_ARGV[0],
        TG_ARGV[1]
    ) USING TG_ARGV[2];

    RETURN NULL;
END;
"""
"""The body of :data:`HISTORY_FUNCTION`, exactly as ``pg_proc.prosrc`` holds it."""

# tgtype bits (pg_trigger.h): ROW 1, BEFORE 2, INSERT 4, DELETE 8, UPDATE 16.
_ROW, _BEFORE, _INSERT, _DELETE, _UPDATE = 1, 2, 4, 8, 16
_BUMP_TYPE: Final = _ROW | _BEFORE | _UPDATE

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class BookkeepingBinding:
    """A document route with ``bookkeeping_strategy="database"``, bound to its tables."""

    route: str
    """The route name in the deps module."""

    schema: str
    """The write table's schema, which also holds the shared functions."""

    table: str
    """The write table."""

    history: tuple[str, str] | None = None
    """The history table ``(schema, name)`` the route names, ``None`` without one."""

    # ....................... #

    @property
    def source(self) -> str:
        """The ``source`` a history row records: the write table, as the gateway spells it."""

        return f"{self.schema}.{self.table}"

    @property
    def functions(self) -> tuple[str, ...]:
        """The shared functions this route's triggers run."""

        return (BUMP_FUNCTION,) if self.history is None else (BUMP_FUNCTION, HISTORY_FUNCTION)


# ....................... #

_SOURCES: Final = {BUMP_FUNCTION: BUMP_SOURCE, HISTORY_FUNCTION: HISTORY_SOURCE}
_PURPOSES: Final = {
    BUMP_FUNCTION: "bumps rev and moves last_update_at on every update",
    HISTORY_FUNCTION: "writes a history row for every row a statement writes",
}


def create_function(schema: str, function: str) -> str:
    """``CREATE OR REPLACE FUNCTION`` for one shared function in *schema*."""

    return (
        f"CREATE OR REPLACE FUNCTION {qualified(schema, function)}() RETURNS trigger\n"
        f"LANGUAGE plpgsql AS $forze${_SOURCES[function]}$forze$;"
    )


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def create_triggers(binding: BookkeepingBinding) -> list[tuple[str, str]]:
    """Each ``CREATE TRIGGER`` for *binding*, with the trigger's name."""

    table = qualified(binding.schema, binding.table)
    bump = qualified(binding.schema, BUMP_FUNCTION)
    out = [
        (
            BUMP_TRIGGER,
            (
                f"CREATE TRIGGER {quote_ident(BUMP_TRIGGER)} BEFORE UPDATE ON {table}\n"
                f"    FOR EACH ROW EXECUTE FUNCTION {bump}();"
            ),
        )
    ]

    if binding.history is not None:
        history = qualified(binding.schema, HISTORY_FUNCTION)
        arguments = ", ".join(_literal(arg) for arg in _history_arguments(binding))

        for name, event in (
            (HISTORY_INSERT_TRIGGER, "INSERT"),
            (HISTORY_UPDATE_TRIGGER, "UPDATE"),
        ):
            out.append(
                (
                    name,
                    (
                        f"CREATE TRIGGER {quote_ident(name)} AFTER {event} ON {table}\n"
                        f"    REFERENCING NEW TABLE AS {WRITTEN_ROWS}\n"
                        f"    FOR EACH STATEMENT EXECUTE FUNCTION {history}({arguments});"
                    ),
                )
            )

    return out


def _history_arguments(binding: BookkeepingBinding) -> tuple[str, ...]:
    assert binding.history is not None  # nosec B101

    return (*binding.history, binding.source)


def _header(binding: BookkeepingBinding) -> str:
    return (
        f"{qualified(binding.schema, binding.table)} ({binding.route}): "
        'bookkeeping_strategy="database"'
    )


def _schema_functions(bindings: Iterable[BookkeepingBinding]) -> dict[tuple[str, str], None]:
    """Each ``(schema, function)`` the bindings need, in first-use order."""

    return {
        (binding.schema, function): None for binding in bindings for function in binding.functions
    }


def bookkeeping_blocks(bindings: Sequence[BookkeepingBinding], *, version: str) -> list[Block]:
    """The shared functions, once per schema, then each route's triggers, for a database
    that has none of them."""

    blocks = [
        Block(
            comments=(
                f"forze {version} · {qualified(schema, function)}()",
                f'required: {_PURPOSES[function]} (bookkeeping_strategy="database")',
            ),
            statement=create_function(schema, function),
        )
        for schema, function in _schema_functions(bindings)
    ]

    for binding in bindings:
        statements = [statement for _, statement in create_triggers(binding)]
        blocks.append(
            Block(
                comments=(
                    f"forze {version} · {_header(binding)}",
                    (
                        "required: create the table first; startup refuses it without a revision "
                        "trigger"
                    ),
                ),
                statement="\n".join(statements),
            )
        )

    return blocks


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class BookkeepingCatalog:
    """What the catalog holds for the bookkeeping bindings, read in one snapshot."""

    functions: Mapping[tuple[str, str], str | None]
    """Each shared function's ``prosrc`` by ``(schema, name)``, ``None`` when it is missing."""

    triggers: Mapping[tuple[str, str], tuple[TriggerInfo, ...] | None]
    """Each write table's triggers by ``(schema, name)``, ``None`` when the table is missing."""


async def read_bookkeeping_catalog(
    introspector: PostgresIntrospector,
    bindings: Sequence[BookkeepingBinding],
) -> BookkeepingCatalog:
    """Read the functions and triggers *bindings* need."""

    functions = {
        key: await introspector.trigger_function_source(schema=key[0], name=key[1])
        for key in _schema_functions(bindings)
    }
    triggers: dict[tuple[str, str], tuple[TriggerInfo, ...] | None] = {}

    for binding in bindings:
        key = (binding.schema, binding.table)

        if key in triggers:
            continue

        found = await introspector.find_relation(schema=binding.schema, relation=binding.table)
        triggers[key] = (
            None
            if found is None
            else await introspector.triggers(schema=binding.schema, relation=binding.table)
        )

    return BookkeepingCatalog(functions=functions, triggers=triggers)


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

    if binding.history is not None:
        arguments = _history_arguments(binding)
        out[HISTORY_INSERT_TRIGGER] = (_INSERT, HISTORY_FUNCTION, arguments, WRITTEN_ROWS)
        out[HISTORY_UPDATE_TRIGGER] = (_UPDATE, HISTORY_FUNCTION, arguments, WRITTEN_ROWS)

    return out


def _matches(
    binding: BookkeepingBinding,
    trigger: TriggerInfo,
    expected: tuple[int, str, tuple[str, ...], str | None],
) -> bool:
    tgtype, function, arguments, new_table = expected

    return (
        trigger.enabled
        and trigger.tgtype == tgtype
        and trigger.function == (binding.schema, function)
        and trigger.arguments == arguments
        and trigger.new_table == new_table
    )


def _own_bump(triggers: Sequence[TriggerInfo]) -> list[str]:
    """Enabled ``BEFORE UPDATE … FOR EACH ROW`` triggers other than forze's: a revision bump the
    application keeps itself, beside which a second would bump twice."""

    return [
        t.name
        for t in triggers
        if t.enabled and t.name != BUMP_TRIGGER and t.tgtype & _BUMP_TYPE == _BUMP_TYPE
    ]


def _own_history(triggers: Sequence[TriggerInfo]) -> list[str]:
    """Enabled triggers other than forze's that may write history as startup checks for it:
    one on every INSERT, or a row trigger on both UPDATE and DELETE."""

    ours = {HISTORY_INSERT_TRIGGER, HISTORY_UPDATE_TRIGGER}
    both = _ROW | _UPDATE | _DELETE

    return [
        t.name
        for t in triggers
        if t.enabled and t.name not in ours and (t.tgtype & _INSERT or t.tgtype & both == both)
    ]


def _diff_functions(
    bindings: Sequence[BookkeepingBinding],
    catalog: BookkeepingCatalog,
) -> list[BookkeepingDelta]:
    deltas: list[BookkeepingDelta] = []

    for schema, function in _schema_functions(bindings):
        found = catalog.functions.get((schema, function))
        name = qualified(schema, function)

        if found is not None and found.strip() == _SOURCES[function].strip():
            continue

        why = f"{name} is missing." if found is None else f"{name} is not forze's current body."
        deltas.append(
            BookkeepingDelta(
                label=f"{name}()",
                statements=(
                    Block(
                        comments=(why, _PURPOSES[function]),
                        statement=create_function(schema, function),
                    ),
                ),
            )
        )

    return deltas


def _diff_triggers(
    binding: BookkeepingBinding, triggers: Sequence[TriggerInfo]
) -> BookkeepingDelta:
    table = qualified(binding.schema, binding.table)
    by_name = {t.name: t for t in triggers}
    created = dict(create_triggers(binding))
    statements: list[Block] = []
    warnings: list[Block] = []
    notes: list[Block] = []
    keeps_own = {
        BUMP_TRIGGER: _own_bump(triggers),
        HISTORY_INSERT_TRIGGER: _own_history(triggers),
        HISTORY_UPDATE_TRIGGER: _own_history(triggers),
    }

    if BUMP_TRIGGER in by_name and keeps_own[BUMP_TRIGGER]:
        warnings.append(
            Block(
                comments=(
                    (
                        f"{table} has forze's {quote_ident(BUMP_TRIGGER)} and its own revision "
                        f"trigger(s) {', '.join(sorted(keeps_own[BUMP_TRIGGER]))}: each update "
                        "bumps rev more than once. Keep one."
                    ),
                ),
                finding="bookkeeping_bumped_twice",
            )
        )

    for name, expected in _expected(binding).items():
        found = by_name.get(name)

        if found is not None:
            if not _matches(binding, found, expected):
                warnings.append(
                    Block(
                        comments=(
                            (
                                f"trigger {quote_ident(name)} on {table} is not the one forze "
                                "declares (disabled, or another event, function or argument)."
                            ),
                            "Replace it once nothing depends on it:",
                        ),
                        commented=(
                            f"DROP TRIGGER {quote_ident(name)} ON {table};",
                            created[name],
                        ),
                        finding="bookkeeping_trigger_differs",
                    )
                )

            continue

        own = keeps_own[name]

        if own:
            notes.append(
                Block(
                    comments=(
                        (
                            f"{table} keeps this with its own trigger(s) {', '.join(sorted(own))}; "
                            f"forze adds no {quote_ident(name)} beside it."
                        ),
                    ),
                )
            )
            continue

        statements.append(
            Block(comments=(f"{quote_ident(name)} is missing",), statement=created[name])
        )

    return BookkeepingDelta(
        label=_header(binding),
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

    A missing function, or one whose body is not forze's, is created or replaced. A missing
    trigger is created, unless the table keeps that job with a trigger of its own, which is
    noted. A forze-named trigger that differs is a warning, its replacement commented. A
    missing table is a refusal: its triggers cannot be created before it.
    """

    deltas = _diff_functions(bindings, catalog)

    for binding in bindings:
        triggers = catalog.triggers.get((binding.schema, binding.table))

        if triggers is None:
            table = qualified(binding.schema, binding.table)
            deltas.append(
                BookkeepingDelta(
                    label=_header(binding),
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

        delta = _diff_triggers(binding, triggers)

        if delta.blocks:
            deltas.append(delta)

    return deltas
