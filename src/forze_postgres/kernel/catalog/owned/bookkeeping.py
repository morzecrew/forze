"""The triggers a document route with ``bookkeeping_strategy="database"`` needs.

Under that strategy the write gateway leaves ``rev`` and, on a set-based update,
``last_update_at`` to the database, and writes no history row itself. Forze declares what
keeps them, as it declares an owned table's columns:

* ``forze_bump_revision()``, one function per schema shared by every table in it, run by a
  ``BEFORE UPDATE … FOR EACH ROW`` trigger. It bumps ``rev`` by one, and moves
  ``last_update_at`` to the statement's time when the update left it as it was. Only a row
  trigger can change the row being written, so it is row-level.
* ``forze_write_history(schema, table, source[, tenant column])``, for a route that names a
  history table,
  run by two ``AFTER … FOR EACH STATEMENT`` triggers, on ``INSERT`` and on ``UPDATE``. Each
  writes every row the statement wrote, one ``INSERT … SELECT`` over its transition table,
  where a row trigger would run one insert per row. A trigger with a transition table fires on
  one event, so there are two.

The table is the application's unless forze prints it; the triggers go after it.
"""

from collections.abc import Iterable, Sequence
from typing import Final, final

import attrs

from forze.application.contracts.tenancy import TENANT_ID_FIELD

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
    IF TG_NARGS > 3 THEN
        EXECUTE format(
            'INSERT INTO %I.%I (source, id, rev, created_at, data, %I) '
            || 'SELECT $1, w.id, w.rev, w.last_update_at, to_jsonb(w), w.%I FROM forze_written AS w',
            TG_ARGV[0],
            TG_ARGV[1],
            TG_ARGV[3],
            TG_ARGV[3]
        ) USING TG_ARGV[2];
    ELSE
        EXECUTE format(
            'INSERT INTO %I.%I (source, id, rev, created_at, data) '
            || 'SELECT $1, w.id, w.rev, w.last_update_at, to_jsonb(w) FROM forze_written AS w',
            TG_ARGV[0],
            TG_ARGV[1]
        ) USING TG_ARGV[2];
    END IF;

    RETURN NULL;
END;
"""
"""The body of :data:`HISTORY_FUNCTION`, exactly as ``pg_proc.prosrc`` holds it."""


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

    tenant_aware: bool = False
    """Whether the route is tenant-aware, so a history row carries the row's ``tenant_id``, as
    the history gateway reads it."""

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

FUNCTION_SOURCES: Final = {BUMP_FUNCTION: BUMP_SOURCE, HISTORY_FUNCTION: HISTORY_SOURCE}
FUNCTION_PURPOSES: Final = {
    BUMP_FUNCTION: "bumps rev and moves last_update_at on every update",
    HISTORY_FUNCTION: "writes a history row for every row a statement writes",
}


def create_function(schema: str, function: str) -> str:
    """``CREATE OR REPLACE FUNCTION`` for one shared function in *schema*."""

    return (
        f"CREATE OR REPLACE FUNCTION {qualified(schema, function)}() RETURNS trigger\n"
        f"LANGUAGE plpgsql AS $forze${FUNCTION_SOURCES[function]}$forze$;"
    )


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def create_triggers(binding: BookkeepingBinding) -> list[tuple[str, str]]:
    """Each ``CREATE TRIGGER`` for *binding*, with the trigger's name."""

    table = qualified(binding.schema, binding.table)
    bump = qualified(binding.schema, BUMP_FUNCTION)
    bump_statement = (
        f"CREATE TRIGGER {quote_ident(BUMP_TRIGGER)} BEFORE UPDATE ON {table}\n"
        f"    FOR EACH ROW EXECUTE FUNCTION {bump}();"
    )
    out = [(BUMP_TRIGGER, bump_statement)]
    arguments = history_arguments(binding)

    if arguments:
        history = qualified(binding.schema, HISTORY_FUNCTION)
        quoted = ", ".join(_literal(arg) for arg in arguments)

        for name, event in (
            (HISTORY_INSERT_TRIGGER, "INSERT"),
            (HISTORY_UPDATE_TRIGGER, "UPDATE"),
        ):
            statement = (
                f"CREATE TRIGGER {quote_ident(name)} AFTER {event} ON {table}\n"
                f"    REFERENCING NEW TABLE AS {WRITTEN_ROWS}\n"
                f"    FOR EACH STATEMENT EXECUTE FUNCTION {history}({quoted});"
            )
            out.append((name, statement))

    return out


def history_arguments(binding: BookkeepingBinding) -> tuple[str, ...]:
    """The history function's arguments for *binding*, empty for a route without history:
    the history table, the ``source``, and the tenant column on a tenant-aware route."""

    if binding.history is None:
        return ()

    tenant = (TENANT_ID_FIELD,) if binding.tenant_aware else ()

    return (*binding.history, binding.source, *tenant)


def route_header(binding: BookkeepingBinding) -> str:
    return (
        f"{qualified(binding.schema, binding.table)} ({binding.route}): "
        'bookkeeping_strategy="database"'
    )


def schema_functions(bindings: Iterable[BookkeepingBinding]) -> dict[tuple[str, str], None]:
    """Each ``(schema, function)`` the bindings need, in first-use order."""

    return {
        (binding.schema, function): None for binding in bindings for function in binding.functions
    }


def _guarded_bump(binding: BookkeepingBinding, statement: str, *, partitioned: bool) -> str:
    """*statement* run only when the table is partitioned (or not, per *partitioned*) and holds
    no ``forze_bump_revision`` yet, a clone of a partitioned table's included."""

    table = _literal(qualified(binding.schema, binding.table))
    kind = "=" if partitioned else "<>"
    body = statement.replace("\n", "\n        ")

    # Printed DDL: the table is quoted as an identifier, then as a literal; nothing else varies.
    return (
        "DO $forze$\n"  # nosec B608
        "BEGIN\n"
        f"    IF (SELECT relkind FROM pg_class WHERE oid = {table}::regclass) {kind} 'p'\n"
        "        AND NOT EXISTS (\n"
        f"            SELECT 1 FROM pg_trigger WHERE tgrelid = {table}::regclass\n"
        f"              AND tgname = {_literal(BUMP_TRIGGER)}\n"
        "        )\n"
        "    THEN\n"
        f"        {body}\n"
        "    END IF;\n"
        "END\n"
        "$forze$;"
    )


def bookkeeping_blocks(bindings: Sequence[BookkeepingBinding], *, version: str) -> list[Block]:
    """The shared functions, once per schema, then each route's triggers, for a database
    that has none of them.

    The SQL reads no database, so it cannot know which bound table is a partition of another.
    Each revision trigger is created in a guarded block instead: on partitioned tables first,
    whose triggers Postgres clones onto their partitions, then on the rest, each only where no
    trigger of that name is there yet.
    """

    blocks = [
        Block(
            comments=(
                f"forze {version} · {qualified(schema, function)}()",
                f'required: {FUNCTION_PURPOSES[function]} (bookkeeping_strategy="database")',
            ),
            statement=create_function(schema, function),
        )
        for schema, function in schema_functions(bindings)
    ]

    blocks.extend(_bump_block(binding, version, partitioned=True) for binding in bindings)
    blocks.extend(_bump_block(binding, version, partitioned=False) for binding in bindings)
    blocks.extend(
        _history_block(binding, version) for binding in bindings if binding.history is not None
    )

    return blocks


def _bump_block(binding: BookkeepingBinding, version: str, *, partitioned: bool) -> Block:
    which = "partitioned tables" if partitioned else "the other tables"

    return Block(
        comments=(
            f"forze {version} · {route_header(binding)}",
            (
                "required: create the table first; startup refuses it without a revision trigger "
                f"(this block acts on {which})"
            ),
        ),
        statement=_guarded_bump(
            binding, dict(create_triggers(binding))[BUMP_TRIGGER], partitioned=partitioned
        ),
    )


def _history_block(binding: BookkeepingBinding, version: str) -> Block:
    history = [statement for name, statement in create_triggers(binding) if name != BUMP_TRIGGER]

    return Block(
        comments=(f"forze {version} · {route_header(binding)}", "required: the history triggers"),
        statement="\n".join(history),
    )
