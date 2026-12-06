"""``forze schema``: the SQL for the tables forze owns (RFC 0080).

``sql`` prints the ``CREATE`` statements a fresh install needs and reads no database. ``diff``
reads a live catalog and prints the forward statements that bring it to the installed forze
version. Forze never runs either: the output goes into the application's next migration file,
applied by its own tool (RFC 0080 row 1).

Exit codes are a contract for CI. They say what the diff found, whether or not it printed:

* ``0``: nothing to apply. A note, such as a retired column still present, may still print;
* ``10``: statements to apply;
* ``11``: something needs a person, which wins over ``10``: a refusal, a warning, or a
  relation skipped because it is resolved per tenant;
* ``2``: a usage error, such as the DSN passed as a flag;
* ``75``: the database could not be reached or read, safe to retry;
* ``78``: a configuration error: ``--deps`` does not load or name a ``PostgresDepsModule``,
  the DSN is unset or does not parse, the server refuses the login, the role lacks access,
  or the ``postgres`` extra is missing;
* ``1``: an internal error.

``--check`` prints no SQL and keeps the code; warnings still go to stderr. ``--keep-retired``
leaves retired indexes out. ``--specs`` adds the framework-owned document tables: identity,
audit, progress, the realtime mailbox and cursors, and stored files (RFC 0080 §5.7).
"""

from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import Callable, Coroutine, Sequence
from typing import TYPE_CHECKING, Any, Final, NoReturn
from uuid import UUID

import typer

from forze._version import __version__
from forze_cli._compat import require_postgres
from forze_cli.loader import bare_call_refusal, load_object

if TYPE_CHECKING:
    from forze.application.contracts.inventory import FrozenSpecRegistry, SpecRegistry
    from forze.base.exceptions import CoreException
    from forze_postgres import OwnedRelations, PostgresDepsModule
    from forze_postgres.kernel.catalog.owned import (
        BookkeepingBinding,
        BookkeepingDelta,
        BoundOwnedRelation,
        RelationDelta,
    )

# ----------------------- #

EXIT_INTERNAL: Final = 1
EXIT_USAGE: Final = 2
EXIT_DELTA: Final = 10
EXIT_REFUSAL: Final = 11
EXIT_TEMPFAIL: Final = 75
EXIT_CONFIG: Final = 78

DSN_ENV: Final = "FORZE_SCHEMA_DSN"
"""The only place ``diff`` reads its DSN from: a flag would leak it to shell history and
``ps``."""

_ROLE_NOTE: Final = (
    f"{DSN_ENV} must name a read-only role: USAGE on the schemas, catalog access, and no "
    "write privilege. That role is what keeps the diff from writing; its READ ONLY "
    "transaction only guards against forze's own mistakes, since a session can switch one "
    "back."
)

_DEPS_HELP: Final = (
    "The PostgresDepsModule, or a sequence holding exactly one, as 'module:attribute'."
)

_SPECS_HELP: Final = (
    "The application's SpecRegistry or FrozenSpecRegistry, as 'module:attribute'. Adds the "
    "tables of the document routes whose spec it catalogues as framework-owned. Without it, "
    "only the store tables are covered."
)

_TENANT_HELP: Final = (
    "Bind each tenant-scoped relation for this tenant id; repeat for several tenants. "
    "Without it, such a relation is skipped."
)

schema_app = typer.Typer(
    no_args_is_help=True,
    help=(
        "The SQL for the tables forze owns. Forze prints it and never runs it: apply it "
        "with your migration tool. Covers the store tables a PostgresDepsModule configures: "
        "durable runs, steps and schedules, outboxes and their delivery logs, the HLC "
        "checkpoint, inboxes, idempotency claims, counters, principal epochs and rotating "
        "credentials. With --specs, also the document tables forze owns: identity, audit, "
        "progress, the realtime mailbox and cursors, and stored files."
    ),
)

# ....................... #


def _fail(message: str, code: int) -> NoReturn:
    typer.echo(message, err=True)
    raise typer.Exit(code=code)


def _load(ref: str, flag: str, accepted: Callable[[object], bool]) -> object:
    """The object *ref* names, or what it returns when it is a zero-argument factory.

    A deps module refuses a bad configuration as it is built: while it imports, or while its
    factory runs. Either exits 78; any other failure keeps its traceback.
    """

    from forze.base.exceptions import CoreException, ExceptionKind

    def refused(error: CoreException) -> NoReturn:
        if error.kind is not ExceptionKind.CONFIGURATION:
            raise error

        _fail(f"Cannot load {flag} {ref!r}: {error.summary}", EXIT_CONFIG)

    try:
        obj = load_object(ref)

    except (ImportError, AttributeError, ValueError) as error:
        _fail(f"Cannot load {flag} {ref!r}: {error}", EXIT_CONFIG)

    except CoreException as error:
        refused(error)

    if not callable(obj) or accepted(obj):
        return obj

    # A factory here is the application's own function or class, whose signature can be read;
    # one that cannot be read (a builtin) is refused rather than called blind.
    if (needs := bare_call_refusal(obj, unknown_refused=True)) is not None:
        _fail(
            f"{flag} {ref!r} cannot be called without arguments ({needs}). Point at the object, "
            "or at a zero-argument callable returning it.",
            EXIT_CONFIG,
        )

    try:
        return obj()

    except CoreException as error:
        refused(error)


# ....................... #


def _load_deps(ref: str) -> PostgresDepsModule:
    from forze_postgres import PostgresDepsModule

    # A deps module is itself callable (it builds the deps), so it is never called here.
    obj = _load(
        ref,
        "--deps",
        lambda o: isinstance(o, PostgresDepsModule | Sequence) and not isinstance(o, str),
    )

    if isinstance(obj, PostgresDepsModule):
        return obj

    if isinstance(obj, Sequence) and not isinstance(obj, str):
        found = [item for item in obj if isinstance(item, PostgresDepsModule)]  # pyright: ignore[reportUnknownVariableType]

        if len(found) == 1:  # pyright: ignore[reportUnknownArgumentType]
            return found[0]  # pyright: ignore[reportUnknownVariableType]

        _fail(
            f"--deps {ref!r} holds {len(found)} PostgresDepsModule objects; "  # pyright: ignore[reportUnknownArgumentType]
            "point at exactly one.",
            EXIT_CONFIG,
        )

    _fail(
        f"--deps {ref!r} is not a PostgresDepsModule, nor a zero-argument callable returning one.",
        EXIT_CONFIG,
    )


def _load_specs(ref: str | None) -> SpecRegistry | FrozenSpecRegistry | None:
    from forze.application.contracts.inventory import FrozenSpecRegistry, SpecRegistry

    if ref is None:
        return None

    obj = _load(ref, "--specs", lambda o: isinstance(o, SpecRegistry | FrozenSpecRegistry))

    if not isinstance(obj, SpecRegistry | FrozenSpecRegistry):
        _fail(
            f"--specs {ref!r} is not a SpecRegistry or a FrozenSpecRegistry, nor a "
            "zero-argument callable returning one.",
            EXIT_CONFIG,
        )

    return obj


def _tenant_ids(values: Sequence[str]) -> tuple[UUID, ...]:
    tenants: list[UUID] = []

    for value in values:
        try:
            tenants.append(UUID(value))

        except ValueError:
            _fail(f"--tenant {value!r} is not a tenant id (a UUID).", EXIT_USAGE)

    return tuple(dict.fromkeys(tenants))


def _relations(
    ref: str,
    tenants: Sequence[str] = (),
    specs_ref: str | None = None,
) -> OwnedRelations:
    from forze.base.exceptions import CoreException, ExceptionKind
    from forze_postgres import owned_relations, resolve_owned_relations

    ids = _tenant_ids(tenants)
    deps = _load_deps(ref)
    specs = _load_specs(specs_ref)

    # Routes that cannot share their table are refused as they are bound, and a resolver
    # that refuses a tenant is the deps module's configuration too, as is a framework spec
    # whose table cannot be printed.
    try:
        relations = (
            _run(resolve_owned_relations(deps, tenants=ids, specs=specs))
            if ids
            else owned_relations(deps, specs=specs)
        )

    except CoreException as error:
        if error.kind is not ExceptionKind.CONFIGURATION:
            raise

        _fail(f"Cannot bind --deps {ref!r}: {error.summary}", EXIT_CONFIG)

    for route in (*relations.skipped, *relations.bookkeeping_skipped):
        typer.echo(
            f"warning: skipped {route}: its relation is a tenant-scoped resolver, so no single "
            "table is known. Pass --tenant to bind it for a tenant.",
            err=True,
        )

    return relations


# ....................... #


@schema_app.command("sql")
def sql_command(
    deps: str = typer.Option(..., "--deps", metavar="MODULE:ATTR", help=_DEPS_HELP),
    specs: str | None = typer.Option(None, "--specs", metavar="MODULE:ATTR", help=_SPECS_HELP),
    tenant: list[str] = typer.Option([], "--tenant", metavar="UUID", help=_TENANT_HELP),
) -> None:
    """Print the CREATE statements for every owned table the deps module binds.

    Reads no database. The output is a fresh install's first forze migration.
    """

    require_postgres()

    from forze_postgres.kernel.catalog.owned import bookkeeping_blocks, render_sql

    relations = _relations(deps, tenant, specs)
    after = bookkeeping_blocks(relations.bookkeeping, version=__version__)
    typer.echo(render_sql(relations.tables, version=__version__, after=after), nl=False)


# ....................... #


async def _read_deltas(
    dsn: str,
    relations: Sequence[BoundOwnedRelation],
    *,
    bookkeeping: Sequence[BookkeepingBinding] = (),
    keep_retired: bool = False,
) -> list[RelationDelta | BookkeepingDelta]:
    from forze_postgres import PostgresClient, PostgresConfig
    from forze_postgres.kernel.catalog import PostgresIntrospector
    from forze_postgres.kernel.catalog.owned import (
        diff_bookkeeping,
        diff_relation,
        read_bookkeeping_catalog,
        read_catalog,
    )
    from forze_postgres.kernel.client.value_objects import PostgresTransactionOptions

    await _probe(dsn)
    client = PostgresClient()
    await client.initialize(
        dsn,
        config=PostgresConfig(min_size=0, max_size=1, pool_headroom=0),
        transport_target=_TRANSPORT_TARGET,
    )

    try:
        introspector = PostgresIntrospector(client=client)
        options = PostgresTransactionOptions(read_only=True, isolation="repeatable_read")

        # One snapshot for every relation, so the output describes one moment.
        async with client.transaction(options=options):
            deltas: list[RelationDelta | BookkeepingDelta] = [
                diff_relation(
                    relation,
                    await read_catalog(introspector, relation),
                    keep_retired=keep_retired,
                )
                for relation in relations
            ]

            if bookkeeping:
                catalog = await read_bookkeeping_catalog(introspector, bookkeeping)
                deltas.extend(diff_bookkeeping(bookkeeping, catalog))

            return deltas

    finally:
        await client.close()


_TRANSPORT_TARGET: Final = "forze_cli:schema"

_LOGIN_REFUSED: Final = (
    "authentication failed",
    "no pg_hba.conf entry",
    "does not exist",
    "permission denied for database",
    "is not permitted to log in",
)
"""Server messages that refuse a login rather than fail to reach it. psycopg gives a failed
connection no SQLSTATE, so the message is the only signal; a server whose messages are
localized matches none of these, and its refusals stay ``75``."""


async def _probe(dsn: str) -> None:
    """Connect once, so a bad DSN fails at once and says why rather than as a pool timeout.

    A connection string psycopg cannot parse is reported without its text, which may hold the
    password. A failed connection keeps libpq's message, which names the host and user only,
    and exits ``78`` when the server refused the login, since retrying cannot fix that. The
    leg is judged first, in report mode: the command runs outside any runtime's posture.
    """

    import psycopg
    from psycopg.conninfo import conninfo_to_dict

    from forze.application.contracts.transport import DEFAULT_TRANSPORT_GUARD
    from forze_postgres.kernel.transport import leg

    try:
        conninfo_to_dict(dsn)

    except psycopg.Error:
        _fail(f"{DSN_ENV} is not a valid Postgres connection string.", EXIT_CONFIG)

    DEFAULT_TRANSPORT_GUARD.admit(leg(dsn, target=_TRANSPORT_TARGET))

    try:
        connection = await psycopg.AsyncConnection.connect(dsn, connect_timeout=10)

    except psycopg.OperationalError as error:
        message = str(error).strip()
        refused = any(marker in message.lower() for marker in _LOGIN_REFUSED)
        _fail(
            f"Cannot connect with {DSN_ENV}: {message}", EXIT_CONFIG if refused else EXIT_TEMPFAIL
        )

    await connection.close()


def _run[T](coroutine: Coroutine[Any, Any, T]) -> T:
    """Run *coroutine* on a loop psycopg can use: a selector loop on Windows, where the
    default proactor loop is refused."""

    if sys.platform == "win32":
        return asyncio.run(coroutine, loop_factory=asyncio.SelectorEventLoop)

    return asyncio.run(coroutine)


def _exit_for(error: CoreException) -> int:
    from forze.base.exceptions import ExceptionKind, exception_egress_policy
    from forze_postgres.kernel.client.errors import PRIVILEGE_DENIED_CODE

    kind = error.kind

    # The client maps a missing grant to ``internal``; for the diff it is the role's setup.
    if error.code == PRIVILEGE_DENIED_CODE:
        return EXIT_CONFIG

    if kind in (ExceptionKind.AUTHENTICATION, ExceptionKind.AUTHORIZATION):
        return EXIT_CONFIG

    if exception_egress_policy(kind).retryable or kind is ExceptionKind.INFRASTRUCTURE:
        return EXIT_TEMPFAIL

    if kind is ExceptionKind.CONFIGURATION:
        return EXIT_CONFIG

    return EXIT_INTERNAL


@schema_app.command(
    "diff", help=f"Print the SQL that brings a live database to this forze version.\n\n{_ROLE_NOTE}"
)
def diff_command(
    deps: str = typer.Option(..., "--deps", metavar="MODULE:ATTR", help=_DEPS_HELP),
    specs: str | None = typer.Option(None, "--specs", metavar="MODULE:ATTR", help=_SPECS_HELP),
    check: bool = typer.Option(
        False,
        "--check",
        help=(
            "Print nothing; exit 0 when there is nothing to apply, 10 on a delta, 11 when a "
            "person is needed."
        ),
    ),
    tenant: list[str] = typer.Option([], "--tenant", metavar="UUID", help=_TENANT_HELP),
    keep_retired: bool = typer.Option(
        False,
        "--keep-retired",
        help=(
            "Leave indexes forze has retired alone: print no drop, refusal or warning for any "
            "index with a retired shape's keys."
        ),
    ),
    dsn: str | None = typer.Option(None, "--dsn", hidden=True),
) -> None:
    if dsn is not None:
        _fail(
            f"Pass the DSN in {DSN_ENV}, never as a flag: a flag leaks it to shell history and ps.",
            EXIT_USAGE,
        )

    require_postgres()

    from forze.base.exceptions import CoreException
    from forze_postgres.kernel.catalog.owned import diff_outcome, render_diff

    url = os.environ.get(DSN_ENV)

    if not url:
        _fail(f"{DSN_ENV} is not set. {_ROLE_NOTE}", EXIT_CONFIG)

    relations = _relations(deps, tenant, specs)

    try:
        deltas = _run(
            _read_deltas(
                url,
                relations.tables,
                bookkeeping=relations.bookkeeping,
                keep_retired=keep_retired,
            )
        )

    except CoreException as error:
        _fail(f"Cannot read the catalog: {error.summary}", _exit_for(error))

    if not check:
        typer.echo(render_diff(deltas, version=__version__), nl=False)

    outcome = diff_outcome(deltas)

    # A skipped relation was never compared, so the diff cannot say it is in sync.
    if outcome == "refusal" or relations.skipped or relations.bookkeeping_skipped:
        raise typer.Exit(code=EXIT_REFUSAL)

    if outcome == "delta":
        raise typer.Exit(code=EXIT_DELTA)
