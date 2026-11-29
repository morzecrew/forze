"""Integration: a document route kept with ``bookkeeping_strategy="database"`` works on tables
that carry only the triggers ``forze schema sql`` prints, and ``forze schema diff`` finds one
that was dropped."""

from __future__ import annotations

from typing import Any, LiteralString, cast
from uuid import uuid4

import attrs
import pytest
from psycopg import sql

from forze.application.contracts.document import (
    DocumentCommandDepKey,
    DocumentQueryDepKey,
    DocumentSpec,
    DocumentWriteTypes,
)
from forze.application.execution import Deps, ExecutionContext
from forze.base.exceptions import CoreException
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from forze_postgres import PostgresClient, PostgresDepsModule, owned_relations
from forze_postgres.execution.deps import ConfigurablePostgresDocument
from forze_postgres.execution.deps.configs import PostgresDocumentConfig
from forze_postgres.execution.deps.keys import PostgresClientDepKey, PostgresIntrospectorDepKey
from forze_postgres.execution.lifecycle import (
    PostgresDocumentSchemaValidationHook,
    postgres_document_schema_specs,
)
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector
from forze_postgres.kernel.catalog.owned import (
    BookkeepingBinding,
    bookkeeping_blocks,
    diff_bookkeeping,
    diff_relation,
    read_bookkeeping_catalog,
    read_catalog,
    render_diff,
    render_sql,
)
from tests.support.document_merge_update import (
    MergeCreate,
    MergeDoc,
    MergeRead,
    MergeUpdate,
    assert_update_matching_refuses_a_merge,
    assert_updates_merge,
    assert_updates_replace,
)
from tests.support.execution_context import context_from_deps
from tests.support.framework_documents import framework_document_specs, framework_registry
from tests.support.owned_schema import create_document_table
from tests.support.sql_statements import split_sql

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #


async def _apply(client: PostgresClient, text: str) -> None:
    for statement in split_sql(text):
        await client.execute(sql.SQL(cast(LiteralString, statement)))


async def _install_bookkeeping(client: PostgresClient, *bindings: BookkeepingBinding) -> None:
    await _apply(
        client, render_sql([], version="9.9.9", after=bookkeeping_blocks(bindings, version="9.9.9"))
    )


def _context(client: PostgresClient, config: PostgresDocumentConfig) -> ExecutionContext:
    doc = ConfigurablePostgresDocument(config=config)

    return context_from_deps(
        Deps.plain(
            {
                PostgresClientDepKey: client,
                PostgresIntrospectorDepKey: PostgresIntrospector(client=client),
                DocumentQueryDepKey: doc,
                DocumentCommandDepKey: doc,
            }
        )
    )


async def _schema(client: PostgresClient) -> str:
    schema = f"bk_{uuid4().hex[:10]}"
    await client.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    return schema


# ....................... #

MERGE_SPEC = DocumentSpec(
    name="bk_merge",
    read=MergeRead,
    write=DocumentWriteTypes(domain=MergeDoc, create_cmd=MergeCreate, update_cmd=MergeUpdate),
)


async def test_the_document_battery_runs_on_the_printed_triggers(pg_client: PostgresClient) -> None:
    schema = await _schema(pg_client)
    await create_document_table(pg_client, MERGE_SPEC, schema, "merge")
    await _install_bookkeeping(
        pg_client, BookkeepingBinding(route="merge", schema=schema, table="merge")
    )
    ctx = _context(
        pg_client,
        PostgresDocumentConfig(
            read=(schema, "merge"), write=(schema, "merge"), bookkeeping_strategy="database"
        ),
    )
    command, query = ctx.document.command(MERGE_SPEC), ctx.document.query(MERGE_SPEC)

    await assert_updates_merge(command, query)
    await assert_updates_replace(command, query)
    await assert_update_matching_refuses_a_merge(command, query)


# ....................... #


class _Fields(BaseDTO):
    name: str
    note: str = ""


class HistDoc(Document, _Fields):
    pass


class HistCreate(CreateDocumentCmd, _Fields):
    pass


class HistUpdate(BaseDTO):
    name: str | None = None
    note: str | None = None


class HistRead(ReadDocument, _Fields):
    pass


HIST_SPEC = DocumentSpec(
    name="bk_hist",
    read=HistRead,
    write=DocumentWriteTypes(domain=HistDoc, create_cmd=HistCreate, update_cmd=HistUpdate),
    history_enabled=True,
)


async def _history(client: PostgresClient, schema: str) -> list[tuple[Any, int, str]]:
    rows = await client.fetch_all(
        sql.SQL("SELECT id, rev, data->>'name' AS name, source FROM {} ORDER BY id, rev").format(
            sql.Identifier(schema, "hist_history")
        ),
        row_factory="dict",
    )
    assert {row["source"] for row in rows} <= {f"{schema}.hist"}

    return [(row["id"], row["rev"], row["name"]) for row in rows]


async def test_the_printed_triggers_keep_rev_time_and_history(pg_client: PostgresClient) -> None:
    schema = await _schema(pg_client)
    # Forze prints no history table, nor the table of a spec that keeps history: both are
    # the application's. Only the triggers come from the render.
    await create_document_table(
        pg_client, attrs.evolve(HIST_SPEC, history_enabled=False), schema, "hist"
    )
    await pg_client.execute(
        sql.SQL(
            "CREATE TABLE {} (source text NOT NULL, id uuid NOT NULL, rev integer NOT NULL, "
            "created_at timestamptz NOT NULL, data jsonb NOT NULL, PRIMARY KEY (source, id, rev))"
        ).format(sql.Identifier(schema, "hist_history"))
    )
    await _install_bookkeeping(
        pg_client,
        BookkeepingBinding(
            route="hist", schema=schema, table="hist", history=(schema, "hist_history")
        ),
    )
    ctx = _context(
        pg_client,
        PostgresDocumentConfig(
            read=(schema, "hist"),
            write=(schema, "hist"),
            history=(schema, "hist_history"),
            bookkeeping_strategy="database",
        ),
    )
    command = ctx.document.command(HIST_SPEC)

    one, two = (
        await command.create(HistCreate(name="a1")),
        await command.create(HistCreate(name="b1")),
    )
    moved = await command.update(one.id, one.rev, HistUpdate(name="a2"))

    assert moved.rev == 2
    assert moved.last_update_at >= one.last_update_at

    # A set-based update leaves last_update_at to the trigger, which moves it.
    updated = await command.update_matching(
        {"$values": {"id": {"$in": [one.id, two.id]}}}, HistUpdate(note="all")
    )
    after = {row.id: row for row in updated}

    assert len(updated) == 2
    assert (after[one.id].rev, after[two.id].rev) == (3, 2)
    assert after[two.id].last_update_at > two.last_update_at

    # An update at an older revision merges against the history row the trigger wrote.
    merged = await command.update(one.id, 2, HistUpdate(name="a4"))

    assert (merged.rev, merged.name, merged.note) == (4, "a4", "all")
    assert sorted(await _history(pg_client, schema)) == sorted(
        [
            (one.id, 1, "a1"),
            (one.id, 2, "a2"),
            (one.id, 3, "a2"),
            (one.id, 4, "a4"),
            (two.id, 1, "b1"),
            (two.id, 2, "b1"),
        ]
    )


# ....................... #


def _framework_deps(schema: str) -> PostgresDepsModule:
    return PostgresDepsModule(
        client=PostgresClient(),
        rw_documents={
            str(spec.name): PostgresDocumentConfig(
                read=(schema, str(spec.name)),
                write=(schema, str(spec.name)),
                bookkeeping_strategy="database",
                tenant_aware=str(spec.name)
                in {"audit_events", "jobs", "realtime-mailbox", "realtime-cursors"},
            )
            for spec in framework_document_specs()
        },
    )


async def _diff(client: PostgresClient, relations: Any) -> list[Any]:
    introspector = PostgresIntrospector(client=client)

    async with client.transaction():
        deltas = [
            diff_relation(relation, await read_catalog(introspector, relation))
            for relation in relations.tables
        ]
        catalog = await read_bookkeeping_catalog(introspector, relations.bookkeeping)
        deltas.extend(diff_bookkeeping(relations.bookkeeping, catalog))

    return [delta for delta in deltas if delta.blocks]


async def test_the_render_validates_and_the_diff_finds_a_dropped_trigger(
    pg_client: PostgresClient,
) -> None:
    schema = await _schema(pg_client)
    deps = _framework_deps(schema)
    registry = framework_registry()
    relations = owned_relations(deps, specs=registry)

    assert len(relations.bookkeeping) == len(framework_document_specs())

    after = bookkeeping_blocks(relations.bookkeeping, version="9.9.9")
    await _apply(pg_client, render_sql(relations.tables, version="9.9.9", after=after))

    ctx = context_from_deps(
        Deps.plain({PostgresIntrospectorDepKey: PostgresIntrospector(client=pg_client)})
    )
    hook = PostgresDocumentSchemaValidationHook(
        specs=postgres_document_schema_specs(registry, deps)
    )
    await hook(ctx)

    assert await _diff(pg_client, relations) == []

    dropped = relations.bookkeeping[0]
    await pg_client.execute(
        sql.SQL("DROP TRIGGER forze_bump_revision ON {}").format(
            sql.Identifier(dropped.schema, dropped.table)
        )
    )

    (delta,) = await _diff(pg_client, relations)
    (block,) = delta.statements

    assert block.statement is not None
    assert block.statement.startswith("CREATE TRIGGER forze_bump_revision BEFORE UPDATE")

    # A fresh introspector: one caches the triggers it read.
    ctx = context_from_deps(
        Deps.plain({PostgresIntrospectorDepKey: PostgresIntrospector(client=pg_client)})
    )

    with pytest.raises(CoreException) as refused:
        await hook(ctx)

    assert refused.value.code == "postgres_bookkeeping_validation_failed"

    await _apply(pg_client, block.statement)

    assert await _diff(pg_client, relations) == []


# ....................... #


async def _bookkeeping_diff(client: PostgresClient, *bindings: BookkeepingBinding) -> list[Any]:
    introspector = PostgresIntrospector(client=client)

    async with client.transaction():
        catalog = await read_bookkeeping_catalog(introspector, bindings)

    return diff_bookkeeping(bindings, catalog)


async def test_a_tenant_aware_history_row_carries_the_tenant(pg_client: PostgresClient) -> None:
    schema = await _schema(pg_client)
    await _apply(
        pg_client,
        f"""
        CREATE TABLE {schema}.t (
            id uuid PRIMARY KEY, tenant_id uuid NOT NULL, rev integer NOT NULL,
            created_at timestamptz NOT NULL, last_update_at timestamptz NOT NULL, name text
        );
        CREATE TABLE {schema}.t_history (
            source text NOT NULL, tenant_id uuid NOT NULL, id uuid NOT NULL,
            rev integer NOT NULL, created_at timestamptz NOT NULL, data jsonb NOT NULL
        );
        """,
    )
    binding = BookkeepingBinding(
        route="t", schema=schema, table="t", history=(schema, "t_history"), tenant_aware=True
    )
    await _install_bookkeeping(pg_client, binding)
    tenant, pk = uuid4(), uuid4()

    await _apply(
        pg_client,
        f"INSERT INTO {schema}.t VALUES ('{pk}', '{tenant}', 1, now(), now(), 'a');"
        f"UPDATE {schema}.t SET name = 'b' WHERE id = '{pk}';",
    )
    rows = await pg_client.fetch_all(
        sql.SQL("SELECT tenant_id, rev FROM {} ORDER BY rev").format(
            sql.Identifier(schema, "t_history")
        ),
        row_factory="dict",
    )

    assert [(row["tenant_id"], row["rev"]) for row in rows] == [(tenant, 1), (tenant, 2)]


async def _partitioned(client: PostgresClient) -> str:
    schema = await _schema(client)
    await _apply(
        client,
        f"""
        CREATE TABLE {schema}.p (
            id uuid NOT NULL, rev integer NOT NULL, created_at timestamptz NOT NULL,
            last_update_at timestamptz NOT NULL, PRIMARY KEY (id)
        ) PARTITION BY HASH (id);
        CREATE TABLE {schema}.p0 PARTITION OF {schema}.p FOR VALUES WITH (MODULUS 2, REMAINDER 0);
        CREATE TABLE {schema}.p1 PARTITION OF {schema}.p FOR VALUES WITH (MODULUS 2, REMAINDER 1);
        """,
    )
    await _install_bookkeeping(client, BookkeepingBinding(route="p", schema=schema, table="p"))

    return schema


async def test_a_leaf_inheriting_the_bump_gets_no_second_one(pg_client: PostgresClient) -> None:
    schema = await _partitioned(pg_client)
    leaf = BookkeepingBinding(route="leaf", schema=schema, table="p0")

    assert await _bookkeeping_diff(pg_client, leaf) == []


async def test_a_leaf_with_its_bump_disabled_is_named(pg_client: PostgresClient) -> None:
    schema = await _partitioned(pg_client)
    parent = BookkeepingBinding(route="p", schema=schema, table="p")

    assert await _bookkeeping_diff(pg_client, parent) == []

    await pg_client.execute(
        sql.SQL("ALTER TABLE {} DISABLE TRIGGER forze_bump_revision").format(
            sql.Identifier(schema, "p1")
        )
    )
    (delta,) = await _bookkeeping_diff(pg_client, parent)
    (warning,) = delta.warnings

    assert warning.finding == "bookkeeping_partition_unbumped"
    assert "p1" in " ".join(warning.comments)


async def test_startup_refuses_a_bump_restricted_to_some_columns(pg_client: PostgresClient) -> None:
    from forze_postgres.kernel.catalog.validation.validate_bookkeeping import (
        PostgresDocumentBookkeepingSpec,
        validate_postgres_document_bookkeeping,
    )

    schema = await _schema(pg_client)
    await _apply(
        pg_client,
        f"""
        CREATE TABLE {schema}.r (id uuid PRIMARY KEY, rev integer NOT NULL, name text, note text);
        CREATE FUNCTION {schema}.bump() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN NEW.rev := OLD.rev + 1; RETURN NEW; END; $$;
        CREATE TRIGGER r_bump BEFORE UPDATE OF name ON {schema}.r
            FOR EACH ROW EXECUTE FUNCTION {schema}.bump();
        """,
    )
    spec = PostgresDocumentBookkeepingSpec(
        name="r", bookkeeping_strategy="database", write_relation=(schema, "r")
    )

    with pytest.raises(CoreException) as refused:
        await validate_postgres_document_bookkeeping(PostgresIntrospector(client=pg_client), [spec])

    assert refused.value.code == "postgres_bookkeeping_validation_failed"


async def test_a_function_of_a_forze_name_returning_no_trigger_is_refused(
    pg_client: PostgresClient,
) -> None:
    schema = await _schema(pg_client)
    await _apply(
        pg_client,
        f"CREATE TABLE {schema}.t (id uuid PRIMARY KEY, rev integer NOT NULL);"
        f"CREATE FUNCTION {schema}.forze_bump_revision() RETURNS void LANGUAGE sql AS 'SELECT';",
    )

    deltas = await _bookkeeping_diff(
        pg_client, BookkeepingBinding(route="t", schema=schema, table="t")
    )

    assert [block.finding for delta in deltas for block in delta.refusals] == [
        "bookkeeping_function_not_trigger"
    ]


async def _bare_partitioned(client: PostgresClient) -> str:
    schema = await _schema(client)
    await _apply(
        client,
        f"""
        CREATE TABLE {schema}.p (
            id uuid NOT NULL, rev integer NOT NULL, created_at timestamptz NOT NULL,
            last_update_at timestamptz NOT NULL, PRIMARY KEY (id)
        ) PARTITION BY HASH (id);
        CREATE TABLE {schema}.p0 PARTITION OF {schema}.p FOR VALUES WITH (MODULUS 2, REMAINDER 0);
        CREATE TABLE {schema}.p1 PARTITION OF {schema}.p FOR VALUES WITH (MODULUS 2, REMAINDER 1);
        """,
    )

    return schema


async def test_leaves_bumping_on_their_own_get_no_clone_from_the_parent(
    pg_client: PostgresClient,
) -> None:
    schema = await _bare_partitioned(pg_client)
    await _apply(
        pg_client,
        f"""
        CREATE FUNCTION {schema}.own_bump() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN NEW.rev := OLD.rev + 1; RETURN NEW; END; $$;
        CREATE TRIGGER z_bump BEFORE UPDATE ON {schema}.p0
            FOR EACH ROW EXECUTE FUNCTION {schema}.own_bump();
        CREATE TRIGGER z_bump BEFORE UPDATE ON {schema}.p1
            FOR EACH ROW EXECUTE FUNCTION {schema}.own_bump();
        """,
    )
    parent = BookkeepingBinding(route="p", schema=schema, table="p")

    deltas = await _bookkeeping_diff(pg_client, parent)
    statements = [block.statement or "" for delta in deltas for block in delta.statements]

    assert not any("CREATE TRIGGER" in statement for statement in statements)


async def test_a_bound_parent_and_leaf_get_one_bump_that_applies(
    pg_client: PostgresClient,
) -> None:
    schema = await _bare_partitioned(pg_client)
    bindings = (
        BookkeepingBinding(route="leaf", schema=schema, table="p0"),
        BookkeepingBinding(route="p", schema=schema, table="p"),
    )

    text = render_diff(await _bookkeeping_diff(pg_client, *bindings), version="9.9.9")
    await _apply(pg_client, text)

    assert await _bookkeeping_diff(pg_client, *bindings) == []


async def _creates_a_bump(client: PostgresClient, *bindings: BookkeepingBinding) -> bool:
    deltas = await _bookkeeping_diff(client, *bindings)

    return any(
        "CREATE TRIGGER forze_bump_revision" in (block.statement or "")
        for delta in deltas
        for block in delta.statements
    )


async def test_a_leaf_bumping_on_some_columns_gets_no_clone_from_the_parent(
    pg_client: PostgresClient,
) -> None:
    schema = await _bare_partitioned(pg_client)
    await _apply(
        pg_client,
        f"""
        CREATE FUNCTION {schema}.own_bump() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN NEW.rev := OLD.rev + 1; RETURN NEW; END; $$;
        CREATE TRIGGER z_bump BEFORE UPDATE OF rev ON {schema}.p0
            FOR EACH ROW EXECUTE FUNCTION {schema}.own_bump();
        """,
    )

    assert not await _creates_a_bump(
        pg_client, BookkeepingBinding(route="p", schema=schema, table="p")
    )


async def test_a_partitioned_partition_bumping_on_its_own_gets_no_bump_from_above(
    pg_client: PostgresClient,
) -> None:
    schema = await _schema(pg_client)
    await _apply(
        pg_client,
        f"""
        CREATE TABLE {schema}.root (
            id uuid NOT NULL, rev integer NOT NULL, created_at timestamptz NOT NULL,
            last_update_at timestamptz NOT NULL, PRIMARY KEY (id)
        ) PARTITION BY HASH (id);
        CREATE TABLE {schema}.mid PARTITION OF {schema}.root
            FOR VALUES WITH (MODULUS 1, REMAINDER 0) PARTITION BY HASH (id);
        CREATE TABLE {schema}.leaf PARTITION OF {schema}.mid
            FOR VALUES WITH (MODULUS 1, REMAINDER 0);
        CREATE FUNCTION {schema}.own_bump() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN NEW.rev := OLD.rev + 1; RETURN NEW; END; $$;
        CREATE TRIGGER z_bump BEFORE UPDATE ON {schema}.mid
            FOR EACH ROW EXECUTE FUNCTION {schema}.own_bump();
        """,
    )

    assert not await _creates_a_bump(
        pg_client, BookkeepingBinding(route="root", schema=schema, table="root")
    )


async def test_the_printed_sql_bumps_a_bound_parent_and_leaf_once(
    pg_client: PostgresClient,
) -> None:
    schema = await _bare_partitioned(pg_client)
    # The leaf's route sorts first, so its trigger would be printed before the parent's.
    bindings = (
        BookkeepingBinding(route="a_leaf", schema=schema, table="p0"),
        BookkeepingBinding(route="b_parent", schema=schema, table="p"),
    )
    await _install_bookkeeping(pg_client, *bindings)
    pk = await pg_client.fetch_value(
        sql.SQL("INSERT INTO {} VALUES (gen_random_uuid(), 1, now(), now()) RETURNING id").format(
            sql.Identifier(schema, "p")
        )
    )

    await pg_client.execute(
        sql.SQL("UPDATE {} SET rev = rev WHERE id = %s").format(sql.Identifier(schema, "p")),
        [pk],
    )
    rev = await pg_client.fetch_value(
        sql.SQL("SELECT rev FROM {} WHERE id = %s").format(sql.Identifier(schema, "p")), [pk]
    )

    assert rev == 2
    assert await _bookkeeping_diff(pg_client, *bindings) == []


async def test_a_clone_in_another_schema_than_its_parent_is_in_sync(
    pg_client: PostgresClient,
) -> None:
    schema = await _bare_partitioned(pg_client)
    other = await _schema(pg_client)
    await _apply(
        pg_client,
        f"ALTER TABLE {schema}.p DETACH PARTITION {schema}.p1;"
        f"ALTER TABLE {schema}.p1 SET SCHEMA {other};"
        f"ALTER TABLE {schema}.p ATTACH PARTITION {other}.p1 "
        "FOR VALUES WITH (MODULUS 2, REMAINDER 1);",
    )
    bindings = (
        BookkeepingBinding(route="leaf", schema=other, table="p1"),
        BookkeepingBinding(route="p", schema=schema, table="p"),
    )
    await _install_bookkeeping(pg_client, *bindings)

    assert await _bookkeeping_diff(pg_client, *bindings) == []
