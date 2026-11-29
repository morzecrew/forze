"""History kept by a statement trigger against a row trigger, under database bookkeeping.

``forze schema sql`` writes a history row for every row a statement writes with one
``AFTER … FOR EACH STATEMENT`` trigger over its transition table: one ``INSERT … SELECT``
per statement. The alternative is an ``AFTER … FOR EACH ROW`` trigger, one insert per row.
Both tables carry forze's row-level revision bump, which has to be a row trigger.

Timed: one ``UPDATE`` of every row, as a set-based update writes, and single-row updates,
as one document update writes. Both run against a local container, where a statement costs
the server's time and next to no round trip.
"""

from __future__ import annotations

import statistics
import time
from typing import LiteralString, cast
from uuid import uuid4

import pytest

pytest.importorskip("psycopg")

from psycopg import sql

from forze_postgres.kernel.catalog.owned import BookkeepingBinding, bookkeeping_blocks, render_sql
from forze_postgres.kernel.client.client import PostgresClient
from tests.support.sql_statements import split_sql

# ----------------------- #

_ROWS = 2_000
_SINGLES = 200
_ROUNDS = 5

_ROW_HISTORY = """
CREATE FUNCTION {schema}.row_history() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE format(
        'INSERT INTO %I.%I (source, id, rev, created_at, data) VALUES ($1, $2, $3, $4, $5)',
        TG_ARGV[0], TG_ARGV[1]
    ) USING TG_ARGV[2], NEW.id, NEW.rev, NEW.last_update_at, to_jsonb(NEW);
    RETURN NULL;
END;
$$;
CREATE TRIGGER row_history AFTER INSERT OR UPDATE ON {schema}.docs
    FOR EACH ROW EXECUTE FUNCTION {schema}.row_history('{schema}', 'docs_history', '{schema}.docs');
"""


async def _run(client: PostgresClient, text: str) -> None:
    for statement in split_sql(text):
        await client.execute(sql.SQL(cast(LiteralString, statement)))


async def _setup(client: PostgresClient, *, statement_level: bool) -> str:
    schema = f"perf_bk_{uuid4().hex[:8]}"
    await _run(
        client,
        f"""
        CREATE SCHEMA {schema};
        CREATE TABLE {schema}.docs (
            id uuid PRIMARY KEY, rev integer NOT NULL, created_at timestamptz NOT NULL,
            last_update_at timestamptz NOT NULL, name text NOT NULL, qty integer NOT NULL
        );
        CREATE TABLE {schema}.docs_history (
            source text NOT NULL, id uuid NOT NULL, rev integer NOT NULL,
            created_at timestamptz NOT NULL, data jsonb NOT NULL, PRIMARY KEY (source, id, rev)
        );
        """,
    )
    history = (schema, "docs_history") if statement_level else None
    binding = BookkeepingBinding(route="docs", schema=schema, table="docs", history=history)
    await _run(
        client, render_sql([], version="perf", after=bookkeeping_blocks([binding], version="perf"))
    )

    if not statement_level:
        await _run(client, _ROW_HISTORY.format(schema=schema))

    await client.execute(
        sql.SQL(
            "INSERT INTO {} (id, rev, created_at, last_update_at, name, qty) "
            "SELECT gen_random_uuid(), 1, now(), now(), 'n' || g, g FROM generate_series(1, {}) AS g"
        ).format(sql.Identifier(schema, "docs"), sql.Literal(_ROWS))
    )

    return schema


async def _timings(client: PostgresClient, *, statement_level: bool) -> tuple[float, float]:
    schema = await _setup(client, statement_level=statement_level)
    table = sql.Identifier(schema, "docs")
    ids = [
        row["id"]
        for row in await client.fetch_all(
            sql.SQL("SELECT id FROM {} ORDER BY id LIMIT {}").format(table, sql.Literal(_SINGLES)),
            row_factory="dict",
        )
    ]
    bulk: list[float] = []
    singles: list[float] = []

    for _ in range(_ROUNDS):
        start = time.perf_counter()
        await client.execute(sql.SQL("UPDATE {} SET qty = qty + 1").format(table))
        bulk.append(time.perf_counter() - start)

        start = time.perf_counter()

        for pk in ids:
            await client.execute(
                sql.SQL("UPDATE {} SET qty = qty + 1 WHERE id = %s").format(table), [pk]
            )

        singles.append(time.perf_counter() - start)

    written = await client.fetch_value(
        sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(schema, "docs_history"))
    )
    # Both keep one row per written row: the load, then each round's bulk and single updates.
    assert written == _ROWS + _ROUNDS * (_ROWS + _SINGLES)

    return statistics.median(bulk) * 1000, statistics.median(singles) * 1000 / _SINGLES


@pytest.mark.perf
async def test_a_statement_trigger_writes_history_for_a_bulk_update_faster(
    pg_client: PostgresClient,
) -> None:
    row_bulk, row_single = await _timings(pg_client, statement_level=False)
    statement_bulk, statement_single = await _timings(pg_client, statement_level=True)

    print(
        f"\nhistory on UPDATE of {_ROWS} rows: row trigger {row_bulk:.1f} ms, "
        f"statement trigger {statement_bulk:.1f} ms"
        f"\nhistory per single-row UPDATE: row trigger {row_single:.3f} ms, "
        f"statement trigger {statement_single:.3f} ms"
    )

    assert statement_bulk < row_bulk
