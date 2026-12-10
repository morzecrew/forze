"""Integration: every framework document table, created from ``forze schema sql --specs``,
passes startup document validation without a warning and diffs clean (RFC 0080 §5.7).

The unit tests run the validator's column checks over a catalog built from the render. This
runs the whole document step and the diff against the catalog Postgres itself reports, so the
types, defaults and indexes the render prints are the ones Postgres reads back.
"""

from __future__ import annotations

from typing import Final
from unittest.mock import patch
from uuid import uuid4

import pytest
from psycopg import sql

from forze.application.contracts.crypto import FieldEncryption
from forze.application.contracts.document import DocumentIndex, DocumentSpec
from forze.application.contracts.inventory import SpecRegistry, SpecSource
from forze.application.execution import Deps
from forze.domain.models import BaseDTO, Document, ReadDocument
from forze_kits.integrations.audit import audit_record_spec, audit_spec_contributions
from forze_postgres import PostgresClient, PostgresDepsModule, owned_relations
from forze_postgres.execution.deps.keys import PostgresIntrospectorDepKey
from forze_postgres.execution.lifecycle import (
    PostgresDocumentSchemaValidationHook,
    postgres_document_schema_specs,
)
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector
from forze_postgres.kernel.catalog.owned import diff_relation, read_catalog, render_sql
from forze_postgres.kernel.client.value_objects import PostgresTransactionOptions
from tests.support.execution_context import context_from_deps
from tests.support.framework_documents import (
    document_config,
    framework_document_specs,
    framework_registry,
)
from tests.support.sql_statements import split_sql

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #

_TENANT_AWARE: Final = frozenset({"audit_events", "jobs", "realtime-mailbox", "realtime-cursors"})
"""The collections their docs say to wire tenant-aware."""

_LOGGER: Final = "forze_postgres.kernel.catalog.validation.validate_schema.logger"


def _deps(schema: str) -> PostgresDepsModule:
    return PostgresDepsModule(
        client=PostgresClient(),
        rw_documents={
            str(spec.name): document_config(
                schema, str(spec.name), tenant_aware=str(spec.name) in _TENANT_AWARE
            )
            for spec in framework_document_specs()
        },
    )


async def test_every_framework_table_from_the_render_validates_and_diffs_clean(
    pg_client: PostgresClient,
) -> None:
    schema = f"owned_docs_{uuid4().hex[:8]}"
    deps = _deps(schema)
    registry = framework_registry()
    relations = owned_relations(deps, specs=registry)

    assert len(relations.documents) == len(framework_document_specs())
    assert relations.bound == ()

    await pg_client.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    for statement in split_sql(render_sql(relations.tables, version="9.9.9")):
        await pg_client.execute(sql.SQL(statement))  # type: ignore[arg-type]

    introspector = PostgresIntrospector(client=pg_client)
    ctx = context_from_deps(Deps.plain({PostgresIntrospectorDepKey: introspector}))
    specs = postgres_document_schema_specs(registry, deps)

    with patch(_LOGGER) as log:
        await PostgresDocumentSchemaValidationHook(specs=specs)(ctx)

    assert log.warning.call_args_list == []

    options = PostgresTransactionOptions(read_only=True, isolation="repeatable_read")

    async with pg_client.transaction(options=options):
        deltas = [
            diff_relation(relation, await read_catalog(introspector, relation))
            for relation in relations.documents
        ]

    assert {delta.relation.name: delta.blocks for delta in deltas if delta.blocks} == {}


async def test_a_sealed_field_rendered_as_text_validates(pg_client: PostgresClient) -> None:
    # Ciphertext is a base64 string whatever the field's type, so the render prints text and
    # validation must accept it there, a sealed dict included.
    schema = f"owned_sealed_{uuid4().hex[:8]}"
    sealed = audit_record_spec(encryption=FieldEncryption(encrypted=frozenset({"metadata"})))
    registry = audit_spec_contributions(sealed).freeze()
    deps = PostgresDepsModule(
        client=PostgresClient(),
        rw_documents={"audit_events": document_config(schema, "audit_events", tenant_aware=True)},
    )
    relations = owned_relations(deps, specs=registry)

    assert [c.type for c in relations.documents[0].shape.columns if c.name == "metadata"] == [
        "text"
    ]

    await pg_client.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    for statement in split_sql(render_sql(relations.tables, version="9.9.9")):
        await pg_client.execute(sql.SQL(statement))  # type: ignore[arg-type]

    introspector = PostgresIntrospector(client=pg_client)
    ctx = context_from_deps(Deps.plain({PostgresIntrospectorDepKey: introspector}))

    await PostgresDocumentSchemaValidationHook(
        specs=postgres_document_schema_specs(registry, deps)
    )(ctx)


class _Ranked(Document):
    order: int
    user: str | None = None


class _RankedRead(ReadDocument):
    order: int
    user: str | None = None


async def test_a_field_named_for_a_keyword_is_quoted_in_its_index(
    pg_client: PostgresClient,
) -> None:
    # `order` and `user` are reserved: the render quotes them in the index as in the table,
    # and the diff matches the index Postgres reads back.
    schema = f"owned_keyword_{uuid4().hex[:8]}"
    ranked = DocumentSpec(
        name="ranked",
        read=_RankedRead,
        write={"domain": _Ranked, "create_cmd": BaseDTO},
        required_indexes=(DocumentIndex(fields=("order", "user"), unique=True),),
    )
    registry = SpecRegistry().register(ranked, source=SpecSource.FRAMEWORK).freeze()
    deps = PostgresDepsModule(
        client=PostgresClient(),
        rw_documents={"ranked": document_config(schema, "ranked", tenant_aware=True)},
    )
    relations = owned_relations(deps, specs=registry)

    await pg_client.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    for statement in split_sql(render_sql(relations.tables, version="9.9.9")):
        await pg_client.execute(sql.SQL(statement))  # type: ignore[arg-type]

    introspector = PostgresIntrospector(client=pg_client)
    options = PostgresTransactionOptions(read_only=True, isolation="repeatable_read")

    async with pg_client.transaction(options=options):
        (relation,) = relations.documents
        delta = diff_relation(relation, await read_catalog(introspector, relation))

    assert delta.blocks == ()


class _Tagged(Document):
    tag: str
    rank: int = 0


class _TaggedRead(ReadDocument):
    tag: str
    rank: int = 0


@pytest.mark.parametrize(
    ("unique_sql", "serves"),
    [
        ("ALTER TABLE {} ADD UNIQUE (tag, rank)", True),
        ("ALTER TABLE {} ADD UNIQUE (tag, rank) DEFERRABLE INITIALLY DEFERRED", True),
        ("CREATE UNIQUE INDEX ON {} (tag, rank) NULLS NOT DISTINCT", True),
        ("ALTER TABLE {} ADD UNIQUE (rank, tag)", False),
    ],
    ids=["constraint", "deferrable", "nulls-not-distinct", "other-order"],
)
async def test_a_unique_index_on_the_same_keys_serves_a_plain_declaration(
    pg_client: PostgresClient, unique_sql: str, serves: bool
) -> None:
    # A plain index only speeds reads, and a unique one over the same keys in the same order
    # serves every read it would: the diff must not ask for a duplicate. Uniqueness, nulls
    # and deferral change no read; the key order does.
    schema = f"owned_unique_{uuid4().hex[:8]}"
    tagged = DocumentSpec(
        name="tagged",
        read=_TaggedRead,
        write={"domain": _Tagged, "create_cmd": BaseDTO},
        required_indexes=(DocumentIndex(fields=("tag", "rank")),),
    )
    registry = SpecRegistry().register(tagged, source=SpecSource.FRAMEWORK).freeze()
    deps = PostgresDepsModule(
        client=PostgresClient(),
        rw_documents={"tagged": document_config(schema, "tagged", tenant_aware=False)},
    )
    relations = owned_relations(deps, specs=registry)

    await pg_client.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    # The table without the plain index the render declares, then the unique one instead.
    for statement in split_sql(render_sql(relations.tables, version="9.9.9")):
        if "INDEX" not in statement.upper():
            await pg_client.execute(sql.SQL(statement))  # type: ignore[arg-type]

    table = sql.Identifier(schema, "tagged")
    await pg_client.execute(sql.SQL(unique_sql).format(table))  # type: ignore[arg-type]

    introspector = PostgresIntrospector(client=pg_client)
    options = PostgresTransactionOptions(read_only=True, isolation="repeatable_read")

    async with pg_client.transaction(options=options):
        (relation,) = relations.documents
        delta = diff_relation(relation, await read_catalog(introspector, relation))

    assert (delta.blocks == ()) is serves


async def test_a_unique_index_over_part_of_a_declared_key_is_reported_by_both(
    pg_client: PostgresClient,
) -> None:
    # The pair index from before the scope column, beside the declared key. One with a
    # predicate on the scope column may hold it to one value, and an expression is no column:
    # neither is reported.
    schema = f"owned_narrow_{uuid4().hex[:8]}"
    deps = _deps(schema)
    registry = framework_registry()
    relations = owned_relations(deps, specs=registry)

    await pg_client.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    for statement in split_sql(render_sql(relations.tables, version="9.9.9")):
        await pg_client.execute(sql.SQL(statement))  # type: ignore[arg-type]

    (relation,) = [r for r in relations.documents if r.route == "authz_principal_role_bindings"]
    table = sql.Identifier(relation.schema, relation.name)

    for index in (
        "CREATE UNIQUE INDEX pair ON {} (role_id, principal_id)",
        "CREATE UNIQUE INDEX pinned ON {} (principal_id, role_id) WHERE scope_tenant_id IS NULL",
        "CREATE UNIQUE INDEX computed ON {} (principal_id, lower(role_id::text))",
    ):
        await pg_client.execute(sql.SQL(index).format(table))  # type: ignore[arg-type]

    introspector = PostgresIntrospector(client=pg_client)
    ctx = context_from_deps(Deps.plain({PostgresIntrospectorDepKey: introspector}))

    with patch(_LOGGER) as log:
        await PostgresDocumentSchemaValidationHook(
            specs=postgres_document_schema_specs(registry, deps)
        )(ctx)

    warnings = [call.args[0] % call.args[1:] for call in log.warning.call_args_list]

    assert len(warnings) == 1
    assert f"unique index {schema}.pair on" in warnings[0]
    assert "(principal_id, role_id, scope_tenant_id)" in warnings[0]

    options = PostgresTransactionOptions(read_only=True, isolation="repeatable_read")

    async with pg_client.transaction(options=options):
        delta = diff_relation(relation, await read_catalog(introspector, relation))

    assert [block.finding for block in delta.blocks] == ["narrowing_unique"]
    assert delta.blocks[0].commented == (f"DROP INDEX CONCURRENTLY {schema}.pair;",)
