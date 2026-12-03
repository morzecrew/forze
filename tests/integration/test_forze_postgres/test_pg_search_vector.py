"""Integration tests for pgvector :class:`PostgresVectorSearchAdapterV2` (KNN + filters)."""

from __future__ import annotations

import json
from uuid import UUID, uuid4

import httpx
import pytest
from pydantic import BaseModel

from forze.application.contracts.base import CursorPage, Page
from forze.application.contracts.embeddings import (
    EmbeddingsProviderDepKey,
    EmbeddingsSpec,
)
from forze.application.contracts.querying import QueryFilterExpression
from forze.application.contracts.search import SearchQueryDepKey, SearchSpec
from forze.application.execution import Deps, ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind
from forze_inference.http import (
    ConfigurableHttpEmbeddings,
    EmbeddingsHttpClientDepKey,
    HttpEmbeddingsConfig,
    InferenceHttpClient,
)
from forze_mock import MockHashEmbeddingsProvider
from forze_postgres.adapters.search import PostgresVectorSearchAdapter
from forze_postgres.adapters.search._vector_sql import vector_param_literal
from forze_postgres.execution.deps import ConfigurablePostgresSearch
from forze_postgres.execution.deps.configs import PostgresSearchConfig, VectorEngine
from forze_postgres.execution.deps.keys import (
    PostgresClientDepKey,
    PostgresIntrospectorDepKey,
)
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector
from forze_postgres.kernel.client.client import PostgresClient
from forze_postgres.kernel.gateways import PostgresQualifiedName
from tests.support.execution_context import context_from_deps

# ----------------------- #


class VecDoc(BaseModel):
    id: UUID
    label: str


class VecDocView(BaseModel):
    """Alternate read model with the same columns as :class:`VecDoc` (``return_type`` tests)."""

    id: UUID
    label: str


def _embeddings_factory(
    _ctx: ExecutionContext,
    spec: EmbeddingsSpec,
) -> MockHashEmbeddingsProvider:
    return MockHashEmbeddingsProvider(dimensions=spec.dimensions)


def _vector_search_context(
    pg_client: PostgresClient,
    *,
    table: str,
    index_name: str,
    vector_distance: str = "l2",
) -> ExecutionContext:
    return context_from_deps(Deps.plain(
            {
                PostgresClientDepKey: pg_client,
                PostgresIntrospectorDepKey: PostgresIntrospector(client=pg_client),
                SearchQueryDepKey: ConfigurablePostgresSearch(
                    config=PostgresSearchConfig(
                        index=("public", index_name),
                        read=("public", table),
                        heap=("public", table),
                        engine=VectorEngine(
                            column="emb",
                            dimensions=3,
                            embeddings_name="vec_test",
                            distance=vector_distance,  # type: ignore[arg-type]
                        ),
                    )
                ),
                EmbeddingsProviderDepKey: _embeddings_factory,
            }
        )
    )


async def _ensure_vector_extension(pg_client: PostgresClient) -> None:
    await pg_client.execute("CREATE EXTENSION IF NOT EXISTS vector")


# ....................... #


@pytest.mark.asyncio
async def test_vector_l2_knn_orders_by_nearest(pgvector_client: PostgresClient) -> None:
    """L2: query embedding is closest to the row built from the same label string (mock)."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_l2_{suffix}"
    index_name = f"idx_vec_l2_{suffix}"
    a_id, b_id = uuid4(), uuid4()

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )

    prov = MockHashEmbeddingsProvider(dimensions=3)
    v_alpha = await prov.embed_one("alpha")
    v_beta = await prov.embed_one("beta")
    la = vector_param_literal(v_alpha)
    lb = vector_param_literal(v_beta)

    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb)
        VALUES (%(a)s, 'a', '{la}'::vector), (%(b)s, 'b', '{lb}'::vector)
        """,
        {"a": a_id, "b": b_id},
    )

    spec = SearchSpec(
        name="vector_test",
        model_type=VecDoc,
        fields=["id", "label"],
    )
    ctx = _vector_search_context(
        pgvector_client, table=table, index_name=index_name, vector_distance="l2"
    )
    port = ctx.search.query(spec)
    assert isinstance(port, PostgresVectorSearchAdapter)
    _ = port.index_qname, PostgresQualifiedName("public", index_name)

    __p = await port.search_page("alpha")
    hits = __p.hits
    total = __p.count
    assert total == 2
    assert hits[0].id == a_id
    assert hits[1].id == b_id
    # Vector similarity score is surfaced (higher = nearer), index-aligned and ordered.
    assert __p.scores is not None
    assert len(__p.scores) == len(hits)
    assert __p.scores[0] >= __p.scores[1]

    __p = await port.search_page(["alpha", "beta"])
    disj = __p.hits
    n_disj = __p.count
    assert n_disj == 2
    assert {row.id for row in disj} == {a_id, b_id}
    # Each row is exactly one of the two phrases, so they tie, and the id orders a tie.
    assert [row.id for row in disj] == sorted([a_id, b_id])

    __p = await port.search_page(["alpha", "beta"], options={"phrase_combine": "all"})
    conj = __p.hits
    n_conj = __p.count
    assert n_conj == 2
    assert {row.id for row in conj} == {a_id, b_id}


@pytest.mark.asyncio
async def test_vector_l2_with_hnsw_index(pgvector_client: PostgresClient) -> None:
    """ANN index does not change KNN results for a tiny table."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_hnsw_{suffix}"
    index_name = f"idx_hnsw_{suffix}"

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        CREATE INDEX {index_name}_ann ON {table} USING hnsw (emb vector_l2_ops);
        """
    )

    prov = MockHashEmbeddingsProvider(dimensions=3)
    x, y = uuid4(), uuid4()
    vx = await prov.embed_one("xkey")
    vy = await prov.embed_one("ykey")
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES
        (%(x)s, 'x', '{vector_param_literal(vx)}'::vector),
        (%(y)s, 'y', '{vector_param_literal(vy)}'::vector)
        """,
        {"x": x, "y": y},
    )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(
        pgvector_client, table=table, index_name=index_name, vector_distance="l2"
    )
    port = ctx.search.query(spec)
    __p = await port.search_page("xkey")
    out = __p.hits
    n = __p.count
    assert n == 2
    assert out[0].id == x
    assert out[1].id == y


@pytest.mark.asyncio
async def test_vector_cosine_knn_orders_by_nearest(
    pgvector_client: PostgresClient,
) -> None:
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_cos_{suffix}"
    index_name = f"idx_vec_cos_{suffix}"
    a_id, b_id = uuid4(), uuid4()

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )

    prov = MockHashEmbeddingsProvider(dimensions=3)
    v_one = await prov.embed_one("one")
    v_two = await prov.embed_one("two")
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES
        (%(a)s, 'a', '{vector_param_literal(v_one)}'::vector),
        (%(b)s, 'b', '{vector_param_literal(v_two)}'::vector)
        """,
        {"a": a_id, "b": b_id},
    )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(
        pgvector_client, table=table, index_name=index_name, vector_distance="cosine"
    )
    port = ctx.search.query(spec)
    __p = await port.search_page("one")
    rows = __p.hits
    total = __p.count
    assert total == 2
    assert rows[0].id == a_id


@pytest.mark.asyncio
async def test_vector_inner_product_knn_orders_by_nearest(
    pgvector_client: PostgresClient,
) -> None:
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_ip_{suffix}"
    index_name = f"idx_vec_ip_{suffix}"
    a_id, b_id = uuid4(), uuid4()

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )

    prov = MockHashEmbeddingsProvider(dimensions=3)
    p_a = await prov.embed_one("ip_a")
    p_b = await prov.embed_one("ip_b")
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES
        (%(a)s, 'a', '{vector_param_literal(p_a)}'::vector),
        (%(b)s, 'b', '{vector_param_literal(p_b)}'::vector)
        """,
        {"a": a_id, "b": b_id},
    )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(
        pgvector_client,
        table=table,
        index_name=index_name,
        vector_distance="inner_product",
    )
    port = ctx.search.query(spec)
    __p = await port.search_page("ip_a")
    rows = __p.hits
    total = __p.count
    assert total == 2
    assert rows[0].id == a_id


@pytest.mark.asyncio
async def test_vector_empty_query_zero_rank_includes_all_filtered_rows(
    pgvector_client: PostgresClient,
) -> None:
    """Whitespace-only query skips embedding; every joined row gets rank 0 (tie)."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_empty_{suffix}"
    index_name = f"idx_vec_e_{suffix}"
    a_id, b_id = uuid4(), uuid4()

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    z = vector_param_literal(await prov.embed_one("z"))
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES
        (%(a)s, '1', '{z}'::vector), (%(b)s, '2', '{z}'::vector)
        """,
        {"a": a_id, "b": b_id},
    )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)
    __p = await port.search_page("   ")
    _rows = __p.hits
    total = __p.count
    assert total == 2
    # Whitespace-only query is a filter-only browse: no meaningful score.
    assert __p.scores is None


@pytest.mark.asyncio
async def test_vector_respects_eq_filter_on_projection(
    pgvector_client: PostgresClient,
) -> None:
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_flt_{suffix}"
    index_name = f"idx_vec_flt_{suffix}"

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    keep = uuid4()
    drop = uuid4()
    v_keep = await prov.embed_one("filter_me")
    v_drop = await prov.embed_one("other")
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES
        (%(k)s, 'keep', '{vector_param_literal(v_keep)}'::vector),
        (%(d)s, 'drop', '{vector_param_literal(v_drop)}'::vector)
        """,
        {"k": keep, "d": drop},
    )

    spec = SearchSpec(
        name="vector_test",
        model_type=VecDoc,
        fields=["id", "label"],
    )
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)
    flt: QueryFilterExpression = {"$values": {"label": "keep"}}
    __p = await port.search_page("filter_me", filters=flt)
    rows = __p.hits
    n = __p.count
    assert n == 1
    assert rows[0].id == keep
    assert rows[0].label == "keep"


@pytest.mark.asyncio
async def test_vector_return_count_no_matches_short_circuit(
    pgvector_client: PostgresClient,
) -> None:
    """``return_count=True`` with an empty filtered CTE returns a zero page without listing rows."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_zc_{suffix}"
    index_name = f"idx_vec_zc_{suffix}"

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    one_id = uuid4()
    v = vector_param_literal(await prov.embed_one("lonely"))
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES (%(i)s, 'only', '{v}'::vector)
        """,
        {"i": one_id},
    )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)
    impossible: QueryFilterExpression = {"$values": {"label": "nope"}}
    page = await port.search_page("lonely", filters=impossible)
    assert isinstance(page, Page)
    assert page.count == 0
    assert page.hits == []


@pytest.mark.asyncio
async def test_vector_sorts_add_secondary_order_on_tied_rank(
    pgvector_client: PostgresClient,
) -> None:
    """Whitespace query ties vector rank; ``sorts`` adds a projection ``ORDER BY`` tie-breaker."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_sort_{suffix}"
    index_name = f"idx_vec_sort_{suffix}"
    a_id, b_id = uuid4(), uuid4()

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    z = vector_param_literal(await prov.embed_one("tie"))
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES
        (%(b)s, 'b', '{z}'::vector), (%(a)s, 'a', '{z}'::vector)
        """,
        {"a": a_id, "b": b_id},
    )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)
    page = await port.search_page(" ", sorts={"label": "asc"})
    assert page.count == 2
    assert [h.label for h in page.hits] == ["a", "b"]


@pytest.mark.asyncio
async def test_vector_return_fields_and_pagination(
    pgvector_client: PostgresClient,
) -> None:
    """Tied ranks + ``sorts`` yields stable order for ``LIMIT`` / ``OFFSET`` and projections."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_rf_{suffix}"
    index_name = f"idx_vec_rf_{suffix}"
    ids = [uuid4() for _ in range(3)]
    labels = ["a", "b", "c"]

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    z = vector_param_literal(await prov.embed_one("tie"))
    for u, lb in zip(ids, labels, strict=True):
        await pgvector_client.execute(
            f"""
            INSERT INTO {table} (id, label, emb) VALUES (%(id)s, %(lb)s, '{z}'::vector)
            """,
            {"id": u, "lb": lb},
        )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)

    counted = await port.project_search_page(
        ["id", "label"],
        " ",
        sorts={"label": "asc"},
        pagination={"limit": 2, "offset": 0},
    )
    assert counted.count == 3
    assert len(counted.hits) == 2
    assert all(set(r.keys()) == {"id", "label"} for r in counted.hits)
    assert [r["label"] for r in counted.hits] == ["a", "b"]

    page2 = await port.project_search(
        ["label"],
        " ",
        sorts={"label": "asc"},
        pagination={"limit": 2, "offset": 2},
    )
    assert not isinstance(page2, Page)
    assert len(page2.hits) == 1
    assert page2.hits[0] == {"label": "c"}


@pytest.mark.asyncio
async def test_vector_search_return_type_override(
    pgvector_client: PostgresClient,
) -> None:
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_rt_{suffix}"
    index_name = f"idx_vec_rt_{suffix}"
    row_id = uuid4()

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    v = vector_param_literal(await prov.embed_one("typed"))
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES (%(i)s, 'x', '{v}'::vector)
        """,
        {"i": row_id},
    )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)
    page = await port.select_search_page(VecDocView, "typed")
    assert page.count == 1
    assert isinstance(page.hits[0], VecDocView)
    assert page.hits[0].id == row_id


@pytest.mark.asyncio
async def test_vector_search_return_type_countless_page(
    pgvector_client: PostgresClient,
) -> None:
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_rt0_{suffix}"
    index_name = f"idx_vec_rt0_{suffix}"
    row_id = uuid4()

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    v = vector_param_literal(await prov.embed_one("rt0"))
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES (%(i)s, 'y', '{v}'::vector)
        """,
        {"i": row_id},
    )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)
    page = await port.select_search(VecDocView, "rt0")
    assert not isinstance(page, Page)
    assert len(page.hits) == 1
    assert isinstance(page.hits[0], VecDocView)


@pytest.mark.asyncio
async def test_vector_search_default_model_countless_page(
    pgvector_client: PostgresClient,
) -> None:
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_nc_{suffix}"
    index_name = f"idx_vec_nc_{suffix}"

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    z = vector_param_literal(await prov.embed_one("nc"))
    u = uuid4()
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES (%(i)s, 'only', '{z}'::vector)
        """,
        {"i": u},
    )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)
    page = await port.search("nc")
    assert not isinstance(page, Page)
    assert len(page.hits) == 1
    assert isinstance(page.hits[0], VecDoc)


@pytest.mark.asyncio
async def test_vector_search_with_cursor_ranked_chains(
    pgvector_client: PostgresClient,
) -> None:
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_cur_{suffix}"
    index_name = f"idx_vec_cur_{suffix}"

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )

    prov = MockHashEmbeddingsProvider(dimensions=3)
    va = vector_param_literal(await prov.embed_one("near-a"))
    vb = vector_param_literal(await prov.embed_one("near-b"))
    vc = vector_param_literal(await prov.embed_one("near-c"))
    id_a, id_b, id_c = uuid4(), uuid4(), uuid4()
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES
        (%(a)s, 'a', '{va}'::vector),
        (%(b)s, 'b', '{vb}'::vector),
        (%(c)s, 'c', '{vc}'::vector)
        """,
        {"a": id_a, "b": id_b, "c": id_c},
    )

    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)

    p1: CursorPage = await port.project_search_cursor(
        ["id", "label"],
        "near-a",
        sorts={"label": "asc"},
        cursor={"limit": 1},
    )
    assert len(p1.hits) == 1
    assert set(p1.hits[0].keys()) == {"id", "label"}
    assert p1.has_more is True
    assert p1.next_cursor is not None

    p2 = await port.project_search_cursor(
        ["id", "label"],
        "near-a",
        sorts={"label": "asc"},
        cursor={"limit": 5, "after": p1.next_cursor},
    )
    assert len(p2.hits) == 2
    assert {p1.hits[0]["id"], *{r["id"] for r in p2.hits}} == {id_a, id_b, id_c}

    b0 = await port.project_search_cursor(
        ["id", "label"],
        "",
        sorts={"label": "asc"},
        cursor={"limit": 2},
    )
    assert len(b0.hits) == 2
    assert b0.has_more is True


@pytest.mark.asyncio
async def test_vector_search_three_term_query_multi_embed(
    pgvector_client: PostgresClient,
) -> None:
    """Three sub-queries use ``embed`` (not ``embed_one``) and multi-rank KNN SQL."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_3q_{suffix}"
    index_name = f"idx_vec_3q_{suffix}"

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    v0 = await prov.embed_one("q0")
    v1 = await prov.embed_one("q1")
    await prov.embed_one("q2")
    v_sum = [v0[i] + v1[i] for i in range(3)]
    a_id, b_id, c_id = uuid4(), uuid4(), uuid4()
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES
        (%(a)s, 'one', '{vector_param_literal(v0)}'::vector),
        (%(b)s, 'two', '{vector_param_literal(v1)}'::vector),
        (%(c)s, 'sum', '{vector_param_literal(v_sum)}'::vector);
        """,
        {"a": a_id, "b": b_id, "c": c_id},
    )
    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)
    p = await port.search_page(
        ["q0", "q1", "q2"],
        options={"phrase_combine": "all"},
    )
    assert p.count == 3
    assert {r.label for r in p.hits} == {"one", "two", "sum"}


@pytest.mark.asyncio
async def test_vector_search_with_cursor_browse_before(
    pgvector_client: PostgresClient,
) -> None:
    """No-query keyset: ``after`` + ``before`` on the same sort order (tie-break on ``id``)."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_bef_{suffix}"
    index_name = f"idx_vec_bef_{suffix}"
    a_id, b_id, c_id = uuid4(), uuid4(), uuid4()

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    z = vector_param_literal(await prov.embed_one("browse-tie"))
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES
        (%(c)s, 'c', '{z}'::vector),
        (%(a)s, 'a', '{z}'::vector),
        (%(b)s, 'b', '{z}'::vector);
        """,
        {"a": a_id, "b": b_id, "c": c_id},
    )
    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)
    p0: CursorPage = await port.project_search_cursor(
        ["id", "label"],
        "",
        sorts={"label": "asc"},
        cursor={"limit": 1},
    )
    assert len(p0.hits) == 1
    assert p0.hits[0]["label"] == "a"
    assert p0.has_more is True
    assert p0.next_cursor is not None

    p1 = await port.project_search_cursor(
        ["id", "label"],
        "",
        sorts={"label": "asc"},
        cursor={"limit": 1, "after": p0.next_cursor},
    )
    assert len(p1.hits) == 1
    assert p1.hits[0]["label"] == "b"
    assert p1.next_cursor is not None

    p_back: CursorPage = await port.project_search_cursor(
        ["id", "label"],
        "",
        sorts={"label": "asc"},
        cursor={"limit": 2, "before": p1.next_cursor},
    )
    assert len(p_back.hits) >= 1
    assert p_back.hits[0]["label"] == "a"


@pytest.mark.asyncio
async def test_vector_search_with_cursor_ranked_return_type_and_before(
    pgvector_client: PostgresClient,
) -> None:
    """KNN + secondary sort: ``return_type`` on cursor rows and a backward ``before`` page."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_rtb_{suffix}"
    index_name = f"idx_vec_rtb_{suffix}"
    a_id, b_id, c_id = uuid4(), uuid4(), uuid4()

    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )
    prov = MockHashEmbeddingsProvider(dimensions=3)
    va = vector_param_literal(await prov.embed_one("knn-a"))
    vb = vector_param_literal(await prov.embed_one("knn-b"))
    vc = vector_param_literal(await prov.embed_one("knn-c"))
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb) VALUES
        (%(a)s, 'a', '{va}'::vector),
        (%(b)s, 'b', '{vb}'::vector),
        (%(c)s, 'c', '{vc}'::vector);
        """,
        {"a": a_id, "b": b_id, "c": c_id},
    )
    spec = SearchSpec(name="vector_test", model_type=VecDoc, fields=["id", "label"])
    ctx = _vector_search_context(pgvector_client, table=table, index_name=index_name)
    port = ctx.search.query(spec)

    p0: CursorPage = await port.select_search_cursor(
        VecDocView,
        "knn-a",
        sorts={"label": "asc"},
        cursor={"limit": 1},
    )
    assert len(p0.hits) == 1
    assert isinstance(p0.hits[0], VecDocView)
    assert p0.hits[0].id in {a_id, b_id, c_id}
    assert p0.has_more is True
    assert p0.next_cursor is not None

    p1 = await port.select_search_cursor(
        VecDocView,
        "knn-a",
        sorts={"label": "asc"},
        cursor={"limit": 1, "after": p0.next_cursor},
    )
    assert len(p1.hits) == 1
    assert p1.next_cursor is not None

    p_back: CursorPage = await port.select_search_cursor(
        VecDocView,
        "knn-a",
        sorts={"label": "asc"},
        cursor={"limit": 2, "before": p1.next_cursor},
    )
    assert len(p_back.hits) >= 1
    assert p_back.hits[0].id == p0.hits[0].id


@pytest.mark.asyncio
async def test_vector_exact_total_exceeds_candidate_cap(
    pgvector_client: PostgresClient,
) -> None:
    """KNN candidate cap limits scored rows but exact total counts all matches."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_cap_{suffix}"
    index_name = f"idx_vec_cap_{suffix}"
    await pgvector_client.execute(
        f"""
        CREATE TABLE {table} (
            id uuid PRIMARY KEY,
            label text NOT NULL,
            emb vector(3) NOT NULL
        );
        """
    )

    prov = MockHashEmbeddingsProvider(dimensions=3)
    query_label = "cap-query"

    for i in range(11):
        lv = await prov.embed_one(f"cap-query-near-{i}")
        await pgvector_client.execute(
            f"""
            INSERT INTO {table} (id, label, emb)
            VALUES (%(id)s, %(lbl)s, '{vector_param_literal(lv)}'::vector)
            """,
            {"id": uuid4(), "lbl": f"cap-query-near-{i}"},
        )

    await pgvector_client.execute(
        f"""
        CREATE INDEX {index_name} ON {table}
        USING hnsw (emb vector_l2_ops);
        """
    )

    ctx = context_from_deps(
        Deps.plain(
            {
                PostgresClientDepKey: pgvector_client,
                PostgresIntrospectorDepKey: PostgresIntrospector(
                    client=pgvector_client
                ),
                SearchQueryDepKey: ConfigurablePostgresSearch(
                    config=PostgresSearchConfig(
                        index=("public", index_name),
                        read=("public", table),
                        heap=("public", table),
                        engine=VectorEngine(
                            column="emb",
                            dimensions=3,
                            embeddings_name="vec_test",
                            distance="l2",
                        ),
                        candidate_limit=3,
                    )
                ),
                EmbeddingsProviderDepKey: _embeddings_factory,
            }
        )
    )
    spec = SearchSpec(name="vec_cap", model_type=VecDoc, fields=["label"])
    page = await ctx.search.query(spec).search_page(
        query_label,
        pagination={"limit": 2},
        options={"search_count": "exact"},
    )
    assert page.count == 11
    assert len(page.hits) == 2


@pytest.mark.asyncio
async def test_a_query_vector_finds_what_its_text_finds(pgvector_client: PostgresClient) -> None:
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_qv_{suffix}"
    prov = MockHashEmbeddingsProvider(dimensions=3)
    labels = ["alpha", "beta", "gamma"]
    await pgvector_client.execute(
        f"CREATE TABLE {table} (id uuid PRIMARY KEY, label text NOT NULL, emb vector(3) NOT NULL)"
    )

    for label in labels:
        literal = vector_param_literal(await prov.embed_one(label))
        await pgvector_client.execute(
            f"INSERT INTO {table} (id, label, emb) VALUES (%(id)s, %(label)s, '{literal}'::vector)",
            {"id": uuid4(), "label": label},
        )

    ctx = _vector_search_context(pgvector_client, table=table, index_name=f"idx_vec_qv_{suffix}")
    port = ctx.search.query(SearchSpec(name="vec_qv", model_type=VecDoc, fields=["id", "label"]))
    vector = list(await prov.embed_one("beta", input_kind="query"))

    by_text = await port.search_page("beta")
    by_vector = await port.search_page("", options={"query_vector": vector})
    by_cursor = await port.search_cursor("", cursor={"limit": 3}, options={"query_vector": vector})

    assert [hit.id for hit in by_vector.hits] == [hit.id for hit in by_text.hits]
    assert by_vector.scores == by_text.scores
    assert [hit.id for hit in by_cursor.hits] == [hit.id for hit in by_text.hits]
    assert by_vector.hits[0].label == "beta"


@pytest.mark.asyncio
async def test_a_search_without_embeddings_ranks_by_query_vector_only(
    pgvector_client: PostgresClient,
) -> None:
    """No ``embeddings_name`` and no embeddings provider: a ``query_vector`` ranks, a blank
    query browses, and a text query is refused before any SQL runs."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_stored_{suffix}"
    prov = MockHashEmbeddingsProvider(dimensions=3)
    await pgvector_client.execute(
        f"CREATE TABLE {table} (id uuid PRIMARY KEY, label text NOT NULL, emb vector(3) NOT NULL)"
    )

    for label in ["alpha", "beta", "gamma"]:
        literal = vector_param_literal(await prov.embed_one(label))
        await pgvector_client.execute(
            f"INSERT INTO {table} (id, label, emb) VALUES (%(id)s, %(label)s, '{literal}'::vector)",
            {"id": uuid4(), "label": label},
        )

    ctx = context_from_deps(
        Deps.plain(
            {
                PostgresClientDepKey: pgvector_client,
                PostgresIntrospectorDepKey: PostgresIntrospector(client=pgvector_client),
                SearchQueryDepKey: ConfigurablePostgresSearch(
                    config=PostgresSearchConfig(
                        index=("public", f"idx_vec_stored_{suffix}"),
                        read=("public", table),
                        heap=("public", table),
                        engine=VectorEngine(column="emb", dimensions=3),
                    )
                ),
            }
        )
    )
    assert not ctx.deps.exists(EmbeddingsProviderDepKey)
    port = ctx.search.query(
        SearchSpec(name="vec_stored", model_type=VecDoc, fields=["id", "label"])
    )
    vector = list(await prov.embed_one("beta", input_kind="query"))

    ranked = await port.search_page("", options={"query_vector": vector})
    assert ranked.hits[0].label == "beta"
    assert ranked.scores is not None

    browsed = await port.search_page("")
    assert browsed.count == 3
    assert browsed.scores is None

    with pytest.raises(CoreException) as caught:
        await port.search("beta")

    assert caught.value.kind is ExceptionKind.PRECONDITION
    assert caught.value.code == "search_query_vector_required"


# ....................... #


@pytest.mark.asyncio
async def test_vector_search_through_the_http_embeddings_provider(
    pgvector_client: PostgresClient,
) -> None:
    """Search embeds the query through ``HttpEmbeddingsDepsModule``'s provider, as a query."""
    await _ensure_vector_extension(pgvector_client)

    suffix = uuid4().hex[:12]
    table = f"vec_http_{suffix}"
    a_id, b_id = uuid4(), uuid4()
    axes = {"alpha": [1.0, 0.0, 0.0], "beta": [0.0, 1.0, 0.0]}
    seen: list[list[str]] = []

    def server(request: httpx.Request) -> httpx.Response:
        inputs = json.loads(request.content)["input"]
        seen.append(inputs)
        data = [
            {"index": i, "embedding": axes[text.removeprefix("query: ")]}
            for i, text in enumerate(inputs)
        ]
        return httpx.Response(200, json={"data": data})

    client = InferenceHttpClient()
    await client.initialize("http://embedder", transport=httpx.MockTransport(server))

    await pgvector_client.execute(
        f"CREATE TABLE {table} (id uuid PRIMARY KEY, label text NOT NULL, emb vector(3) NOT NULL)"
    )
    await pgvector_client.execute(
        f"""
        INSERT INTO {table} (id, label, emb)
        VALUES (%(a)s, 'a', '{vector_param_literal(axes["alpha"])}'::vector),
               (%(b)s, 'b', '{vector_param_literal(axes["beta"])}'::vector)
        """,
        {"a": a_id, "b": b_id},
    )

    ctx = context_from_deps(
        Deps.plain(
            {
                PostgresClientDepKey: pgvector_client,
                PostgresIntrospectorDepKey: PostgresIntrospector(client=pgvector_client),
                SearchQueryDepKey: ConfigurablePostgresSearch(
                    config=PostgresSearchConfig(
                        index=("public", f"idx_{table}"),
                        read=("public", table),
                        heap=("public", table),
                        engine=VectorEngine(
                            column="emb", dimensions=3, embeddings_name="vec_test"
                        ),
                    )
                ),
                EmbeddingsProviderDepKey: ConfigurableHttpEmbeddings(
                    config=HttpEmbeddingsConfig(
                        model="text-embedding-v4",
                        input_prefixes={"query": "query: "},
                        acknowledge_data_egress=True,
                    )
                ),
                EmbeddingsHttpClientDepKey: client,
            }
        )
    )
    spec = SearchSpec(name="vector_http", model_type=VecDoc, fields=["id", "label"])

    page = await ctx.search.query(spec).search_page("beta")

    assert [hit.id for hit in page.hits] == [b_id, a_id]
    assert seen == [["query: beta"]]
