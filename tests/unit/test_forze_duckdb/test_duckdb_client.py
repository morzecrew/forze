"""Tests for DuckDbClient: Arrow result path, params, pagination, and the
concurrency constraints (event-loop responsiveness, timeout via cursor interrupt)."""

from __future__ import annotations

import asyncio
import contextlib
import warnings
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock

import pytest
from pydantic import BaseModel

from forze.base.exceptions import CoreException, ExceptionKind
from forze_duckdb import DuckDbClient, DuckDbConfig
from forze_duckdb.kernel.client import client as duckdb_module

# A query heavy enough to take well over the timeouts/ticks below, but bounded.
_HEAVY_SQL = "SELECT count(*) AS n FROM range(100000) a, range(100000) b"

# ----------------------- #


class _P(BaseModel):
    floor: int


# ....................... #


async def test_run_query_returns_arrow_and_rows(client: DuckDbClient) -> None:
    result = await client.run_query("SELECT 1 AS a, 'x' AS b")

    # Native Arrow held internally; dict rows materialized lazily at the edge.
    assert result.arrow.num_rows == 1
    assert result.rows == [{"a": 1, "b": "x"}]


# ....................... #


async def test_run_query_does_not_warn_about_the_arrow_copy() -> None:
    """DuckDB 2 warns on every Arrow fetch from a cursor; the client keeps that quiet.

    Under a filter that shows every warning, as a strict test suite or ``-W error`` sets.
    """

    client = DuckDbClient()

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        await client.initialize(":memory:", extensions=())

        try:
            result = await client.run_query("SELECT 1 AS a")

        finally:
            await client.close()

    assert result.rows == [{"a": 1}]
    assert [str(w.message) for w in caught if issubclass(w.category, UserWarning)] == []


# ....................... #


async def test_named_params_bind(client: DuckDbClient) -> None:
    result = await client.run_query(
        "SELECT i FROM range(5) t(i) WHERE i >= $floor ORDER BY i",
        _P(floor=3),
    )

    assert [r["i"] for r in result.rows] == [3, 4]


# ....................... #


async def test_limit_offset_and_max_rows(client: DuckDbClient) -> None:
    base = "SELECT i FROM range(10) t(i) ORDER BY i"

    page = await client.run_query(base, limit=3, offset=2)
    assert [r["i"] for r in page.rows] == [2, 3, 4]

    capped = await client.run_query(base, limit=5, max_rows=2)
    assert [r["i"] for r in capped.rows] == [0, 1]


# ....................... #


async def test_health_ok(client: DuckDbClient) -> None:
    message, ok = await client.health()

    assert ok is True
    assert message == "ok"


# ....................... #


async def test_uninitialized_client_raises() -> None:
    fresh = DuckDbClient()

    with pytest.raises(Exception, match="not initialized"):
        await fresh.run_query("SELECT 1")


# ....................... #


async def test_event_loop_stays_responsive_under_heavy_query(
    client: DuckDbClient,
) -> None:
    """A heavy query runs off the loop (DuckDB releases the GIL), so a concurrent
    ticker keeps advancing — proving the offload doesn't block the event loop."""

    ticks = 0

    async def _ticker() -> None:
        nonlocal ticks
        while True:
            await asyncio.sleep(0.005)
            ticks += 1

    ticker_task = asyncio.create_task(_ticker())
    try:
        await client.run_query(_HEAVY_SQL)
    finally:
        ticker_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await ticker_task

    # If the loop had been blocked, ticks would be ~0. We only require a few.
    assert ticks >= 3


# ....................... #


async def test_timeout_interrupts_and_client_recovers(client: DuckDbClient) -> None:
    """A short timeout aborts the running query via cursor interrupt, and the
    client remains usable for subsequent queries (executor/connection intact)."""

    with pytest.raises(CoreException, match="timeout") as ei:
        await client.run_query(_HEAVY_SQL, timeout=timedelta(milliseconds=100))

    # Timeouts are transient backend conditions → infrastructure kind
    # (retry classification), mirroring Postgres/ClickHouse.
    assert ei.value.kind is ExceptionKind.INFRASTRUCTURE

    # The interrupted query must not have wedged the client.
    result = await client.run_query("SELECT 42 AS a")
    assert result.rows == [{"a": 42}]


# ....................... #


async def test_concurrent_queries_do_not_serialize(client: DuckDbClient) -> None:
    """Independent queries use their own cursors and run concurrently on the
    bounded executor (config allows >1 worker)."""

    results = await asyncio.gather(
        *(
            client.run_query("SELECT $floor AS v", _P(floor=i))
            for i in range(4)
        )
    )

    assert sorted(r.rows[0]["v"] for r in results) == [0, 1, 2, 3]


# ....................... #


async def test_single_worker_executor_still_correct() -> None:
    """max_concurrent_queries=1 serializes but stays correct."""

    c = DuckDbClient()
    await c.initialize(
        ":memory:",
        config=DuckDbConfig(max_concurrent_queries=1),
        extensions=(),
    )
    try:
        results = await asyncio.gather(
            *(c.run_query("SELECT $floor AS v", _P(floor=i)) for i in range(3))
        )
        assert sorted(r.rows[0]["v"] for r in results) == [0, 1, 2]
    finally:
        await c.close()


# ....................... #


class TestDecimalParamExactness:
    """A Decimal param binds exactly or not at all.

    DuckDB's driver does not fail on a Decimal wider than ``DECIMAL(38)`` — it
    silently rebinds it as a rounded ``DOUBLE`` (and a non-finite Decimal as a
    float ``nan``). The param seam refuses those with ``precondition`` instead.
    """

    @pytest.mark.asyncio
    async def test_in_range_decimal_binds_exactly(self, client: DuckDbClient) -> None:
        from decimal import Decimal

        class _D(BaseModel):
            amount: Decimal

        fine = Decimal("0.12345678901234567890")
        result = await client.run_query("SELECT $amount AS a", _D(amount=fine))
        assert result.rows[0]["a"] == fine

        # The 38-digit corner still binds exactly — the guard does not narrow DECIMAL.
        corner = Decimal("9" * 19 + "." + "9" * 19)
        result = await client.run_query("SELECT $amount AS a", _D(amount=corner))
        assert result.rows[0]["a"] == corner

    @pytest.mark.asyncio
    async def test_wide_decimal_is_refused_not_rounded(self, client: DuckDbClient) -> None:
        from decimal import Decimal

        class _D(BaseModel):
            amount: Decimal

        for bad in (Decimal("1e40"), Decimal("1e-40")):
            with pytest.raises(CoreException) as ei:
                await client.run_query("SELECT $amount AS a", _D(amount=bad))
            assert ei.value.kind is ExceptionKind.PRECONDITION

    @pytest.mark.asyncio
    async def test_non_finite_decimal_is_refused(self, client: DuckDbClient) -> None:
        # Raw-dict path: pydantic already refuses non-finite on typed model fields.
        from decimal import Decimal

        for bad in (Decimal("NaN"), Decimal("Infinity")):
            with pytest.raises(CoreException) as ei:
                await client.run_query("SELECT $v AS a", {"v": bad})
            assert ei.value.kind is ExceptionKind.PRECONDITION

    @pytest.mark.asyncio
    async def test_nested_decimal_params_are_guarded(self, client: DuckDbClient) -> None:
        from decimal import Decimal

        with pytest.raises(CoreException) as ei:
            await client.run_query("SELECT 1 AS a", {"vals": [Decimal("1e40")]})
        assert ei.value.kind is ExceptionKind.PRECONDITION

        # Dict-shaped values are walked too (DuckDB binds them as STRUCTs).
        with pytest.raises(CoreException) as ei:
            await client.run_query("SELECT 1 AS a", {"m": {"amount": Decimal("1e40")}})
        assert ei.value.kind is ExceptionKind.PRECONDITION

    @pytest.mark.asyncio
    async def test_benign_nested_params_pass_the_walk(self, client: DuckDbClient) -> None:
        from decimal import Decimal

        result = await client.run_query("SELECT $vals AS a", {"vals": [Decimal("1.5"), 2]})
        assert result.rows[0]["a"] is not None

        result = await client.run_query("SELECT $m AS a", {"m": {"amount": Decimal("1.5")}})
        assert result.rows[0]["a"] is not None

    @pytest.mark.asyncio
    async def test_zero_with_wide_exponent_spelling_is_fine(self, client: DuckDbClient) -> None:
        from decimal import Decimal

        result = await client.run_query("SELECT $v AS a", {"v": Decimal("0E-100")})
        assert result.rows[0]["a"] == 0


# ....................... #


async def test_cancelled_executor_shutdown_still_closes_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancellation at ``executor.shutdown`` must not skip ``conn.close``."""

    order: list[str] = []
    conn = MagicMock()
    executor = MagicMock()
    monkeypatch.setattr(duckdb_module.duckdb, "connect", MagicMock(return_value=conn))
    monkeypatch.setattr(duckdb_module, "ThreadPoolExecutor", MagicMock(return_value=executor))
    guard = MagicMock()
    client = DuckDbClient()
    await client.initialize(extensions=(), transport_guard=guard)

    original = asyncio.to_thread
    started = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def block(func: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if func is executor.shutdown:
            order.append("shutdown")
        elif func is conn.close:
            order.append("close")
        if calls == 1:
            started.set()
            await release.wait()
        return await original(func, *args, **kwargs)

    monkeypatch.setattr(duckdb_module.asyncio, "to_thread", block)
    closing = asyncio.create_task(client.close())
    await asyncio.wait_for(started.wait(), 1)
    closing.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(closing, 1)

    assert order == ["shutdown"]
    assert conn.close.call_count == 0
    guard.forget.assert_called_once_with(id(client))

    release.set()
    for _ in range(100):
        if conn.close.call_count:
            break
        await asyncio.sleep(0.01)

    assert conn.close.call_count == 1
    assert order == ["shutdown", "close"]
    guard.forget.assert_called_once_with(id(client))
    assert client._DuckDbClient__executor is None
    assert client._DuckDbClient__conn is None


async def test_failed_executor_shutdown_still_closes_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A raising ``executor.shutdown`` must not skip ``conn.close`` and re-raises."""

    conn = MagicMock()
    executor = MagicMock()
    executor.shutdown = MagicMock(side_effect=RuntimeError("shutdown failed"))
    monkeypatch.setattr(duckdb_module.duckdb, "connect", MagicMock(return_value=conn))
    monkeypatch.setattr(duckdb_module, "ThreadPoolExecutor", MagicMock(return_value=executor))
    guard = MagicMock()
    client = DuckDbClient()
    await client.initialize(extensions=(), transport_guard=guard)

    with pytest.raises(RuntimeError, match="shutdown failed"):
        await client.close()

    conn.close.assert_called_once()
    guard.forget.assert_called_once_with(id(client))
