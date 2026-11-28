"""The store's numbers: per-call arithmetic, how runs carry them, and how ``compare`` gates.

The database itself is faked here;
``tests/integration/test_forze_load/test_load_store_postgres.py``
reads a real Postgres with ``pg_stat_statements``.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any, Self

import attrs
import httpx
import pytest

from forze.base.exceptions import CoreException
from forze_load import (
    Call,
    ClosedRamp,
    LoadPlan,
    PostgresStore,
    Principal,
    Scenario,
    Soak,
    compare_runs,
    engine,
    parse_fail_on,
    read_run,
    run,
    summarize,
)
from forze_load.report import SCHEMA, RunFile
from forze_load.store import Snapshot, StoreSampler, store_record

pytestmark = pytest.mark.unit

_STATEMENTS_PER_CALL = 3

# ----------------------- #


class _SlowSampler(StoreSampler):
    """A sampler whose every read takes its counters at once, then answers later."""

    def __init__(self, work: list[int]) -> None:
        super().__init__(PostgresStore(dsn_env="FORZE_LOAD_TEST_STORE_DSN"), timeout_s=5.0)
        self.work = work

    async def _snapshot(self) -> Snapshot:
        taken = self.work[0]
        await asyncio.sleep(0.05)

        return Snapshot(statements=taken, exec_ms=0.0, dealloc=0, wal_bytes=taken)


class _GatedSampler(StoreSampler):
    """A sampler whose first read holds the connection until *gate* is set."""

    def __init__(self, gate: asyncio.Event) -> None:
        super().__init__(PostgresStore(dsn_env="FORZE_LOAD_TEST_STORE_DSN"), timeout_s=5.0)
        self.gate = gate
        self.order: list[int] = []

    async def _snapshot(self) -> Snapshot:
        self.order.append(len(self.order) + 1)

        if len(self.order) == 1:
            await self.gate.wait()

        return Snapshot(statements=0, dealloc=0)


class TestStoreSampler:
    async def test_a_read_queued_behind_another_does_not_mark_its_edge(self) -> None:
        # Edge 2 is asked for once ten statements ran, and reads its counters after twenty:
        # dividing that by the window's ten calls would report two statements per call.
        work = [0]
        sampler = _SlowSampler(work)
        first_read = asyncio.create_task(sampler.snapshot())
        await asyncio.sleep(0)
        work[0] = 10
        second_read = asyncio.create_task(sampler.snapshot())
        await asyncio.sleep(0)
        work[0] = 20
        first, second = await first_read, await second_read

        record = store_record(first, second, 10)

        assert not first.late
        assert second.late
        assert record["statements_per_call"] is None
        assert record["wal_kb_per_1k_calls"] is None
        assert "late" in record["note"]

    async def test_a_read_that_starts_as_the_lock_changes_hands_is_late_too(self) -> None:
        # The first read releases the connection to the second, and before the second
        # resumes, a third starts: the lock reads free, yet the third queues behind it.
        gate = asyncio.Event()
        sampler = _GatedSampler(gate)
        first_read = asyncio.create_task(sampler.snapshot())
        await asyncio.sleep(0)
        second_read = asyncio.create_task(sampler.snapshot())
        await asyncio.sleep(0)
        gate.set()
        third_read = asyncio.create_task(sampler.snapshot())

        first, second, third = await asyncio.gather(first_read, second_read, third_read)

        assert sampler.order == [1, 2, 3]
        assert (first.late, second.late, third.late) == (False, True, True)


class TestStoreRecord:
    def test_it_divides_the_window_by_the_calls_it_counted(self) -> None:
        before = Snapshot(statements=100, exec_ms=10.0, dealloc=0, wal_bytes=0)
        after = Snapshot(
            statements=400,
            exec_ms=70.0,
            dealloc=0,
            wal_bytes=1024 * 200,
            outbox={"outbox": {"backlog": 2, "oldest_s": 1.5}},
        )

        assert store_record(before, after, 100) == {
            "statements_per_call": 3.0,
            "db_ms_per_call": 0.6,
            "wal_kb_per_1k_calls": 2000.0,
            "outbox": {"outbox": {"backlog": 2, "oldest_s": 1.5}},
        }

    def test_an_eviction_withholds_the_statements_rather_than_understating_them(self) -> None:
        before = Snapshot(statements=100, exec_ms=1.0, dealloc=0, wal_bytes=0)
        after = Snapshot(statements=40, exec_ms=2.0, dealloc=1, wal_bytes=10)
        record = store_record(before, after, 10)

        assert record["statements_per_call"] is None
        assert record["db_ms_per_call"] is None
        assert "evicted" in record["note"]
        assert record["wal_kb_per_1k_calls"] == pytest.approx(10 / 1024 * 1000 / 10)

    def test_a_reset_withholds_the_statements_even_when_the_total_grew_past_it(self) -> None:
        before = Snapshot(statements=100, exec_ms=1.0, dealloc=0, wal_bytes=0, reset_at="t1")
        after = Snapshot(statements=200, exec_ms=2.0, dealloc=0, wal_bytes=0, reset_at="t2")
        record = store_record(before, after, 10)

        assert record["statements_per_call"] is None
        assert "reset" in record["note"]

    def test_a_window_without_calls_has_no_ratio(self) -> None:
        before = Snapshot(statements=1, exec_ms=0.0, dealloc=0, wal_bytes=0)
        after = Snapshot(statements=5, exec_ms=1.0, dealloc=0, wal_bytes=9)

        assert store_record(before, after, 0) == {
            "statements_per_call": None,
            "db_ms_per_call": None,
            "wal_kb_per_1k_calls": None,
        }

    def test_a_failed_read_is_the_record(self) -> None:
        record = store_record(Snapshot(statements=1), Snapshot(error="OperationalError"), 5)

        assert record == {"error": "OperationalError"}


# ....................... #


def _row(workers: int, statements: float | None, **store: Any) -> dict[str, Any]:
    return {
        "kind": "step",
        "workers": workers,
        "goodput_rps": 100.0,
        "ms": {"p50": 1.0, "p95": 2.0, "p99": 3.0},
        "outcomes": {"server_error": 0, "transport": 0},
        "misconfigured": False,
        "client": {"saturated": False},
        "store": {
            "statements_per_call": statements,
            "db_ms_per_call": 0.5,
            "wal_kb_per_1k_calls": None,
            **store,
        },
    }


def _run(*rows: dict[str, Any]) -> RunFile:
    meta = {"kind": "meta", "schema": SCHEMA, "target": "http://a", "model": "closed"}

    return RunFile(meta=meta, rows=list(rows), summary=None)


class TestCompare:
    def test_a_call_that_runs_more_statements_fails_its_gate(self) -> None:
        result = compare_runs(
            _run(_row(1, 3.0)), _run(_row(1, 4.0)), fail_on=parse_fail_on("statements:10%")
        )

        assert "statements 3 -> 4 (worse 33.3%)" in result.lines[0]
        assert result.failures == ["workers=1: statements worse by 33.3% (limit 10%)"]

    def test_a_gated_store_number_either_run_lacks_fails(self) -> None:
        bare = _row(1, 3.0)
        del bare["store"]

        result = compare_runs(_run(bare), _run(_row(1, 3.0)), fail_on={"statements": 0.1})

        assert result.failures == ["workers=1: statements not measured in base"]

    def test_a_gate_on_a_store_number_neither_run_measured_fails(self) -> None:
        bare = _row(1, 3.0)
        del bare["store"]

        result = compare_runs(_run(bare), _run(bare), fail_on={"statements": 0.1})

        assert result.failures == ["workers=1: statements not measured in base and head"]

    def test_database_work_where_there_was_none_fails_its_gate(self) -> None:
        result = compare_runs(_run(_row(1, 0.0)), _run(_row(1, 2.0)), fail_on={"statements": 0.1})

        assert result.failures == ["workers=1: statements rose from 0 to 2"]

    def test_a_small_rate_is_compared_as_measured_not_as_rounded(self) -> None:
        def measured(statements: int) -> dict[str, Any]:
            record = store_record(Snapshot(statements=0), Snapshot(statements=statements), 10_000)

            return {**_row(1, None), "store": record}

        # 49 and 51 statements over 10,000 calls: 4% more work, not a rise from zero.
        result = compare_runs(_run(measured(49)), _run(measured(51)), fail_on={"statements": 0.1})

        assert result.failures == []

    def test_runs_without_a_store_print_no_store_numbers(self) -> None:
        bare = _row(1, 3.0)
        del bare["store"]

        line = compare_runs(_run(bare), _run(bare)).lines[0]

        assert "statements" not in line
        assert "db_ms" not in line

    def test_a_non_finite_store_number_is_refused_on_read(self, tmp_path: Path) -> None:
        meta = {"kind": "meta", "schema": SCHEMA, "plan": {}}
        path = tmp_path / "run.jsonl"
        path.write_text(
            "\n".join(json.dumps(line) for line in (meta, _row(1, float("nan")))) + "\n"
        )

        with pytest.raises(CoreException) as error:
            read_run(path)

        assert error.value.code == "load_run_file_invalid"

    def test_summarize_prints_statements_and_database_time(self) -> None:
        row = {**_row(1, 3.0), "outcomes": {}}
        lines = summarize([row], {"knee": None})

        assert "3 statements/call, db 0.5 ms/call" in lines[0]


# ....................... #


@attrs.define
class _FakeStore:
    """A database whose statements count three per call the app has answered.

    ``reads`` keeps each snapshot's total in the order the run took them, so a test checks
    the row against the very reads its window spans instead of an expected ratio, which a
    stalled event loop moves: a window that sends a few calls is off by a whole call.
    """

    answered: list[int]
    opened: bool = False
    closed: bool = False
    reads: list[int] = attrs.field(factory=lambda: list[int]())

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        self.closed = True

    async def open(self) -> dict[str, Any]:
        self.opened = True

        return {"statements": True, "wal": True, "outbox": [], "notes": []}

    async def snapshot(self) -> Snapshot:
        total = self.answered[0] * _STATEMENTS_PER_CALL
        self.reads.append(total)

        return Snapshot(statements=total, exec_ms=float(total), dealloc=0, wal_bytes=total)


def _per_call(before: int, after: int, row: dict[str, Any]) -> float | None:
    return (after - before) / row["calls"] if row["calls"] else None


async def _get(call: Call) -> httpx.Response:
    return await call.request("GET", "/items")


def _plan(**kw: Any) -> LoadPlan:
    return LoadPlan(
        base_url="http://127.0.0.1:9",
        principals=[Principal(name="viewer", mix={"get": 1})],
        scenarios=[Scenario("get", _get, writes=False)],
        store=PostgresStore(dsn_env="FORZE_LOAD_TEST_STORE_DSN"),
        **kw,
    )


@pytest.fixture
def fake_store(monkeypatch: pytest.MonkeyPatch) -> tuple[_FakeStore, httpx.MockTransport]:
    store = _FakeStore(answered=[0])

    async def handler(_request: httpx.Request) -> httpx.Response:
        store.answered[0] += 1

        return httpx.Response(200)

    monkeypatch.setattr(engine, "StoreSampler", lambda _store, **_: store)

    return store, httpx.MockTransport(handler)


class TestRunReadsTheStore:
    async def test_each_ramp_step_divides_its_own_window_by_its_calls(
        self, fake_store: tuple[_FakeStore, httpx.MockTransport]
    ) -> None:
        store, transport = fake_store
        result = await run(
            _plan(), ClosedRamp(steps=[1, 2], step_s=0.3, warm_s=0.05), transport=transport
        )

        assert result.meta["store"]["statements"] is True
        assert store.opened and store.closed
        # Each step reads the store as its measured window opens and as it closes.
        assert len(store.reads) == 2 * len(result.rows)

        for step, row in enumerate(result.rows):
            before, after = store.reads[2 * step], store.reads[2 * step + 1]
            assert row["store"]["statements_per_call"] == _per_call(before, after, row)

    async def test_each_soak_window_divides_the_reads_at_its_edges_by_its_calls(
        self, fake_store: tuple[_FakeStore, httpx.MockTransport]
    ) -> None:
        store, transport = fake_store
        result = await run(
            _plan(metrics=None),
            Soak(duration_s=1.2, window_s=0.2, workers=1, warm_windows=2),
            transport=transport,
        )

        assert len(result.rows) == 6
        # One read before any load, then one at each window's end, shared with the next.
        assert store.reads[0] == 0
        assert len(store.reads) == len(result.rows) + 1

        for window, row in enumerate(result.rows):
            before, after = store.reads[window], store.reads[window + 1]
            assert row["store"]["statements_per_call"] == _per_call(before, after, row)

    async def test_a_missing_dsn_refuses_the_run_before_any_call(self) -> None:
        sent: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            sent.append(request)

            return httpx.Response(200)

        with pytest.raises(CoreException) as error:
            await run(
                _plan(),
                ClosedRamp(steps=[1], step_s=0.1, warm_s=0.0),
                transport=httpx.MockTransport(handler),
            )

        assert error.value.code == "load_credential_missing"
        assert sent == []
