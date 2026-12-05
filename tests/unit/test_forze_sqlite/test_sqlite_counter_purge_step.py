"""The lifecycle step that purges lapsed SQLite counters, on a real sealed store.

# covers: sqlite_counter_purge_lifecycle_step
"""

from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import attrs
import pytest

from forze.application.contracts.counter import CounterAdminDepKey, CounterSpec
from forze.application.execution import Deps, LifecyclePlan
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze.testing import context_from_deps
from forze_sqlite import (
    SQLITE_CLIENT_CAPABILITY,
    sqlite_counter_purge_lifecycle_step,
    sqlite_lifecycle_step,
)
from forze_sqlite.adapters.counters import SWEEP_BATCH, SqliteCounter
from forze_sqlite.execution import counter_purge as counter_purge_module
from tests.support.sqlite_store import SqliteStoreHarness, sqlite_store

pytestmark = pytest.mark.unit

# ----------------------- #

LOCKOUT = CounterSpec(name="lockout")
OTHER = CounterSpec(name="other")


@pytest.fixture
async def store(tmp_path: Path) -> AsyncIterator[SqliteStoreHarness]:
    harness = sqlite_store(tmp_path, counters=["lockout", "other"])
    yield harness
    await harness.close()


@attrs.define
class _Purges:
    """What each real purge returned, in order, and a signal once one has."""

    results: list[int] = attrs.field(factory=list)
    ran: asyncio.Event = attrs.field(factory=asyncio.Event)


@pytest.fixture
def purges(monkeypatch: pytest.MonkeyPatch) -> _Purges:
    record = _Purges()
    purge = SqliteCounter.purge_expired

    async def recording(self: SqliteCounter) -> int:
        record.results.append(await purge(self))
        record.ran.set()
        return record.results[-1]

    monkeypatch.setattr(SqliteCounter, "purge_expired", recording)
    return record


@pytest.fixture
def logs(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """``(level, event)`` of everything the step logs."""

    record: list[tuple[str, str]] = []
    monkeypatch.setattr(
        counter_purge_module,
        "_logger",
        SimpleNamespace(
            **{
                level: (
                    lambda event, *_args, _level=level, **_extras: record.append((_level, event))
                )
                for level in ("debug", "info", "warning", "exception")
            }
        ),
    )
    return record


def _rows(directory: Path) -> list[tuple[str, int]]:
    with sqlite3.connect(directory / "state.counters.db") as conn:
        rows = conn.execute("SELECT spec, count(*) FROM counters GROUP BY spec").fetchall()
    conn.close()

    return sorted(rows)


# ....................... #


class TestFactory:
    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"specs": []}, "at least one counter spec"),
            ({"specs": [LOCKOUT], "interval": timedelta(0)}, "interval must be positive"),
        ],
        ids=["no-specs", "zero-interval"],
    )
    def test_refuses_a_bad_configuration(self, kwargs: dict[str, object], match: str) -> None:
        with pytest.raises(CoreException, match=match) as error:
            sqlite_counter_purge_lifecycle_step(**kwargs)  # type: ignore[arg-type]

        assert error.value.kind is ExceptionKind.CONFIGURATION

    def test_runs_after_the_client_step_in_a_long_running_process(self) -> None:
        step = sqlite_counter_purge_lifecycle_step(specs=[LOCKOUT])
        plan = LifecyclePlan.from_steps(step, sqlite_lifecycle_step()).freeze()

        assert step.id == "sqlite_counter_purge"
        assert step.requires == (SQLITE_CLIENT_CAPABILITY,)
        assert step.requires_long_running is True
        assert plan.graph.waves == (("sqlite_lifecycle",), ("sqlite_counter_purge",))

    def test_without_the_client_step_the_plan_is_refused(self) -> None:
        with pytest.raises(CoreException, match=SQLITE_CLIENT_CAPABILITY):
            LifecyclePlan.from_steps(sqlite_counter_purge_lifecycle_step(specs=[LOCKOUT])).freeze()


class TestPurge:
    async def test_the_plan_purges_lapsed_counters_of_every_spec_once_and_closes(
        self, store: SqliteStoreHarness, tmp_path: Path, purges: _Purges
    ) -> None:
        clock = FrozenTimeSource(datetime(2026, 1, 1, tzinfo=UTC))
        lockout, other = store.ctx.counter(LOCKOUT), store.ctx.counter(OTHER)
        plan = LifecyclePlan.from_steps(
            sqlite_counter_purge_lifecycle_step(
                specs=[LOCKOUT, OTHER], interval=timedelta(hours=1)
            ),
            sqlite_lifecycle_step(),
        ).freeze()

        with bind_time_source(clock):
            # More than one batch, and a spec that is never written again.
            for index in range(SWEEP_BATCH + 5):
                await lockout.incr(suffix=f"old-{index}", ttl=timedelta(minutes=1))

            await lockout.incr(suffix="forever")
            await other.incr(suffix="old", ttl=timedelta(minutes=1))
            await other.incr(suffix="live", ttl=timedelta(hours=1))
            clock.instant += timedelta(minutes=2)

            await plan.startup(store.ctx)

            try:
                async with asyncio.timeout(5):
                    await purges.ran.wait()
            finally:
                await plan.shutdown(store.ctx)

        # Both specs live in one file, so one purge covers them.
        assert purges.results == [SWEEP_BATCH + 6]
        assert _rows(tmp_path) == [("lockout", 1), ("other", 1)]

    async def test_a_second_startup_is_ignored(self, store: SqliteStoreHarness) -> None:
        step = sqlite_counter_purge_lifecycle_step(specs=[LOCKOUT], interval=timedelta(hours=1))

        await step.startup(store.ctx)
        task = step.startup.task  # type: ignore[attr-defined]

        try:
            await step.startup(store.ctx)

            assert step.startup.task is task  # type: ignore[attr-defined]
        finally:
            await step.shutdown(store.ctx)

        assert task.done()

    async def test_a_route_that_is_not_a_sqlite_counter_is_refused(self) -> None:
        ctx = context_from_deps(
            Deps.routed({CounterAdminDepKey: {"lockout": lambda _ctx, _spec: object()}})
        )
        step = sqlite_counter_purge_lifecycle_step(specs=[LOCKOUT])

        with pytest.raises(CoreException, match="not a SQLite counter") as error:
            await step.startup(ctx)

        assert error.value.kind is ExceptionKind.CONFIGURATION
        assert step.startup.task is None  # type: ignore[attr-defined]


class TestErrors:
    async def test_locked_keys_skip_the_tick_without_an_error(
        self, tmp_path: Path, logs: list[tuple[str, str]]
    ) -> None:
        harness = sqlite_store(tmp_path, counters=["lockout"], master=None)
        step = sqlite_counter_purge_lifecycle_step(specs=[LOCKOUT])
        purgers = step.startup._purgers(harness.ctx)  # type: ignore[attr-defined]

        try:
            await step.startup._purge_tick(purgers)  # type: ignore[attr-defined]
        finally:
            await harness.close()

        assert [level for level, _ in logs] == ["debug"]

    async def test_a_failed_purge_is_logged_and_retried_and_a_configuration_error_stops_it(
        self,
        store: SqliteStoreHarness,
        monkeypatch: pytest.MonkeyPatch,
        logs: list[tuple[str, str]],
    ) -> None:
        outcomes = iter(
            [exc.unavailable("disk busy"), RuntimeError("bug"), exc.configuration("miswired")]
        )

        async def failing(_self: SqliteCounter) -> int:
            raise next(outcomes)

        monkeypatch.setattr(SqliteCounter, "purge_expired", failing)
        step = sqlite_counter_purge_lifecycle_step(
            specs=[LOCKOUT], interval=timedelta(milliseconds=1)
        )

        await step.startup(store.ctx)

        async with asyncio.timeout(5):
            await step.startup.task  # type: ignore[attr-defined]  # ends without a shutdown

        assert next(outcomes, None) is None, "every tick ran"
        assert [level for level, _ in logs] == ["exception"] * 3
        assert "loop stopped" in logs[-1][1]
