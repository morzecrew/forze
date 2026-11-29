"""Unit tests for the event-loop lag watch.

# covers: forze.application.execution.background.loop_lag

A callback that holds the loop delays every timed wait behind it; the watch measures that
delay and calls a long one a stall.
"""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import HistogramDataPoint, InMemoryMetricReader

from forze.application.execution import DepsRegistry, ExecutionRuntime, LifecyclePlan
from forze.application.execution.background import (
    EVENT_LOOP_LAG_HISTOGRAM,
    loop_lag_lifecycle_step,
)
from forze.base.exceptions import CoreException
from forze_mock import MockDepsModule

# ----------------------- #

_EVERY = timedelta(milliseconds=10)


def _meter() -> tuple[Any, InMemoryMetricReader]:
    reader = InMemoryMetricReader()
    return MeterProvider(metric_readers=[reader]).get_meter("test"), reader


def _lag(reader: InMemoryMetricReader) -> HistogramDataPoint:
    data = reader.get_metrics_data()
    assert data is not None

    for rm in data.resource_metrics:
        for sm in rm.scope_metrics:
            for metric in sm.metrics:
                if metric.name == EVENT_LOOP_LAG_HISTOGRAM:
                    (point,) = metric.data.data_points
                    assert isinstance(point, HistogramDataPoint)
                    return point

    pytest.fail("no lag was recorded")


def _runtime(**kwargs: Any) -> ExecutionRuntime:
    return ExecutionRuntime(
        deps=DepsRegistry.from_modules(MockDepsModule()).freeze(),
        lifecycle=LifecyclePlan.from_steps(
            loop_lag_lifecycle_step(every=_EVERY, **kwargs)
        ).freeze(),
    )


# ....................... #


@pytest.mark.asyncio
async def test_a_blocked_loop_is_recorded_as_lag() -> None:
    meter, reader = _meter()

    async with _runtime(meter=meter).scope():
        await asyncio.sleep(0.05)
        time.sleep(0.1)  # hold the loop, as a long callback would
        await asyncio.sleep(0.05)

    point = _lag(reader)
    assert point.count >= 3
    assert point.max >= 80  # ms: the 100 ms hold, less the 10 ms wait it fell in


@pytest.mark.asyncio
async def test_stalls_are_logged_once_a_window() -> None:
    meter, _reader = _meter()
    logger = MagicMock()

    with (
        patch("forze.application.execution.background.loop_lag.logger", logger),
        patch("forze.application.execution.background.loop_lag._STALL_REPORT_SECONDS", 0.2),
    ):
        async with _runtime(meter=meter, stall=timedelta(milliseconds=50)).scope():
            await asyncio.sleep(0.02)
            time.sleep(0.08)
            await asyncio.sleep(0.3)

    # The window holding the 80 ms hold reports it; a quiet window after it reports nothing.
    _message, stalls, _window, longest = logger.warning.call_args_list[0].args
    assert stalls >= 1
    assert longest >= 60


@pytest.mark.asyncio
async def test_a_quiet_loop_logs_nothing() -> None:
    meter, _reader = _meter()
    logger = MagicMock()

    with (
        patch("forze.application.execution.background.loop_lag.logger", logger),
        patch("forze.application.execution.background.loop_lag._STALL_REPORT_SECONDS", 0.1),
    ):
        async with _runtime(meter=meter, stall=timedelta(seconds=1)).scope():
            await asyncio.sleep(0.25)

    logger.warning.assert_not_called()


@pytest.mark.asyncio
async def test_the_time_between_two_scopes_is_not_lag() -> None:
    meter, reader = _meter()
    runtime = _runtime(meter=meter)

    async with runtime.scope():
        await asyncio.sleep(0.05)

    await asyncio.sleep(0.2)

    async with runtime.scope():
        await asyncio.sleep(0.05)

    assert _lag(reader).max < 150


@pytest.mark.asyncio
async def test_a_stall_before_a_restart_is_not_reported_after_it() -> None:
    meter, _reader = _meter()
    logger = MagicMock()
    runtime = _runtime(meter=meter, stall=timedelta(milliseconds=50))

    with (
        patch("forze.application.execution.background.loop_lag.logger", logger),
        patch("forze.application.execution.background.loop_lag._STALL_REPORT_SECONDS", 0.3),
    ):
        # A stall, then the scope ends before its window reports it.
        async with runtime.scope():
            await asyncio.sleep(0.02)
            time.sleep(0.08)
            await asyncio.sleep(0.02)

        # A quiet scope, long enough for its own window to report.
        async with runtime.scope():
            await asyncio.sleep(0.5)

    logger.warning.assert_not_called()


@pytest.mark.parametrize(
    "kwargs",
    [{"every": timedelta(0)}, {"stall": timedelta(0)}, {"stall": timedelta(seconds=-1)}],
)
def test_refuses_non_positive_periods(kwargs: dict[str, timedelta]) -> None:
    meter, _reader = _meter()

    with pytest.raises(CoreException):
        loop_lag_lifecycle_step(meter=meter, **kwargs)
