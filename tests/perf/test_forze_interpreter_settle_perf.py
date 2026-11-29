"""What freezing the startup heap saves a full garbage collection.

Perf tier (``@pytest.mark.perf``): excluded from ``just test``; run via ``just perf``.

What is measured: one full collection (``gc.collect()``) over a heap of long-lived
containers, the shape a service builds at startup (models, specs, wiring), with the heap
left in the collector's generations and with it frozen, as
:func:`~forze.application.execution.lifecycle.builtin.interpreter_settle_lifecycle_step`
leaves it. The event loop stops for a full collection, so its time is a pause every
coroutine waits out. The heap is about 300 000 tracked objects.

Run only these benchmarks::

    just perf tests/perf/test_forze_interpreter_settle_perf.py
"""

from __future__ import annotations

import gc
from collections.abc import Iterator
from typing import Any

import attrs
import pytest

# ----------------------- #

_RECORDS = 100_000
"""Each record is three tracked containers: the instance, its list and its dict. The dict
holds the list, so the collector tracks it on every supported version: 3.13 does not
track a dict holding only atomic values."""

_ROUNDS = 50
"""Fixed, so both sides run the same count: a frozen collection takes microseconds, and
the default calibration would run it a million times."""


@attrs.define(slots=True)
class _Record:
    name: str
    tags: list[str]
    meta: dict[str, Any]


@pytest.fixture
def startup_heap() -> Iterator[list[_Record]]:
    heap = [
        _Record(name=f"r{i}", tags=(tags := [f"t{i}"]), meta={"index": i, "tags": tags})
        for i in range(_RECORDS)
    ]
    gc.collect()

    yield heap

    gc.unfreeze()


# ....................... #


@pytest.mark.perf
def test_full_collection_over_the_startup_heap(benchmark: Any, startup_heap: list[_Record]) -> None:
    """The pause before the settle: a full collection walks the whole startup heap."""

    benchmark.pedantic(gc.collect, rounds=_ROUNDS, iterations=1)


@pytest.mark.perf
def test_full_collection_after_freezing_the_startup_heap(
    benchmark: Any, startup_heap: list[_Record]
) -> None:
    """The pause after the settle: a full collection skips the frozen heap."""

    gc.freeze()
    assert gc.get_freeze_count() >= 3 * _RECORDS

    benchmark.pedantic(gc.collect, rounds=_ROUNDS, iterations=1)
