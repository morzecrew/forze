---
title: Event-loop pauses
icon: lucide/timer
summary: Measure how long something else holds the event loop, then take the two usual causes out of it — full garbage collections over the startup heap, and a thread holding the interpreter
---

Every coroutine in a process shares one event loop. When something holds it, a garbage
collection or a thread that keeps the interpreter, every request on the process waits that
long on top of its own work, and the wait shows up as tail latency that no single operation
explains. This page shows how to measure that wait, then how to remove its two usual causes.

## Measure the lag

Add the lag watch to the lifecycle plan:

```python
from forze.application.execution import LifecyclePlan
from forze.application.execution.background import loop_lag_lifecycle_step

lifecycle = LifecyclePlan.from_steps(
    ...,
    loop_lag_lifecycle_step(),
)
```

Every 50 ms it waits once and records how much later than asked the loop woke it, in
milliseconds, on `forze.event_loop.lag`. A wake 50 ms or more late is a stall. Once a
minute, when there were any, it logs a warning with their number and the longest. `every=`
and `stall=` change the two periods, and `meter=` the meter it records on.

A healthy loop wakes within a millisecond. Repeated stalls of tens of milliseconds mean
something holds the loop, and the two settings below are the usual fixes.

## Freeze the startup heap

Startup builds a heap that lives as long as the process: models, specs, the dependency
graph, the operation registry. A full garbage collection walks every object in it with
the loop stopped, every time one runs. Add the settle step to the lifecycle plan:

```python
from forze.application.execution.lifecycle.builtin import (
    interpreter_settle_lifecycle_step,
)

lifecycle = LifecyclePlan.from_steps(
    ...,
    interpreter_settle_lifecycle_step(),
)
```

Once every step's startup has returned, it collects once, then calls `gc.freeze()`. The
collector then skips the frozen objects, and a full collection walks only what was made
since startup. Over a heap of 300 000 long-lived objects, a full collection took about
**21 ms** before the freeze, and under a microsecond after it with nothing made since
(`tests/perf/test_forze_interpreter_settle_perf.py`). In a serving process what remains is
the time to walk the objects it made after startup and still holds.

The step waits for the end of startup wherever it sits in the plan, so what later steps
build is frozen too.

## Shorten the switch interval

The switch interval is how long a thread holding the interpreter keeps it from another
that asks (CPython's default is 5 ms). Pure-Python work on a thread, such as a
[`run_cpu`](../recipes/offload-cpu-work.md) call without `isolated=True`, holds it for
that long each time. While it runs, the loop waits up to the interval every time an I/O
callback needs the interpreter back, and a request that makes a few dozen round trips is
slowed by that much each time.

Pass `switch_interval=` to hand the interpreter back sooner:

```python
from datetime import timedelta

interpreter_settle_lifecycle_step(switch_interval=timedelta(milliseconds=1))
```

With no thread that holds the interpreter for long, a shorter interval changes nothing.
To take long pure-Python work off the interpreter entirely, run it with
`run_cpu(..., isolated=True)` in a worker process instead.

## What it changes for the process

Both settings are **process-global**: they reach every scope and thread in the process.

- **Shutdown undoes them once the last scope closes.** When the last scope that settled
  closes, in whatever order the scopes close, the step unfreezes the heap unless the
  application had frozen it first, and restores the switch interval from before the
  first. While scopes overlap, the switch interval is the one set last. A process that
  runs several scopes, such as a test session, keeps neither.
- **A frozen cycle stays in memory.** CPython still frees a frozen object when its last
  reference goes. An unreachable reference cycle among frozen objects stays until the
  heap is unfrozen. Settle once the heap is the one the process keeps, which is what
  waiting for the end of startup does.
- **The one collection runs on the loop.** The settle runs on the loop's next turn after
  startup, normally before the host serves its first request. A request that arrives
  first waits out that one collection.
- **A startup that fails settles nothing.** The step's shutdown cancels the waiting
  settle, and the interpreter is left as it was.

The lag histogram and the other runtime metrics are listed in the
[metric catalog](../reference/metrics.md#event-loop). To read them in Grafana, see
[the Grafana stack](grafana-stack.md).
