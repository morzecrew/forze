"""Seeded state-machine test for BackgroundLoopControl.stop().

The stop/cancel machinery is a small concurrent state machine.  This fuzzes real
stop() calls, retries, grace timeouts, and cancellation of in-flight stops against
a small model of what must survive: task state, exception retrieval + logging,
return-value truthfulness, bounded duration, and no dangling tasks.
"""

from __future__ import annotations

import asyncio
import sys
import time
from contextlib import suppress
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock

import hypothesis.strategies as st
import pytest
from hypothesis import example, given, settings

from forze.application.execution.background import BackgroundLoopControl
from forze.application.execution.background import loop as loop_mod

# ----------------------- #

CANCEL_WAIT = 0.02
TIGHT_GRACE = 0.005
GRACEFUL_GRACE = 0.02
SAFETY = 0.5
STARVE_SECONDS = 0.8
MAX_TIMING_ATTEMPTS = 3
POST_CANCEL_TURNS = 10

BEHAVIORS = (
    "normal_return",
    "suppress_return",
    "suppress_live",
    "raise",
    "suppress_live_raise",
    "spontaneous_raise",
    "ignore_cancel",
)
ACTIONS = (
    "stop_tight",
    "stop_grace",
    "retry",
    "spawn",
    "await_pending",
    "cancel_pending",
    "cancel_post",
    "cancel_loop",
    "release",
    "yield",
)
STOP_ACTIONS = frozenset(
    {
        "stop_tight",
        "stop_grace",
        "retry",
        "spawn",
        "cancel_pending",
        "cancel_post",
    }
)
SCENARIO = st.tuples(
    st.sampled_from(BEHAVIORS),
    st.lists(st.sampled_from(ACTIONS), min_size=1, max_size=6).filter(
        lambda actions: any(action in STOP_ACTIONS for action in actions)
    ),
)
TIMING_ONLY_KINDS = frozenset({"unbounded_stop", "stop_exceeded_bound"})
_Violation = tuple[int, str, tuple[str, ...], str, str | None]


# ----------------------- #


class _LoopHarness:
    def __init__(self, behavior: str) -> None:
        self.behavior = behavior
        self.control = BackgroundLoopControl(
            name=f"sm-{behavior}",
            stop_grace=timedelta(seconds=5),
        )
        self.control.arm()
        self.started = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.release = asyncio.Event()
        self.loop_failed = False

    async def _runner(self) -> None:
        try:
            await self._loop()
        except asyncio.CancelledError:
            raise
        except BaseException:
            self.loop_failed = True
            raise

    async def _loop(self) -> None:
        self.started.set()

        if self.behavior == "normal_return":
            assert self.control.event is not None
            await self.control.event.wait()
            return

        if self.behavior == "spontaneous_raise":
            assert self.control.event is not None
            await self.control.event.wait()
            raise RuntimeError("loop boom")

        if self.behavior == "suppress_return":
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                self.cancelled.set()
                return

        if self.behavior == "suppress_live":
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                self.cancelled.set()
                await self.release.wait()
                return

        if self.behavior == "suppress_live_raise":
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                self.cancelled.set()
                await self.release.wait()
                raise RuntimeError("loop boom") from None

        if self.behavior == "raise":
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                self.cancelled.set()
                raise RuntimeError("loop boom") from None

        if self.behavior == "ignore_cancel":
            while not self.release.is_set():
                try:
                    await asyncio.wait_for(self.release.wait(), timeout=30)
                except asyncio.CancelledError:
                    self.cancelled.set()

    async def start(self) -> None:
        self.control.task = asyncio.create_task(self._runner())
        await asyncio.wait_for(self.started.wait(), timeout=1.0)

    def task_state(self) -> str:
        task = self.control.task
        assert task is not None

        if task.cancelled():
            return "cancelled"
        if task.done():
            return "done"
        return "live"

    def task_exception_pending(self) -> bool:
        task = self.control.task
        return bool(task is not None and getattr(task, "_log_traceback", False))


class _Stopper:
    def __init__(self, name: str, task: asyncio.Task[bool]) -> None:
        self.name = name
        self.task = task


class _Recorder:
    def __init__(
        self,
        violations: dict[str, _Violation],
    ) -> None:
        self.violations = violations

    def add(
        self,
        kind: str,
        behavior: str,
        actions: tuple[str, ...],
        detail: str,
        *,
        outcome: str | None = None,
    ) -> None:
        key = (len(actions), behavior, tuple(actions))
        current = self.violations.get(kind)
        if current is None or key < (current[0], current[1], current[2]):
            self.violations[kind] = (len(actions), behavior, tuple(actions), detail, outcome)


def _is_retryable_violation(kind: str, violation: _Violation) -> bool:
    return kind in TIMING_ONLY_KINDS or violation[4] == "safety_timeout"


# ----------------------- #


async def _settle(stopper: _Stopper) -> tuple[str, Any, float]:
    started_at = asyncio.get_running_loop().time()

    try:
        value = await asyncio.wait_for(asyncio.shield(stopper.task), timeout=SAFETY)
    except TimeoutError:
        stopper.task.cancel()
        with suppress(BaseException):
            await asyncio.wait_for(stopper.task, timeout=0.2)
        return "safety_timeout", None, asyncio.get_running_loop().time() - started_at

    except asyncio.CancelledError:
        return "cancelled", None, asyncio.get_running_loop().time() - started_at

    except Exception as error:
        return "raised", error, asyncio.get_running_loop().time() - started_at

    return "returned", value, asyncio.get_running_loop().time() - started_at


async def _run_scenario(
    behavior: str,
    actions: tuple[str, ...],
    recorder: _Recorder,
    *,
    stall: bool = False,
) -> None:
    loop = asyncio.get_running_loop()
    stall_pending = stall
    loop_errors: list[dict[str, Any]] = []
    loop.set_exception_handler(lambda _loop, context: loop_errors.append(context))

    harness = _LoopHarness(behavior)
    await harness.start()

    loop_mod.STOP_CANCEL_GRACE_SECONDS = CANCEL_WAIT
    logger_mock = MagicMock()
    loop_mod.logger = logger_mock

    pending: list[_Stopper] = []
    cancel_requested = False
    unclean_history = False
    seen_cancelling = 0
    action_names: tuple[str, ...] = ()

    def sync_model() -> None:
        nonlocal cancel_requested, seen_cancelling

        task = harness.control.task
        if task is None:
            return

        count = task.cancelling()
        if count > seen_cancelling:
            cancel_requested = True
            seen_cancelling = count

    def expected_clean() -> bool:
        task = harness.control.task
        return bool(
            task is not None
            and task.done()
            and not task.cancelled()
            and not harness.loop_failed
            and not cancel_requested
            and not unclean_history
            and task.cancelling() == 0
        )

    async def record_stop(
        name: str,
        stopper: _Stopper,
        *,
        cancel_at: float | None = None,
        graceful_cancel: bool = False,
        was_pending_when_cancelled: bool = False,
        post_cancel: bool = False,
        propagated_within_turns: bool | None = None,
    ) -> None:
        nonlocal unclean_history, stall_pending

        sync_model()
        if stall_pending:
            stall_pending = False
            loop.call_later(0.02, time.sleep, STARVE_SECONDS)
        outcome, value, elapsed = await _settle(stopper)
        sync_model()
        state = harness.task_state()
        end = loop.time()
        after_cancel = end - cancel_at if cancel_at is not None else None
        task = harness.control.task

        if outcome == "safety_timeout":
            recorder.add(
                "unbounded_stop",
                behavior,
                action_names,
                f"{name} exceeded {SAFETY}s",
                outcome=outcome,
            )

        if outcome == "raised":
            recorder.add(
                "loop_exception_propagated",
                behavior,
                action_names,
                f"{name} raised {value!r}",
                outcome=outcome,
            )

        if outcome == "returned" and value is True:
            if cancel_requested:
                recorder.add(
                    "clean_true_after_cancellation",
                    behavior,
                    action_names,
                    f"{name} returned True; cancel_requested=True, state={state}",
                    outcome=outcome,
                )

            if (
                state != "done"
                or harness.loop_failed
                or unclean_history
                or (task is not None and task.cancelling() != 0)
                or harness.task_exception_pending()
            ):
                recorder.add(
                    "clean_true_after_unclean_history",
                    behavior,
                    action_names,
                    f"{name} returned True; unclean_history={unclean_history}, "
                    f"loop_failed={harness.loop_failed}, state={state}, "
                    f"cancelling={task.cancelling() if task is not None else None}",
                    outcome=outcome,
                )

        if outcome == "returned" and value is False and expected_clean():
            recorder.add(
                "false_when_clean",
                behavior,
                action_names,
                f"{name} returned False while the task was clean",
                outcome=outcome,
            )

        if graceful_cancel and was_pending_when_cancelled and state == "live":
            if after_cancel is not None and after_cancel < CANCEL_WAIT * 0.5:
                recorder.add(
                    "cancel_graceful_skips_bounded_wait",
                    behavior,
                    action_names,
                    f"{name} left loop live after {after_cancel:.4f}s (< {CANCEL_WAIT}s)",
                    outcome=outcome,
                )
            elif after_cancel is not None and after_cancel > CANCEL_WAIT + 0.25:
                recorder.add(
                    "unbounded_stop",
                    behavior,
                    action_names,
                    f"{name} left loop live after {after_cancel:.4f}s (> {CANCEL_WAIT}s)",
                    outcome=outcome,
                )

        if (
            post_cancel
            and was_pending_when_cancelled
            and outcome == "cancelled"
            and propagated_within_turns is False
        ):
            recorder.add(
                "cancel_post_not_immediate",
                behavior,
                action_names,
                f"{name} did not propagate within {POST_CANCEL_TURNS} event-loop turns",
                outcome=outcome,
            )

        if was_pending_when_cancelled and outcome != "cancelled":
            recorder.add(
                "cancelled_stop_not_propagated",
                behavior,
                action_names,
                f"{name} outcome={outcome} value={value!r}",
                outcome=outcome,
            )

        if state == "live" and elapsed > TIGHT_GRACE + CANCEL_WAIT + 0.25:
            recorder.add(
                "stop_exceeded_bound",
                behavior,
                action_names,
                f"{name} took {elapsed:.3f}s with live loop",
                outcome=outcome,
            )

    def spawn(name: str, budget: float) -> _Stopper:
        stopper = _Stopper(
            name,
            asyncio.create_task(harness.control.stop(deadline=loop.time() + budget)),
        )
        pending.append(stopper)
        return stopper

    for position, action in enumerate(actions):
        action_names = actions[: position + 1]
        loop.set_exception_handler(lambda _loop, context: loop_errors.append(context))

        if action == "stop_tight":
            stopper = _Stopper(
                "stop_tight",
                asyncio.create_task(harness.control.stop(deadline=loop.time())),
            )
            await record_stop("stop_tight", stopper)

        elif action == "stop_grace":
            stopper = _Stopper(
                "stop_grace",
                asyncio.create_task(harness.control.stop(deadline=loop.time() + GRACEFUL_GRACE)),
            )
            await record_stop("stop_grace", stopper)

        elif action == "retry":
            stopper = _Stopper(
                "retry",
                asyncio.create_task(harness.control.stop(deadline=loop.time())),
            )
            await record_stop("retry", stopper)

        elif action == "spawn":
            spawn("spawn", GRACEFUL_GRACE)

        elif action == "await_pending":
            if pending:
                stopper = pending.pop(0)
                await record_stop(stopper.name, stopper)

        elif action == "cancel_pending":
            stopper = pending.pop(0) if pending else spawn("cancel_pending", 1.0)
            await asyncio.sleep(0)
            was_pending = not stopper.task.done()
            graceful = not harness.cancelled.is_set()
            cancel_at = loop.time()
            if was_pending:
                stopper.task.cancel()
                await asyncio.sleep(0)
                sync_model()
            await record_stop(
                "cancel_pending",
                stopper,
                cancel_at=cancel_at,
                graceful_cancel=graceful,
                was_pending_when_cancelled=was_pending,
            )

        elif action == "cancel_post":
            current = harness.control.task
            before_cancelling = current.cancelling() if current is not None else 0
            stopper = _Stopper(
                "cancel_post",
                asyncio.create_task(harness.control.stop(deadline=loop.time())),
            )
            await asyncio.sleep(0)
            wait_until = loop.time() + CANCEL_WAIT * 5
            while not stopper.task.done() and loop.time() < wait_until:
                current = harness.control.task
                if current is None or current.done() or current.cancelling() > before_cancelling:
                    break
                await asyncio.sleep(0)
            sync_model()
            was_pending = not stopper.task.done()
            cancel_at = loop.time()
            propagated_within_turns: bool | None = None
            if was_pending:
                stopper.task.cancel()
                propagated_within_turns = False
                for _ in range(POST_CANCEL_TURNS):
                    await asyncio.sleep(0)
                    sync_model()
                    if stopper.task.done():
                        propagated_within_turns = True
                        break
            await record_stop(
                "cancel_post",
                stopper,
                cancel_at=cancel_at,
                graceful_cancel=False,
                was_pending_when_cancelled=was_pending,
                post_cancel=True,
                propagated_within_turns=propagated_within_turns,
            )

        elif action == "cancel_loop":
            task = harness.control.task
            if task is not None and not task.done():
                unclean_history = True
                task.cancel()
                seen_cancelling = task.cancelling()
            await asyncio.sleep(0)

        elif action == "release":
            harness.release.set()
            await asyncio.sleep(0)

        elif action == "yield":
            await asyncio.sleep(0)

        await asyncio.sleep(0)
        sync_model()

    for _ in range(5):
        await asyncio.sleep(0)

    sync_model()

    task_state = harness.task_state()
    pending_exception = harness.task_exception_pending()

    if loop_errors or pending_exception:
        recorder.add(
            "task_exception_unretrieved",
            behavior,
            action_names,
            f"state={task_state}, loop_errors={len(loop_errors)}, task_tb={pending_exception}",
        )

    exception_log_calls = [
        call for call in logger_mock.error.call_args_list if call.kwargs.get("exc_info") is not None
    ]
    expected_logs = 1 if harness.loop_failed else 0

    if len(exception_log_calls) != expected_logs:
        recorder.add(
            "task_exception_log_count",
            behavior,
            action_names,
            f"state={task_state}, loop_failed={harness.loop_failed}, "
            f"logged={len(exception_log_calls)}, expected={expected_logs}",
        )
    elif exception_log_calls:
        call = exception_log_calls[0]
        if harness.control.name not in str(call) or not isinstance(
            call.kwargs.get("exc_info"), BaseException
        ):
            recorder.add(
                "task_exception_log_shape",
                behavior,
                action_names,
                f"call={call!r}",
            )

    # Cleanup, bounded: let suppressing loops go and drain every task.
    harness.release.set()
    for stopper in pending:
        if not stopper.task.done():
            stopper.task.cancel()
        with suppress(BaseException):
            await asyncio.wait_for(stopper.task, timeout=0.2)

    task = harness.control.task
    assert task is not None
    if not task.done():
        task.cancel()

    with suppress(BaseException):
        await asyncio.wait_for(task, timeout=0.2)

    if task.done() and not task.cancelled():
        task.exception()

    await asyncio.sleep(0)
    leftover = [
        one for one in asyncio.all_tasks() if one is not asyncio.current_task() and not one.done()
    ]
    if leftover:
        recorder.add(
            "pending_task_after_cleanup",
            behavior,
            action_names,
            f"{len(leftover)} task(s) still pending",
        )
        for one in leftover:
            one.cancel()
        await asyncio.gather(*leftover, return_exceptions=True)

    loop.set_exception_handler(None)


def _execute(
    behavior: str,
    actions: tuple[str, ...],
    violations: dict[str, _Violation],
    *,
    stall: bool = False,
) -> None:
    old_grace = loop_mod.STOP_CANCEL_GRACE_SECONDS
    old_logger = loop_mod.logger

    try:
        result: dict[str, _Violation] = {}

        # Host contention can trip wall-clock budgets on a correct mechanism, so a
        # timing-only attempt (or one derived from a safety_timeout) gets bounded
        # clean re-runs before the violation stands.
        for attempt in range(MAX_TIMING_ATTEMPTS):
            local: dict[str, _Violation] = {}
            asyncio.run(
                _run_scenario(
                    behavior,
                    actions,
                    _Recorder(local),
                    stall=stall and attempt == 0,
                )
            )
            result = local
            if not local or not all(
                _is_retryable_violation(kind, violation) for kind, violation in local.items()
            ):
                break

        for kind, (length, beh, acts, detail, outcome) in result.items():
            current = violations.get(kind)
            if current is None or (length, beh, acts) < (current[0], current[1], current[2]):
                violations[kind] = (length, beh, acts, detail, outcome)
    finally:
        loop_mod.STOP_CANCEL_GRACE_SECONDS = old_grace
        loop_mod.logger = old_logger


def test_background_loop_stop_state_machine() -> None:
    found: dict[str, _Violation] = {}

    @given(scenario=SCENARIO)
    @settings(
        max_examples=2000,
        deadline=None,
        database=None,
        derandomize=True,
        print_blob=False,
    )
    @example(("suppress_live", ("stop_tight",)))  # round-1: unbounded final wait
    @example(("suppress_live", ("cancel_post",)))  # round-1: cancellation swallowed
    @example(("suppress_return", ("stop_tight", "retry")))  # round-2a: False then True
    @example(("suppress_live", ("cancel_pending",)))  # round-2b: no bounded wait
    @example(("raise", ("stop_tight",)))  # round-2c: exception unretrieved
    @example(("spontaneous_raise", ("stop_grace",)))  # graceful-wait exception, False + log
    @example(("suppress_live_raise", ("spawn", "release", "await_pending")))
    @example(("suppress_live_raise", ("stop_tight", "release", "yield")))
    @example(("suppress_return", ("cancel_loop", "yield", "retry")))
    def check(scenario: tuple[str, tuple[str, ...]]) -> None:
        behavior, actions = scenario
        _execute(behavior, actions, found)

    check()

    assert not found, "state-machine violations:\n" + "\n".join(
        f"{kind} (len={length}, behavior={behavior}) {actions!r}: {detail}"
        for kind, (length, behavior, actions, detail, _) in sorted(found.items())
    )


# ----------------------- #


@pytest.mark.parametrize(
    ("behavior", "actions"),
    [
        ("suppress_live", ("stop_tight",)),
        ("suppress_live_raise", ("cancel_pending",)),
    ],
    ids=["stop_tight", "cancel_pending-mixed"],
)
def test_starved_event_loop_records_no_timing_false_positive(
    behavior: str,
    actions: tuple[str, ...],
) -> None:
    found: dict[str, _Violation] = {}

    _execute(behavior, actions, found, stall=True)

    assert not found, "timing false positive under event-loop starvation:\n" + "\n".join(
        f"{kind}: {detail}" for kind, (_, _, _, detail, _) in sorted(found.items())
    )


# ----------------------- #


def _unbounded_final_wait(original: Any) -> Any:
    async def stop(self: BackgroundLoopControl, *, deadline: float) -> bool:
        task = self.task
        if task is None:
            return True
        self.request_stop()
        await task
        return False

    return stop


def _swallowed_cancellation(original: Any) -> Any:
    async def stop(self: BackgroundLoopControl, *, deadline: float) -> bool:
        try:
            return await original(self, deadline=deadline)
        except asyncio.CancelledError:
            return False

    return stop


def _false_then_true_retry(original: Any) -> Any:
    async def stop(self: BackgroundLoopControl, *, deadline: float) -> bool:
        task = self.task
        if task is not None and task.done():
            return True
        return await original(self, deadline=deadline)

    return stop


def _missing_bounded_wait(original: Any) -> Any:
    async def stop(self: BackgroundLoopControl, *, deadline: float) -> bool:
        task = self.task
        if task is None:
            return True
        record = self._record_for(task)
        if task.done():
            self._observe(record)
            return loop_mod._clean(task, record)
        self.request_stop()
        clock = asyncio.get_running_loop()
        budget = min(self.stop_grace.total_seconds(), max(0.0, deadline - clock.time()))
        try:
            await asyncio.wait({task}, timeout=budget)
        except asyncio.CancelledError:
            if task.done():
                self._observe(record)
                raise
            record.cancel_requested = True
            task.cancel()
            await task
            raise
        if task.done():
            self._observe(record)
            return loop_mod._clean(task, record)
        await self._cancel_and_unwind(task, record)
        return False

    return stop


def _graceful_exception_propagates(original: Any) -> Any:
    async def stop(self: BackgroundLoopControl, *, deadline: float) -> bool:
        task = self.task
        if task is None:
            return True
        record = self._record_for(task)
        if task.done():
            self._observe(record)
            return loop_mod._clean(task, record)
        self.request_stop()
        clock = asyncio.get_running_loop()
        budget = min(self.stop_grace.total_seconds(), max(0.0, deadline - clock.time()))
        await asyncio.wait({task}, timeout=budget)
        if task.done():
            error = task.exception()
            if error is not None:
                raise error
            self._observe(record)
            return loop_mod._clean(task, record)
        await self._cancel_and_unwind(task, record)
        return False

    return stop


_DEFECT_CASES = [
    (
        "round-1-unbounded-final-wait",
        _unbounded_final_wait,
        "suppress_live",
        ("stop_tight",),
        "unbounded_stop",
    ),
    (
        "round-1-swallowed-cancellation",
        _swallowed_cancellation,
        "suppress_live",
        ("cancel_post",),
        "cancelled_stop_not_propagated",
    ),
    (
        "round-2a-false-then-true",
        _false_then_true_retry,
        "suppress_return",
        ("stop_tight", "retry"),
        "clean_true_after_cancellation",
    ),
    (
        "round-2b-missing-bounded-wait",
        _missing_bounded_wait,
        "suppress_live",
        ("cancel_pending",),
        "unbounded_stop",
    ),
    (
        "round-2c-unretrieved-exception",
        None,
        "raise",
        ("stop_tight",),
        "task_exception_unretrieved",
    ),
    (
        "graceful-wait-exception",
        _graceful_exception_propagates,
        "spontaneous_raise",
        ("stop_grace",),
        "loop_exception_propagated",
    ),
]


@pytest.mark.parametrize(
    ("factory", "behavior", "actions", "expected_kind"),
    [case[1:] for case in _DEFECT_CASES],
    ids=[case[0] for case in _DEFECT_CASES],
)
def test_reintroduced_defect_is_still_detected(
    monkeypatch: pytest.MonkeyPatch,
    factory: Any,
    behavior: str,
    actions: tuple[str, ...],
    expected_kind: str,
) -> None:
    if factory is None:
        monkeypatch.setattr(BackgroundLoopControl, "_observe", lambda self, record: None)
    else:
        original = BackgroundLoopControl.stop
        monkeypatch.setattr(BackgroundLoopControl, "stop", factory(original))

    found: dict[str, _Violation] = {}

    _execute(behavior, actions, found)

    assert expected_kind in found, f"expected {expected_kind}, got {sorted(found)}"


@pytest.mark.parametrize(
    ("factory", "behavior", "actions", "expected_kind"),
    [
        (
            _false_then_true_retry,
            "suppress_return",
            ("stop_tight", "retry"),
            "clean_true_after_cancellation",
        ),
        (
            _swallowed_cancellation,
            "suppress_live",
            ("cancel_post",),
            "cancelled_stop_not_propagated",
        ),
    ],
    ids=["false-then-true", "swallowed-cancellation"],
)
def test_non_timeout_state_violation_is_not_retried(
    monkeypatch: pytest.MonkeyPatch,
    factory: Any,
    behavior: str,
    actions: tuple[str, ...],
    expected_kind: str,
) -> None:
    original_run = _run_scenario
    calls = 0

    async def counting(
        behavior: str,
        actions: tuple[str, ...],
        recorder: _Recorder,
        *,
        stall: bool = False,
    ) -> None:
        nonlocal calls
        calls += 1
        await original_run(behavior, actions, recorder, stall=stall)

    original = BackgroundLoopControl.stop
    monkeypatch.setattr(BackgroundLoopControl, "stop", factory(original))
    monkeypatch.setattr(sys.modules[__name__], "_run_scenario", counting)

    found: dict[str, _Violation] = {}
    _execute(behavior, actions, found)

    assert expected_kind in found
    assert found[expected_kind][4] not in (None, "safety_timeout")
    assert calls == 1


def test_persistent_timing_violation_survives_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = BackgroundLoopControl.stop

    async def always_slow(self: BackgroundLoopControl, *, deadline: float) -> bool:
        await asyncio.sleep(SAFETY + 0.15)
        return await original(self, deadline=deadline)

    monkeypatch.setattr(BackgroundLoopControl, "stop", always_slow)

    found: dict[str, _Violation] = {}
    _execute("suppress_live", ("stop_tight",), found)

    assert "unbounded_stop" in found


def test_persistent_safety_timeout_mixed_set_survives_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_run = _run_scenario
    calls = 0

    async def counting(
        behavior: str,
        actions: tuple[str, ...],
        recorder: _Recorder,
        *,
        stall: bool = False,
    ) -> None:
        nonlocal calls
        calls += 1
        await original_run(behavior, actions, recorder, stall=stall)

    original = BackgroundLoopControl.stop
    monkeypatch.setattr(BackgroundLoopControl, "stop", _missing_bounded_wait(original))
    monkeypatch.setattr(sys.modules[__name__], "_run_scenario", counting)

    found: dict[str, _Violation] = {}
    _execute("suppress_live", ("cancel_pending",), found)

    assert {"unbounded_stop", "cancelled_stop_not_propagated"} <= set(found)
    assert all(found[kind][4] == "safety_timeout" for kind in found)
    assert calls == MAX_TIMING_ATTEMPTS


# ----------------------- #


@pytest.mark.asyncio
async def test_spontaneous_raise_during_graceful_wait_is_logged_not_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    logger_mock = MagicMock()
    monkeypatch.setattr(loop_mod, "logger", logger_mock)
    control = BackgroundLoopControl(name="sm-spontaneous", stop_grace=timedelta(seconds=5))
    control.arm()
    error = RuntimeError("loop boom")

    async def loop() -> None:
        assert control.event is not None
        await control.event.wait()
        raise error

    control.task = asyncio.create_task(loop())
    await asyncio.sleep(0)

    result = await control.stop(deadline=asyncio.get_running_loop().time() + 0.1)

    assert result is False
    assert control.task.done() and not control.task.cancelled()
    assert control.task.exception() is error

    first_calls = [
        call for call in logger_mock.error.call_args_list if call.kwargs.get("exc_info") is not None
    ]
    assert len(first_calls) == 1
    assert "sm-spontaneous" in str(first_calls[0])
    assert first_calls[0].kwargs["exc_info"] is error

    retry = await control.stop(deadline=asyncio.get_running_loop().time() + 0.1)

    assert retry is False
    assert (
        len(
            [
                call
                for call in logger_mock.error.call_args_list
                if call.kwargs.get("exc_info") is not None
            ]
        )
        == 1
    )


@pytest.mark.asyncio
async def test_external_cancel_suppressed_before_first_stop_reports_false_on_retry() -> None:
    control = BackgroundLoopControl(name="sm-external", stop_grace=timedelta(seconds=5))
    control.arm()
    started = asyncio.Event()

    async def loop() -> None:
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            return

    control.task = asyncio.create_task(loop())
    await asyncio.wait_for(started.wait(), timeout=1.0)

    control.task.cancel()
    await asyncio.wait_for(control.task, timeout=1.0)

    assert not control.task.cancelled()
    assert control.task.cancelling() > 0

    first = await control.stop(deadline=asyncio.get_running_loop().time() + 0.05)
    second = await control.stop(deadline=asyncio.get_running_loop().time() + 0.05)

    assert first is False
    assert second is False


@pytest.mark.asyncio
async def test_second_cancel_during_graceful_unwind_propagates_immediately(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(loop_mod, "STOP_CANCEL_GRACE_SECONDS", 0.5)
    logger_mock = MagicMock()
    monkeypatch.setattr(loop_mod, "logger", logger_mock)
    control = BackgroundLoopControl(name="sm-second-cancel", stop_grace=timedelta(seconds=5))
    control.arm()
    started = asyncio.Event()
    cancelled = asyncio.Event()
    release = asyncio.Event()

    async def loop() -> None:
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled.set()
            await release.wait()

    task = asyncio.create_task(loop())
    control.task = task
    await asyncio.wait_for(started.wait(), timeout=1.0)

    stopper = asyncio.create_task(control.stop(deadline=asyncio.get_running_loop().time() + 5.0))

    try:
        await asyncio.sleep(0)
        stopper.cancel()
        await asyncio.wait_for(cancelled.wait(), timeout=0.2)
        assert not stopper.done()

        second_cancel_at = asyncio.get_running_loop().time()
        stopper.cancel()

        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(stopper, timeout=0.2)

        assert asyncio.get_running_loop().time() - second_cancel_at < 0.2

    finally:
        release.set()
        with suppress(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_late_raise_after_abandonment_is_logged_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(loop_mod, "STOP_CANCEL_GRACE_SECONDS", CANCEL_WAIT)
    logger_mock = MagicMock()
    monkeypatch.setattr(loop_mod, "logger", logger_mock)
    control = BackgroundLoopControl(name="sm-late-raise", stop_grace=timedelta(seconds=5))
    control.arm()
    started = asyncio.Event()
    release = asyncio.Event()
    error = RuntimeError("late boom")

    async def loop() -> None:
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await release.wait()
            raise error from None

    task = asyncio.create_task(loop())
    control.task = task
    await asyncio.wait_for(started.wait(), timeout=1.0)

    result = await control.stop(deadline=asyncio.get_running_loop().time())
    assert result is False
    assert not task.done()

    release.set()
    for _ in range(10):
        await asyncio.sleep(0)
        if task.done():
            break
    await asyncio.sleep(0)

    assert task.done() and not task.cancelled()
    assert not getattr(task, "_log_traceback", False)

    error_calls = [
        call for call in logger_mock.error.call_args_list if call.kwargs.get("exc_info") is not None
    ]
    assert len(error_calls) == 1
    assert "sm-late-raise" in str(error_calls[0])
    assert error_calls[0].kwargs["exc_info"] is error


@pytest.mark.asyncio
async def test_unwind_observes_an_already_done_task_without_latching_cancellation() -> None:
    control = BackgroundLoopControl(name="sm-done", stop_grace=timedelta(seconds=5))
    control.arm()
    task = asyncio.create_task(asyncio.sleep(0))
    control.task = task
    await task

    record = control._record_for(task)
    await control._cancel_and_unwind(task, record)

    assert record.cancel_requested is False
    assert record.observed is True
    assert task.cancelling() == 0
