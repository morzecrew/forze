"""Low-level executors for resolved scope stages."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from forze.application._logger import logger
from forze.application.contracts.execution import (
    Before,
    ExecutionGraph,
    ExecutionPipeline,
    Finally,
    Middleware,
    OnFailure,
    OnSuccess,
    Outcome,
)

from ...graph_run import run_graph_waves_forward

# ----------------------- #


async def run_graph_before[Args](
    graph: ExecutionGraph[Before[Args]],
    args: Args,
) -> None:
    """Run before hooks in topological wave order."""

    async def _run_hook(hook: Before[Args]) -> None:
        await hook(args)

    await run_graph_waves_forward(graph, _run_hook, concurrent=False)


# ....................... #


async def run_graph_on_success[Args, R](
    graph: ExecutionGraph[OnSuccess[Args, R]],
    args: Args,
    result: R,
) -> None:
    """Run on-success hooks in topological wave order."""

    async def _run_hook(hook: OnSuccess[Args, R]) -> None:
        await hook(args, result)

    await run_graph_waves_forward(graph, _run_hook, concurrent=False)


# ....................... #


async def run_pipeline_on_failure[Args](
    pipeline: ExecutionPipeline[OnFailure[Args]],
    args: Args,
    exc: Exception,
) -> None:
    """Run on-failure hooks in pipeline order."""

    for hook in pipeline.steps:
        await hook(args, exc)


# ....................... #


async def run_pipeline_finally[Args, R](
    pipeline: ExecutionPipeline[Finally[Args, R]],
    args: Args,
    outcome: Outcome[R],
    *,
    cancelled: bool = False,
) -> None:
    """Run finally hooks in pipeline order, every one of them even across a cancellation.

    A cancellation that interrupts a hook is held until the hooks after it have run, then
    re-raised, so an audit hook later in the pipeline still observes the outcome. While the
    scope is cancelled (*cancelled*, or a cancellation held here), a hook that raises is
    logged and the next one runs: raised, it would replace the cancellation. Otherwise a
    raising hook propagates at once, as before.

    :param pipeline: The scope's finally hooks.
    :param args: The operation's arguments.
    :param outcome: What the hooks observe.
    :param cancelled: Whether the scope is unwinding a cancellation.
    """

    held: asyncio.CancelledError | None = None

    for hook in pipeline.steps:
        try:
            await hook(args, outcome)

        except asyncio.CancelledError as e:
            held = held or e

        except Exception:
            if not cancelled and held is None:
                raise

            logger.exception("A finally hook failed while the operation was cancelled")

    if held is not None:
        raise held


# ....................... #


async def run_pipeline_on_success[Args, R](
    pipeline: ExecutionPipeline[OnSuccess[Args, R]],
    args: Args,
    result: R,
) -> None:
    """Run on-success pipeline hooks (including dispatch) in order."""

    for hook in pipeline.steps:
        await hook(args, result)


# ....................... #


def _wrap_step[Args, R](
    middleware: Middleware[Any, Any],
    nxt: Callable[[Args], Awaitable[R]],
) -> Callable[[Args], Awaitable[R]]:
    async def _call(call_args: Args) -> R:
        return await middleware(nxt, call_args)

    return _call


async def run_wrap_pipeline[Args, R](
    pipeline: ExecutionPipeline[Middleware[Any, Any]],
    args: Args,
    inner: Callable[[Args], Awaitable[R]],
) -> R:
    """Run middleware wrap chain; higher priority is closer to the handler.

    Folds the chain iteratively from the innermost handler outward instead of
    recursing per request, so there is no recursion frame or repeated ``len()`` per
    middleware, and a chain with no middleware calls the handler directly.
    """

    steps = pipeline.steps

    if not steps:
        return await inner(args)

    call = inner

    for middleware in reversed(steps):
        call = _wrap_step(middleware, call)

    return await call(args)
