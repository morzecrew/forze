"""Tests for resolved operation plan execution."""

from __future__ import annotations

import asyncio

import attrs
import pytest

from forze.application.contracts.execution import (
    BeforeStep,
    DispatchStep,
    FinallyStep,
    Handler,
    MiddlewareStep,
    OnFailureStep,
    OnSuccessStep,
)
from forze.application.contracts.execution.value_objects import Failure, Success
from forze.application.execution import ExecutionContext, bind_deadline
from forze.application.execution.operations.registry import OperationRegistry
from forze.base.exceptions import CoreException, ExceptionKind
from forze_mock import MockDepsModule
from tests.support.execution_context import (
    context_from_deps,
)

# ----------------------- #


def _before_factory(order: list[str], name: str):
    def _factory(_ctx):
        async def _before(_args) -> None:
            order.append(name)

        return _before

    return _factory


def _on_success_factory(order: list[str], name: str):
    def _factory(_ctx):
        async def _on_success(_args, _result) -> None:
            order.append(name)

        return _on_success

    return _factory


def _on_failure_factory(order: list[str], name: str):
    def _factory(_ctx):
        async def _on_failure(_args, _exc) -> None:
            order.append(name)

        return _on_failure

    return _factory


def _finally_factory(order: list[str], name: str):
    def _factory(_ctx):
        async def _finally(_args, outcome) -> None:
            if isinstance(outcome, Success):
                order.append(f"{name}:success")
            else:
                assert isinstance(outcome, Failure)
                order.append(f"{name}:failure")

        return _finally

    return _factory


def _wrap_factory(order: list[str], name: str):
    def _factory(_ctx):
        async def _wrap(next, args):
            order.append(f"{name}:before")
            result = await next(args)
            order.append(f"{name}:after")
            return result

        return _wrap

    return _factory


@pytest.fixture
def ctx() -> ExecutionContext:
    return context_from_deps(MockDepsModule()())


@attrs.define(slots=True, kw_only=True, frozen=True)
class EchoHandler(Handler[str, str]):
    label: str = "handler"

    async def __call__(self, args: str) -> str:
        return f"{self.label}:{args}"


@attrs.define(slots=True, kw_only=True, frozen=True)
class FailHandler(Handler[str, str]):
    async def __call__(self, args: str) -> str:
        raise RuntimeError(args)


class TestBeforeAndOnSuccess:
    @pytest.mark.asyncio
    async def test_before_runs_before_handler_on_success_after(self, ctx: ExecutionContext) -> None:
        order: list[str] = []
        reg = (
            OperationRegistry(handlers={"op": lambda _ctx: EchoHandler()})
            .bind("op")
            .bind_outer()
            .before(BeforeStep(id="b", factory=_before_factory(order, "before")))
            .on_success(OnSuccessStep(id="s", factory=_on_success_factory(order, "on_success")))
            .finish(deep=True)
            .freeze()
        )
        resolved = reg.resolve("op", ctx)
        result = await resolved("x")

        assert result == "handler:x"
        assert order == ["before", "on_success"]


class TestOnFailureAndFinally:
    @pytest.mark.asyncio
    async def test_on_failure_on_error_skips_on_success(self, ctx: ExecutionContext) -> None:
        order: list[str] = []
        reg = (
            OperationRegistry(handlers={"op": lambda _ctx: FailHandler()})
            .bind("op")
            .bind_outer()
            .on_success(OnSuccessStep(id="s", factory=_on_success_factory(order, "on_success")))
            .on_failure(OnFailureStep(id="f", factory=_on_failure_factory(order, "on_failure")))
            .finish(deep=True)
            .freeze()
        )
        resolved = reg.resolve("op", ctx)

        with pytest.raises(RuntimeError, match="boom"):
            await resolved("boom")

        assert order == ["on_failure"]

    @pytest.mark.asyncio
    async def test_finally_runs_on_success_and_failure(self, ctx: ExecutionContext) -> None:
        order: list[str] = []
        reg = (
            OperationRegistry(
                handlers={
                    "ok": lambda _ctx: EchoHandler(),
                    "fail": lambda _ctx: FailHandler(),
                },
            )
            .bind("ok", "fail")
            .bind_outer()
            .finally_(FinallyStep(id="fin", factory=_finally_factory(order, "finally")))
            .finish(deep=True)
            .freeze()
        )

        await reg.resolve("ok", ctx)("a")
        order.clear()

        with pytest.raises(RuntimeError):
            await reg.resolve("fail", ctx)("b")

        assert order == ["finally:failure"]


class TestBeforeFailureHookPhases:
    """A before-guard denial always reaches finally hooks but never on_failure."""

    def _registry(self, order: list[str], *, handler_fails: bool = False):
        def _before_factory_deny(_ctx):
            async def _before(_args) -> None:
                order.append("before")
                raise RuntimeError("denied")

            return _before

        handler = FailHandler() if handler_fails else EchoHandler()
        before = (
            BeforeStep(id="b", factory=_before_factory_deny)
            if not handler_fails
            else BeforeStep(id="b", factory=_before_factory(order, "before"))
        )

        return (
            OperationRegistry(handlers={"op": lambda _ctx: handler})
            .bind("op")
            .bind_outer()
            .before(before)
            .on_failure(OnFailureStep(id="f", factory=_on_failure_factory(order, "on_failure")))
            .finally_(FinallyStep(id="fin", factory=_finally_factory(order, "finally")))
            .finish(deep=True)
            .freeze()
        )

    @pytest.mark.asyncio
    async def test_before_failure_runs_finally_but_not_on_failure(
        self, ctx: ExecutionContext
    ) -> None:
        order: list[str] = []
        reg = self._registry(order)

        with pytest.raises(RuntimeError, match="denied"):
            await reg.resolve("op", ctx)("x")

        assert order == ["before", "finally:failure"]

    @pytest.mark.asyncio
    async def test_handler_failure_runs_both_on_failure_and_finally(
        self, ctx: ExecutionContext
    ) -> None:
        order: list[str] = []
        reg = self._registry(order, handler_fails=True)

        with pytest.raises(RuntimeError, match="boom"):
            await reg.resolve("op", ctx)("boom")

        assert order == ["before", "on_failure", "finally:failure"]


def _outcome_recorder(seen: list[object]):
    def _factory(_ctx):
        async def _finally(_args, outcome) -> None:
            seen.append(outcome)

        return _finally

    return _factory


def _blocking_before(entered: asyncio.Event):
    def _factory(_ctx):
        async def _before(_args) -> None:
            entered.set()
            await asyncio.Event().wait()

        return _before

    return _factory


@attrs.define(slots=True, kw_only=True, frozen=True)
class BlockingHandler(Handler[str, str]):
    entered: asyncio.Event

    async def __call__(self, args: str) -> str:
        self.entered.set()
        await asyncio.Event().wait()
        return args


class TestCancellationHookPhases:
    """A cancelled operation reaches finally hooks as a failure, and the cancel propagates."""

    def _registry(
        self,
        seen: list[object],
        order: list[str],
        entered: asyncio.Event,
        *,
        block_in_before: bool = False,
        raising_finally: bool = False,
    ):
        before = _blocking_before(entered) if block_in_before else _before_factory(order, "before")
        handler = EchoHandler() if block_in_before else BlockingHandler(entered=entered)
        binder = (
            OperationRegistry(handlers={"op": lambda _ctx: handler})
            .bind("op")
            .bind_outer()
            .before(BeforeStep(id="b", factory=before))
            .on_failure(OnFailureStep(id="f", factory=_on_failure_factory(order, "on_failure")))
            .finally_(FinallyStep(id="fin", factory=_outcome_recorder(seen)))
        )

        if raising_finally:

            def _raising(_ctx):
                async def _finally(_args, _outcome) -> None:
                    raise RuntimeError("finally hook failed")

                return _finally

            binder = binder.finally_(FinallyStep(id="boom", factory=_raising))

        return binder.finish(deep=True).freeze()

    async def _cancel_once_entered(self, reg, ctx: ExecutionContext, entered) -> None:
        task = asyncio.create_task(reg.resolve("op", ctx)("x"))
        await entered.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

    @pytest.mark.parametrize("block_in_before", [False, True], ids=["handler", "before"])
    async def test_a_cancel_reaches_finally_as_a_failure(
        self, ctx: ExecutionContext, block_in_before: bool
    ) -> None:
        seen: list[object] = []
        order: list[str] = []
        entered = asyncio.Event()
        reg = self._registry(seen, order, entered, block_in_before=block_in_before)

        await self._cancel_once_entered(reg, ctx, entered)

        [outcome] = seen
        assert isinstance(outcome, Failure), outcome
        assert isinstance(outcome.exc, CoreException)
        assert (outcome.exc.kind, outcome.exc.code) == (
            ExceptionKind.TIMEOUT,
            "operation_cancelled",
        )
        assert isinstance(outcome.exc.__cause__, asyncio.CancelledError)
        # Reactions do not run inside a cancelled task; only observers hear of it.
        assert "on_failure" not in order

    async def test_a_deadline_reaches_finally_as_the_timeout_the_caller_sees(
        self, ctx: ExecutionContext
    ) -> None:
        seen: list[object] = []
        reg = self._registry(seen, [], asyncio.Event())

        with bind_deadline(0.05), pytest.raises(CoreException) as caught:
            await reg.resolve("op", ctx)("x")

        [outcome] = seen
        assert isinstance(outcome, Failure), outcome
        assert isinstance(outcome.exc, CoreException)
        assert (
            (outcome.exc.kind, outcome.exc.code)
            == (
                caught.value.kind,
                caught.value.code,
            )
            == (ExceptionKind.TIMEOUT, "deadline_exceeded")
        )

    async def test_a_raising_finally_hook_cannot_swallow_the_cancel(
        self, ctx: ExecutionContext
    ) -> None:
        seen: list[object] = []
        entered = asyncio.Event()
        reg = self._registry(seen, [], entered, raising_finally=True)

        await self._cancel_once_entered(reg, ctx, entered)

        assert [type(outcome) for outcome in seen] == [Failure]


class TestFinallyHooksAcrossACancel:
    """Every finally hook runs across a cancel, so an audit hook later in the pipeline is not skipped."""

    @staticmethod
    def _registry(seen: list[object], first_hook, *, handler: Handler[str, str]):
        def _first(_ctx):
            return first_hook

        return (
            OperationRegistry(handlers={"op": lambda _ctx: handler})
            .bind("op")
            .bind_outer()
            .finally_(FinallyStep(id="first", priority=0, factory=_first))
            .finally_(FinallyStep(id="later", priority=10, factory=_outcome_recorder(seen)))
            .finish(deep=True)
            .freeze()
        )

    async def test_a_raising_hook_does_not_skip_the_later_ones_on_cancel(
        self, ctx: ExecutionContext
    ) -> None:
        seen: list[object] = []
        ran: list[str] = []
        entered = asyncio.Event()

        async def _raising(_args, _outcome) -> None:
            ran.append("first")
            raise RuntimeError("finally hook failed")

        reg = self._registry(seen, _raising, handler=BlockingHandler(entered=entered))
        task = asyncio.create_task(reg.resolve("op", ctx)("x"))
        await entered.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert ran == ["first"]
        assert [type(outcome) for outcome in seen] == [Failure]

    async def test_a_cancel_inside_a_hook_still_runs_the_later_ones(
        self, ctx: ExecutionContext
    ) -> None:
        seen: list[object] = []
        in_hook = asyncio.Event()

        async def _blocking(_args, _outcome) -> None:
            in_hook.set()
            await asyncio.Event().wait()

        reg = self._registry(seen, _blocking, handler=EchoHandler())
        task = asyncio.create_task(reg.resolve("op", ctx)("x"))
        await in_hook.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        # The handler finished before the cancel, so the outcome is its success.
        assert [type(outcome) for outcome in seen] == [Success]


class TestWrapOrdering:
    @pytest.mark.asyncio
    async def test_wrap_higher_priority_closer_to_handler(self, ctx: ExecutionContext) -> None:
        order: list[str] = []
        reg = (
            OperationRegistry(handlers={"op": lambda _ctx: EchoHandler()})
            .bind("op")
            .bind_outer()
            .wrap(
                MiddlewareStep(
                    id="outer",
                    factory=_wrap_factory(order, "outer"),
                    priority=10,
                ),
                MiddlewareStep(
                    id="inner",
                    factory=_wrap_factory(order, "inner"),
                    priority=100,
                ),
            )
            .finish(deep=True)
            .freeze()
        )
        await reg.resolve("op", ctx)("x")

        assert order == [
            "outer:before",
            "inner:before",
            "inner:after",
            "outer:after",
        ]

    @pytest.mark.asyncio
    async def test_outer_wraps_pass_rewritten_args_on_to_the_handler(
        self, ctx: ExecutionContext
    ) -> None:
        # A policy wrap narrows the request it passes on; the handler must run on that one.
        def _rewrite(suffix: str):
            def _factory(_ctx):
                async def _wrap(next, args):
                    return await next(f"{args}+{suffix}")

                return _wrap

            return _factory

        reg = (
            OperationRegistry(handlers={"op": lambda _ctx: EchoHandler()})
            .bind("op")
            .bind_outer()
            .wrap(
                MiddlewareStep(id="a", factory=_rewrite("a"), priority=10),
                MiddlewareStep(id="b", factory=_rewrite("b"), priority=100),
            )
            .finish(deep=True)
            .freeze()
        )

        assert await reg.resolve("op", ctx)("x") == "handler:x+a+b"


class TestTransactionScope:
    @pytest.mark.asyncio
    async def test_tx_before_runs_inside_scope(self, ctx: ExecutionContext) -> None:
        order: list[str] = []
        depth_at_before: list[int] = []

        def _tx_before_factory(_ctx):
            async def _before(_args) -> None:
                order.append("tx_before")
                depth_at_before.append(ctx.tx_ctx.depth())

            return _before

        reg = (
            OperationRegistry(handlers={"op": lambda _ctx: EchoHandler()})
            .bind("op")
            .bind_tx()
            .set_route("mock")
            .before(BeforeStep(id="tb", factory=_tx_before_factory))
            .finish(deep=True)
            .freeze()
        )
        await reg.resolve("op", ctx)("x")

        assert order == ["tx_before"]
        assert depth_at_before == [1]


class TestAfterCommit:
    @pytest.mark.asyncio
    async def test_after_commit_runs_after_handler_before_outer_on_success(
        self, ctx: ExecutionContext
    ) -> None:
        order: list[str] = []
        reg = (
            OperationRegistry(handlers={"op": lambda _ctx: EchoHandler()})
            .bind("op")
            .bind_tx()
            .set_route("mock")
            .after_commit(
                OnSuccessStep(
                    id="ac",
                    factory=_on_success_factory(order, "after_commit"),
                )
            )
            .finish(deep=False)
            .bind_outer()
            .on_success(OnSuccessStep(id="os", factory=_on_success_factory(order, "outer_os")))
            .finish(deep=True)
            .freeze()
        )
        await reg.resolve("op", ctx)("x")

        assert order == ["after_commit", "outer_os"]


class TestAfterCommitRegistrationGuard:
    @pytest.mark.asyncio
    async def test_empty_after_commit_stages_register_no_deferred_callback(
        self, ctx: ExecutionContext
    ) -> None:
        from forze.application.execution.operations.planning.scopes import (
            ResolvedTransactionScope,
        )
        from forze.application.execution.operations.run.plan import (
            run_resolved_tx_scope,
        )

        deferred: list[object] = []

        async def _defer(cb) -> None:
            deferred.append(cb)

        tx = ResolvedTransactionScope(route="mock")
        result = await run_resolved_tx_scope(
            tx,
            EchoHandler(),
            "x",
            tx_runner=ctx.tx_ctx.scope,
            defer_after_commit=_defer,
        )

        assert result == "handler:x"
        assert deferred == []  # nothing to run after commit -> nothing registered


class TestResolveTimeTxValidation:
    """A route-less tx scope with stages is rejected when the plan is resolved.

    The plan is frozen after resolution, so the configuration error surfaces at
    resolve (construction) time — not on the first call — and the runner performs
    no per-call emptiness re-validation.
    """

    def test_unrouted_tx_scope_with_stages_rejected_at_construction(self) -> None:
        from forze.application.contracts.execution.value_objects import (
            ExecutionPipeline,
        )
        from forze.application.execution.operations.planning.scopes import (
            ResolvedTransactionScope,
        )
        from forze.base.exceptions import CoreException, ExceptionKind

        async def _wrap(next_, args):
            return await next_(args)

        with pytest.raises(CoreException) as ei:
            ResolvedTransactionScope(wrap=ExecutionPipeline(steps=(_wrap,)))

        assert ei.value.kind is ExceptionKind.INTERNAL
        assert "no route" in str(ei.value)

    def test_unrouted_tx_scope_without_stages_is_fine(self) -> None:
        from forze.application.execution.operations.planning.scopes import (
            ResolvedTransactionScope,
        )

        tx = ResolvedTransactionScope()

        assert tx.is_empty() is True
        assert tx.body_is_empty() is True

    @pytest.mark.asyncio
    async def test_no_per_call_emptiness_revalidation(
        self, ctx: ExecutionContext, monkeypatch
    ) -> None:
        # Emptiness is precomputed at resolution time: running the operation must
        # not call the emptiness methods at all.
        from forze.application.execution.operations.planning.scopes import (
            ResolvedScope,
            ResolvedTransactionScope,
        )

        reg = (
            OperationRegistry(handlers={"op": lambda _ctx: EchoHandler()})
            .bind("op")
            .finish()
            .freeze()
        )
        resolved = reg.resolve("op", ctx)

        def _spy(_self):
            raise AssertionError("emptiness recomputed on the call path")

        monkeypatch.setattr(ResolvedScope, "body_is_empty", _spy)
        monkeypatch.setattr(ResolvedTransactionScope, "is_empty", _spy)

        assert await resolved("x") == "handler:x"

    def test_precomputed_emptiness_matches_contents(self) -> None:
        from forze.application.contracts.execution.value_objects import (
            ExecutionPipeline,
        )
        from forze.application.execution.operations.planning.scopes import (
            ResolvedScope,
            ResolvedTransactionScope,
        )

        async def _fin(_args, _outcome):
            pass

        scope = ResolvedScope(finally_=ExecutionPipeline(steps=(_fin,)))

        assert scope.finally_empty is False
        assert scope.body_empty is False
        assert scope.body_is_empty() is False

        empty = ResolvedScope()

        assert empty.finally_empty is True
        assert empty.body_empty is True

        tx = ResolvedTransactionScope(
            route="mock",
            finally_=ExecutionPipeline(steps=(_fin,)),
        )

        assert tx.body_empty is False
        assert tx.after_commit_empty is True
        assert tx.empty is False
        assert tx.is_empty() is False


class TestDispatch:
    @pytest.mark.asyncio
    async def test_dispatch_invokes_target_operation(self, ctx: ExecutionContext) -> None:
        calls: list[str] = []

        @attrs.define(slots=True, kw_only=True, frozen=True)
        class TargetHandler(Handler[str, str]):
            async def __call__(self, args: str) -> str:
                calls.append(args)
                return f"target:{args}"

        reg = (
            OperationRegistry(
                handlers={
                    "main": lambda _ctx: EchoHandler(label="main"),
                    "target": lambda _ctx: TargetHandler(),
                },
            )
            .bind("main")
            .bind_outer()
            .dispatch(
                DispatchStep(
                    id="d",
                    target="target",
                    mapper=lambda _args, result: f"mapped:{result}",
                )
            )
            .finish(deep=True)
            .freeze()
        )
        result = await reg.resolve("main", ctx)("in")

        assert result == "main:in"
        assert calls == ["mapped:main:in"]


class TestFullOrdering:
    @pytest.mark.asyncio
    async def test_outer_tx_after_commit_stage_order(self, ctx: ExecutionContext) -> None:
        order: list[str] = []
        reg = (
            OperationRegistry(handlers={"op": lambda _ctx: EchoHandler()})
            .bind("op")
            .bind_outer()
            .before(BeforeStep(id="ob", factory=_before_factory(order, "outer_before")))
            .on_success(
                OnSuccessStep(
                    id="oos",
                    factory=_on_success_factory(order, "outer_on_success"),
                )
            )
            .finish(deep=False)
            .bind_tx()
            .set_route("mock")
            .before(BeforeStep(id="tb", factory=_before_factory(order, "tx_before")))
            .on_success(
                OnSuccessStep(
                    id="tos",
                    factory=_on_success_factory(order, "tx_on_success"),
                )
            )
            .after_commit(
                OnSuccessStep(
                    id="ac",
                    factory=_on_success_factory(order, "after_commit"),
                )
            )
            .finish(deep=True)
            .freeze()
        )
        await reg.resolve("op", ctx)("x")

        assert order == [
            "outer_before",
            "tx_before",
            "tx_on_success",
            "after_commit",
            "outer_on_success",
        ]
