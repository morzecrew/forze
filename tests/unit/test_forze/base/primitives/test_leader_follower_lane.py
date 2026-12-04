"""Unit tests for :class:`~forze.base.primitives.lanes.LeaderFollowerLane`."""

import asyncio

import pytest

from forze.base.primitives.lanes import LeaderFollowerLane

# ----------------------- #


class TestLeaderFollowerLane:
    @pytest.mark.asyncio
    async def test_concurrent_callers_run_factory_once(self) -> None:
        lane = LeaderFollowerLane[int]()
        gate = asyncio.Event()
        calls = 0

        async def factory() -> int:
            nonlocal calls
            calls += 1
            await gate.wait()
            return 42

        leader = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)
        follower = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)

        gate.set()

        assert await leader == 42
        assert await follower == 42
        assert calls == 1  # the follower coalesced onto the leader

    @pytest.mark.asyncio
    async def test_distinct_keys_run_independently(self) -> None:
        lane = LeaderFollowerLane[int]()

        assert await lane.run("a", lambda: _return(1)) == 1
        assert await lane.run("b", lambda: _return(2)) == 2

    @pytest.mark.asyncio
    async def test_followers_share_leader_failure(self) -> None:
        lane = LeaderFollowerLane[int]()
        gate = asyncio.Event()

        async def factory() -> int:
            await gate.wait()
            raise RuntimeError("boom")

        leader = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)
        follower = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)

        gate.set()

        with pytest.raises(RuntimeError):
            await leader

        with pytest.raises(RuntimeError):
            await follower

    @pytest.mark.asyncio
    async def test_follower_retries_leadership_when_leader_cancelled(self) -> None:
        lane = LeaderFollowerLane[int]()
        gate = asyncio.Event()
        calls = 0

        async def factory() -> int:
            nonlocal calls
            calls += 1
            await gate.wait()
            return 7

        leader = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)
        follower = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)

        leader.cancel()
        await asyncio.sleep(0)
        gate.set()

        assert await follower == 7
        assert calls == 2  # the follower became the new leader

        with pytest.raises(asyncio.CancelledError):
            await leader

    @pytest.mark.asyncio
    @pytest.mark.timeout(10)  # the defect spins the event loop, so the run never yields again
    async def test_a_cancelled_follower_leaves_the_leader_and_other_followers_their_result(
        self,
    ) -> None:
        lane = LeaderFollowerLane[int]()
        gate = asyncio.Event()
        calls = 0

        async def factory() -> int:
            nonlocal calls
            calls += 1
            await gate.wait()
            return 9

        leader = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)
        cancelled = asyncio.create_task(lane.run("k", factory))
        survivor = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)

        cancelled.cancel()
        await asyncio.sleep(0)
        gate.set()

        assert await leader == 9
        assert await survivor == 9
        assert calls == 1  # nobody re-led: the leader's run was never in doubt

        with pytest.raises(asyncio.CancelledError):
            await cancelled

    @pytest.mark.asyncio
    @pytest.mark.timeout(10)
    async def test_a_follower_cancelled_with_its_leader_stays_cancelled(self) -> None:
        lane = LeaderFollowerLane[int]()
        gate = asyncio.Event()
        calls = 0

        async def factory() -> int:
            nonlocal calls
            calls += 1
            await gate.wait()
            return 3

        leader = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)
        follower = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)

        leader.cancel()  # the leader runs first, so the shared future is cancelled
        follower.cancel()  # by the time the follower sees its own cancellation
        gate.set()

        with pytest.raises(asyncio.CancelledError):
            await follower

        with pytest.raises(asyncio.CancelledError):
            await leader

        assert calls == 1  # the cancelled follower did not lead a second run

    @pytest.mark.asyncio
    async def test_on_result_runs_for_leader_only_after_the_result(self) -> None:
        lane = LeaderFollowerLane[int]()
        gate = asyncio.Event()
        warmed: list[int] = []

        async def factory() -> int:
            await gate.wait()
            return 5

        async def on_result(value: int) -> None:
            warmed.append(value)

        leader = asyncio.create_task(lane.run("k", factory, on_result=on_result))
        await asyncio.sleep(0)
        follower = asyncio.create_task(lane.run("k", factory, on_result=on_result))
        await asyncio.sleep(0)

        gate.set()

        assert await leader == 5
        assert await follower == 5
        assert warmed == [5]  # only the leader ran the post-step

    @pytest.mark.asyncio
    async def test_contains_reflects_inflight_state(self) -> None:
        lane = LeaderFollowerLane[int]()
        gate = asyncio.Event()

        async def factory() -> int:
            await gate.wait()
            return 1

        assert "k" not in lane

        leader = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)
        assert "k" in lane  # a leader is in flight

        gate.set()
        await leader
        assert "k" not in lane  # cleared on completion

    @pytest.mark.asyncio
    async def test_clear_drops_tracked_futures(self) -> None:
        lane = LeaderFollowerLane[int]()
        gate = asyncio.Event()

        async def factory() -> int:
            await gate.wait()
            return 1

        leader = asyncio.create_task(lane.run("k", factory))
        await asyncio.sleep(0)
        assert "k" in lane

        lane.clear()
        assert "k" not in lane

        gate.set()
        await leader  # the leader still completes; clear only drops tracking


async def _return(value: int) -> int:
    return value
