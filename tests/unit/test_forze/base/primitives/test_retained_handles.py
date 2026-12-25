"""Unit coverage for the retained-handle ledger primitive."""

from typing import Any

import pytest

from forze.base.primitives.retained_handles import RetainedHandle, RetainedHandleLedger


class _Noop:
    async def release_ok(self) -> bool:
        return True

    async def release_fail(self) -> bool:
        return False


@pytest.mark.asyncio
async def test_track_identity_idempotence_and_callbacks() -> None:
    ledger = RetainedHandleLedger()
    resource = object()
    noop = _Noop()
    first = ledger.track(resource, "connection", noop.release_ok)
    second = ledger.track(resource, "connection", noop.release_ok)

    assert second is first
    assert ledger.get(resource) is first
    assert ledger.live() == [first]
    assert ledger.has_live("connection") is True
    assert ledger.has_live("channel") is False
    assert await ledger.drain() is True
    assert ledger.get(resource) is None


@pytest.mark.asyncio
async def test_attempt_and_confirm_of_foreign_handle() -> None:
    ledger = RetainedHandleLedger()
    noop = _Noop()
    foreign = RetainedHandle(kind="connection", resource=object(), release=noop.release_ok)

    assert await ledger.attempt(foreign) is False
    assert await ledger.attempt(foreign) is False
    assert ledger.confirm(foreign) is False
    assert foreign.confirmed is True
    assert ledger.transfer(foreign) is False
    assert foreign.transferred is True


@pytest.mark.asyncio
async def test_drain_failure_without_callbacks_keeps_handle() -> None:
    ledger = RetainedHandleLedger()
    resource = object()
    noop = _Noop()
    handle = ledger.track(resource, "connection", noop.release_fail)

    assert await ledger.drain() is False
    assert ledger.get(resource) is handle
    assert handle.confirmed is False


@pytest.mark.asyncio
async def test_change_callback_and_eligibility_filters() -> None:
    changed: list[Any] = []
    ledger = RetainedHandleLedger(on_change=lambda handle: changed.append(handle))
    noop = _Noop()
    first = ledger.track(object(), "a", noop.release_ok)
    second = ledger.track(object(), "b", noop.release_ok)
    checked = [second]

    assert await ledger.drain(eligible=lambda handle: handle in checked) is False
    assert ledger.confirm(first) is True
    assert changed == [second, first]
    assert await ledger.drain(eligible=lambda handle: handle in checked) is True
    assert ledger.confirm(second) is False

    silent = RetainedHandleLedger()
    assert silent.transfer(silent.track(object(), "x", noop.release_ok)) is True
