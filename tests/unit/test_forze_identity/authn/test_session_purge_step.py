"""The lifecycle step that purges expired sessions.

The Postgres and Mongo legs of the scenario are in
``tests/integration/test_forze_authn/test_pg_token_lifecycle_refresh.py`` and
``tests/integration/test_forze_mongo/test_mongo_session_purge.py``.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from forze.application.contracts.authn import AuthnIdentity
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import utcnow
from forze.testing import context_from_deps
from forze_identity.authn.application.specs import session_spec
from forze_identity.authn.domain.models.session import CreateSessionCmd
from forze_identity.authn.execution import authn_session_purge_lifecycle_step
from forze_identity.authn.execution import lifecycle as lifecycle_module
from forze_mock import MockDepsModule, MockState
from forze_mock.adapters.identity import MockSessionPurgePort, MockTokenLifecyclePort
from tests.support.second_factor_conformance import START, frozen_clock
from tests.support.session_purge_conformance import run_session_purge_scenario

pytestmark = pytest.mark.unit

# ----------------------- #


async def test_the_purge_keeps_a_rotated_row_for_its_retention() -> None:
    await run_session_purge_scenario(context_from_deps(MockDepsModule()()))


async def test_the_purge_reaches_the_mocks_stand_in_token_lifecycle() -> None:
    state = MockState()

    def store() -> dict[str, Any]:
        return state.identity["authn"]["main"]

    async def rows() -> list[tuple[Any, bool]]:
        return [
            (sid, session["revoked_at"] is None and session["rotated_at"] is None)
            for sid, session in store()["sessions"].items()
        ]

    await run_session_purge_scenario(
        context_from_deps(MockDepsModule(state=state)()),
        lifecycle=MockTokenLifecyclePort(state=state),
        rows=rows,
    )

    sessions = store()["sessions"]

    assert all(issued["session_id"] in sessions for issued in store()["access_tokens"].values())


async def test_the_stand_in_purge_takes_the_earliest_expired_sessions_of_every_route() -> None:
    state = MockState()

    with frozen_clock() as clock:
        for route in ("other", "main", "main"):
            lifecycle = MockTokenLifecyclePort(state=state, route=route)
            await lifecycle.issue_tokens(AuthnIdentity(principal_id=uuid4()))
            clock.instant += timedelta(hours=1)

    def left(route: str) -> int:
        return len(state.identity["authn"][route]["sessions"])

    purge = MockSessionPurgePort(state=state)
    lifetime = timedelta(days=7)

    # Every session has expired: the limit takes the earliest, on the other route.
    assert await purge.purge_expired_sessions(limit=1, before=START + timedelta(days=8)) == 1
    assert (left("other"), left("main")) == (0, 2)

    # A session expiring at the bound goes; one expiring after it stays.
    before = START + lifetime + timedelta(hours=1)

    assert await purge.purge_expired_sessions(limit=5, before=before) == 1
    assert left("main") == 1


@pytest.mark.parametrize(
    "error", [exc.internal("store down"), RuntimeError("driver bug")], ids=["core", "other"]
)
async def test_a_failing_document_purge_leaves_the_stand_in_purged(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    documents = AsyncMock(side_effect=error)
    monkeypatch.setattr(lifecycle_module, "purge_expired", documents)
    state = MockState()
    ctx = context_from_deps(MockDepsModule(state=state)())

    with frozen_clock() as clock:
        await MockTokenLifecyclePort(state=state).issue_tokens(AuthnIdentity(principal_id=uuid4()))
        clock.instant += timedelta(days=40)
        await authn_session_purge_lifecycle_step().startup._tick(ctx)  # type: ignore[attr-defined]

    assert documents.await_count == 1
    assert state.identity["authn"]["main"]["sessions"] == {}


async def test_locked_keys_skip_the_document_purge_without_an_error_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    locked = exc.unavailable("Encryption keys are locked", code="core.crypto.locked")
    documents = AsyncMock(side_effect=locked)
    log = Mock()
    monkeypatch.setattr(lifecycle_module, "purge_expired", documents)
    monkeypatch.setattr(lifecycle_module, "logger", log)
    state = MockState()
    ctx = context_from_deps(MockDepsModule(state=state)())

    with frozen_clock() as clock:
        await MockTokenLifecyclePort(state=state).issue_tokens(AuthnIdentity(principal_id=uuid4()))
        clock.instant += timedelta(days=40)
        await authn_session_purge_lifecycle_step().startup._tick(ctx)  # type: ignore[attr-defined]

    assert documents.await_count == 1
    assert log.exception.call_count == 0, "a lockable store starts locked; that is no failure"
    assert state.identity["authn"]["main"]["sessions"] == {}


@pytest.mark.parametrize("retention", [timedelta(0), timedelta(seconds=-1)], ids=["zero", "neg"])
def test_it_refuses_a_retention_that_would_end_reuse_detection_at_expiry(
    retention: timedelta,
) -> None:
    with pytest.raises(CoreException) as caught:
        authn_session_purge_lifecycle_step(retention=retention)

    assert caught.value.kind is ExceptionKind.CONFIGURATION


async def test_it_purges_sessions_past_their_retention_on_an_interval_and_stops() -> None:
    ctx = context_from_deps(MockDepsModule()())
    cmd = ctx.doc.command(session_spec)
    now = utcnow()

    for expires_at in (
        now - timedelta(days=31),
        now - timedelta(days=31),
        now - timedelta(days=29),
    ):
        await cmd.create(
            CreateSessionCmd(
                principal_id=uuid4(), refresh_digest=uuid4().hex, expires_at=expires_at
            )
        )

    step = authn_session_purge_lifecycle_step(
        interval=timedelta(milliseconds=10), jitter=0.0, limit=1, max_batches_per_tick=1
    )

    assert step.startup.loop_name == "authn_session_purge"  # type: ignore[attr-defined]
    assert step.startup.retention == timedelta(days=30)  # type: ignore[attr-defined]

    await step.startup(ctx)

    try:
        for _ in range(500):
            if await ctx.doc.query(session_spec).count() == 1:
                break

            await asyncio.sleep(0.01)

    finally:
        await step.shutdown(ctx)

    (kept,) = (await ctx.doc.query(session_spec).find_many()).hits

    assert kept.expires_at == now - timedelta(days=29)
