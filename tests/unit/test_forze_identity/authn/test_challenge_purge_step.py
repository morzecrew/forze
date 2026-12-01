"""The lifecycle step that purges expired challenges."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from forze.base.exceptions import CoreException, exc
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze.testing import context_from_deps
from forze_identity.authn.adapters.challenge_store import purge_expired_challenges
from forze_identity.authn.application.specs import challenge_spec
from forze_identity.authn.execution import authn_challenge_purge_lifecycle_step
from forze_mock import MockDepsModule
from tests.support.second_factor_conformance import challenge_store

pytestmark = pytest.mark.unit

# ----------------------- #


async def test_it_purges_expired_challenges_on_an_interval_and_stops() -> None:
    ctx = context_from_deps(MockDepsModule()())
    store = challenge_store(ctx)

    with bind_time_source(FrozenTimeSource(instant=datetime(2020, 1, 1, tzinfo=UTC))):
        for _ in range(5):
            await store.issue("totp_enrolment", principal_id=uuid4(), ttl=timedelta(minutes=1))

    live, _ = await store.issue("totp_enrolment", principal_id=uuid4(), ttl=timedelta(hours=1))
    step = authn_challenge_purge_lifecycle_step(
        interval=timedelta(milliseconds=10), jitter=0.0, limit=2, max_batches_per_tick=1
    )

    await step.startup(ctx)

    try:
        for _ in range(500):
            if await ctx.doc.query(challenge_spec).count() == 1:
                break

            await asyncio.sleep(0.01)

    finally:
        await step.shutdown(ctx)

    assert await ctx.doc.query(challenge_spec).count() == 1
    assert await store.find_live("totp_enrolment", live) is not None


@pytest.mark.parametrize(
    "kwargs",
    [
        {"interval": timedelta(0)},
        {"jitter": 1.0},
        {"limit": 0},
        {"max_batches_per_tick": 0},
    ],
)
def test_it_refuses_values_outside_their_ranges(kwargs: dict[str, object]) -> None:
    with pytest.raises(CoreException):
        authn_challenge_purge_lifecycle_step(**kwargs)  # type: ignore[arg-type]


async def test_a_purge_that_finds_its_rows_taken_ends_its_tick() -> None:
    # Another replica deleted some of the selected rows first: the delete refuses them all.
    expired = MagicMock(hits=[MagicMock(id=uuid4())])
    qry = MagicMock(find_many=AsyncMock(return_value=expired))
    cmd = MagicMock(kill_many=AsyncMock(side_effect=exc.not_found("Some records not found")))

    assert await purge_expired_challenges(qry, cmd, limit=10) == 0

    cmd.kill_many.side_effect = exc.internal("store down")

    with pytest.raises(CoreException):
        await purge_expired_challenges(qry, cmd, limit=10)
