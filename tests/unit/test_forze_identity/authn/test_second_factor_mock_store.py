"""The second-factor scenarios over the mock document store, as Postgres and Mongo run them."""

from __future__ import annotations

import hmac
from datetime import timedelta
from uuid import uuid4

import pytest

from forze.application.execution import ExecutionContext
from forze.testing import context_from_deps
from forze_identity.authn.services import _hmac_token
from forze_mock import MockDepsModule
from tests.support.second_factor_conformance import (
    challenge_store,
    run_challenge_store_scenario,
    run_recovery_concurrency_scenario,
    run_totp_concurrency_scenario,
)

pytestmark = pytest.mark.unit

# ----------------------- #


def _context() -> ExecutionContext:
    return context_from_deps(MockDepsModule()())


async def test_the_challenge_store() -> None:
    await run_challenge_store_scenario(_context())


async def test_one_totp_code_verified_twice_at_once_passes_once() -> None:
    await run_totp_concurrency_scenario(_context())


async def test_recovery_codes_under_concurrency() -> None:
    await run_recovery_concurrency_scenario(_context())


async def test_a_found_challenge_is_compared_in_constant_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The digest lookup already matched; the comparison is the defence a lookup that matched
    # loosely (a collation, a prefix index) would otherwise lack.
    store = challenge_store(_context())
    token, row = await store.issue("totp_enrolment", principal_id=uuid4(), ttl=timedelta(minutes=1))
    seen: list[tuple[bytes, bytes]] = []
    compare = hmac.compare_digest

    def spy(a: bytes, b: bytes) -> bool:
        seen.append((a, b))
        return compare(a, b)

    monkeypatch.setattr(_hmac_token.hmac, "compare_digest", spy)

    assert await store.find_live("totp_enrolment", token) is not None
    assert seen == [(row.token_digest.encode(), row.token_digest.encode())]
