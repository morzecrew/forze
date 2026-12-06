"""The recovery-codes adapter over mock documents: single use, replacement, the comparison."""

from __future__ import annotations

import hmac
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from forze.application.contracts.authn import AuthnEventKind, AuthnIdentity
from forze.base.exceptions import CoreException
from forze.testing import context_from_deps
from forze_identity.authn.services import _hmac_token as hmac_token_module
from forze_identity.authn.application.specs import recovery_code_set_spec
from forze_mock import MockDepsModule
from tests.support.second_factor_conformance import recovery_adapter

pytestmark = pytest.mark.unit

# ----------------------- #


async def _refused(call: Any) -> None:
    with pytest.raises(CoreException) as caught:
        await call

    assert caught.value.code == "invalid_credentials"


async def test_ten_codes_each_work_once_and_remaining_counts_down() -> None:
    ctx, principal = context_from_deps(MockDepsModule()()), uuid4()
    adapter = recovery_adapter(ctx)
    me = AuthnIdentity(principal_id=principal)
    codes = await adapter.generate(me)

    assert len(codes) == 10
    assert await adapter.remaining(me) == 10

    for left, code in zip(range(9, -1, -1), codes, strict=True):
        await adapter.consume(principal, code.lower())

        assert await adapter.remaining(me) == left
        await _refused(adapter.consume(principal, code))

    stored = await ctx.doc.query(recovery_code_set_spec).find(
        filters={"$values": {"principal_id": principal}}
    )
    assert stored is not None
    assert not any(
        code.replace("-", "") in entry.digest for code in codes for entry in stored.codes
    )


async def test_a_new_set_replaces_the_old_one_at_once() -> None:
    ctx, principal = context_from_deps(MockDepsModule()()), uuid4()
    adapter = recovery_adapter(ctx)
    me = AuthnIdentity(principal_id=principal)
    old = await adapter.generate(me)
    await adapter.consume(principal, old[0])
    new = await adapter.generate(me)

    assert await adapter.remaining(me) == 10
    await _refused(adapter.consume(principal, old[1]))
    await adapter.consume(principal, new[0])
    assert await ctx.doc.query(recovery_code_set_spec).count() == 1


async def test_a_wrong_malformed_or_foreign_code_is_refused() -> None:
    ctx, principal = context_from_deps(MockDepsModule()()), uuid4()
    adapter = recovery_adapter(ctx)
    codes = await adapter.generate(AuthnIdentity(principal_id=principal))
    others = await adapter.generate(AuthnIdentity(principal_id=uuid4()))

    await _refused(adapter.consume(principal, "00000-00000"))
    await _refused(adapter.consume(principal, "not a code"))
    await _refused(adapter.consume(principal, others[0]))
    await _refused(adapter.consume(uuid4(), codes[0]))
    assert await adapter.remaining(AuthnIdentity(principal_id=uuid4())) == 0


async def test_the_comparison_visits_every_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    ctx, principal = context_from_deps(MockDepsModule()()), uuid4()
    adapter = recovery_adapter(ctx)
    codes = await adapter.generate(AuthnIdentity(principal_id=principal))
    compare = hmac.compare_digest
    calls: list[int] = []

    def spy(a: str, b: str) -> bool:
        calls.append(1)
        return compare(a, b)

    monkeypatch.setattr(hmac_token_module.hmac, "compare_digest", spy)
    # The first code: an early exit would stop after one comparison.
    await adapter.consume(principal, codes[0])

    assert len(calls) == 10


async def test_using_a_code_emits_an_event_with_what_is_left() -> None:
    ctx, principal = context_from_deps(MockDepsModule()()), uuid4()
    events = AsyncMock()
    adapter = recovery_adapter(ctx, events=events)
    codes = await adapter.generate(AuthnIdentity(principal_id=principal))
    await adapter.consume(principal, codes[3])

    events.emit.assert_awaited_with(
        AuthnEventKind.RECOVERY_CODE_USED, principal_id=principal, details={"remaining": "9"}
    )


async def test_generating_codes_emits_an_event_with_their_count() -> None:
    ctx, principal = context_from_deps(MockDepsModule()()), uuid4()
    events = AsyncMock()

    await recovery_adapter(ctx, events=events).generate(AuthnIdentity(principal_id=principal))

    events.emit.assert_awaited_once_with(
        AuthnEventKind.RECOVERY_CODES_GENERATED, principal_id=principal, details={"count": "10"}
    )
