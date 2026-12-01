"""``MockTokenLifecyclePort.reissue_tokens`` rotates a session as the real lifecycle does.

The session the context names becomes a rotated tombstone, its access token stops verifying
and its refresh token is answered as after a refresh. A session it cannot rotate, a delegated
identity, or one with no session id is refused with the real lifecycle's codes. A token minted
without a context reads as a session-only context, which issuing writes as none.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnIdentity,
    IssuedTokens,
    RefreshTokenCredentials,
    RefreshTokenReuseError,
)
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_mock import MockState
from forze_mock.adapters.identity import MockTokenLifecyclePort, MockTokenVerifierPort

pytestmark = pytest.mark.unit

# ----------------------- #

_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_LOGIN = AuthnContext(amr=frozenset({"pwd"}), auth_time=_T0)


class _Stack:
    def __init__(self, *, grace: timedelta = timedelta(0)) -> None:
        state = MockState()
        self.state = state
        self.clock = FrozenTimeSource(_T0)
        self.lifecycle = MockTokenLifecyclePort(state=state, refresh_reuse_grace=grace)
        self.verifier = MockTokenVerifierPort(state=state)
        self.principal = uuid4()

    async def issue(self, context: AuthnContext | None = _LOGIN) -> IssuedTokens:
        with bind_time_source(self.clock):
            return await self.lifecycle.issue_tokens(
                AuthnIdentity(principal_id=self.principal, context=context)
            )

    async def bound(self, issued: IssuedTokens) -> AuthnIdentity:
        with bind_time_source(self.clock):
            assertion = await self.verifier.verify_token(issued.access.token)

        return AuthnIdentity(principal_id=self.principal, context=assertion.context)

    async def reissue(self, identity: AuthnIdentity) -> IssuedTokens:
        session_id = identity.context.session_id if identity.context is not None else None
        rechecked = attrs.evolve(
            identity,
            context=AuthnContext(
                amr=frozenset({"pwd"}), auth_time=self.clock.instant, session_id=session_id
            ),
        )

        with bind_time_source(self.clock):
            return await self.lifecycle.reissue_tokens(rechecked)

    async def rotate(self, issued: IssuedTokens) -> IssuedTokens:
        if issued.refresh is None:
            raise AssertionError("no refresh token")

        with bind_time_source(self.clock):
            return await self.lifecycle.refresh_tokens(
                RefreshTokenCredentials(token=issued.refresh.token.token)
            )


# ....................... #


async def test_reissue_rotates_the_session_with_the_new_context() -> None:
    stack = _Stack()
    issued = await stack.issue()
    old = await stack.bound(issued)

    stack.clock.instant += timedelta(hours=1)
    reissued = await stack.reissue(old)
    fresh = await stack.bound(reissued)

    assert fresh.context is not None and old.context is not None
    assert fresh.context.amr == frozenset({"pwd"})
    assert fresh.context.auth_time == _T0 + timedelta(hours=1)
    assert fresh.context.session_id != old.context.session_id

    with pytest.raises(CoreException) as refused:
        await stack.bound(issued)

    assert refused.value.kind.value == "authentication"


async def test_the_old_refresh_token_answers_as_after_a_refresh() -> None:
    stack = _Stack(grace=timedelta(seconds=10))
    issued = await stack.issue()
    reissued = await stack.reissue(await stack.bound(issued))

    with pytest.raises(CoreException) as superseded:
        await stack.rotate(issued)

    assert superseded.value.code == "refresh_superseded"

    stack.clock.instant += timedelta(seconds=11)

    with pytest.raises(RefreshTokenReuseError):
        await stack.rotate(issued)

    with pytest.raises(CoreException):
        await stack.rotate(reissued)


async def _revoked(stack: _Stack, issued: IssuedTokens) -> AuthnIdentity:
    identity = await stack.bound(issued)

    with bind_time_source(stack.clock):
        await stack.lifecycle.revoke_tokens(identity)

    return identity


async def _rotated(stack: _Stack, issued: IssuedTokens) -> AuthnIdentity:
    identity = await stack.bound(issued)
    await stack.rotate(issued)

    return identity


async def _expired(stack: _Stack, issued: IssuedTokens) -> AuthnIdentity:
    identity = await stack.bound(issued)
    stack.clock.instant += timedelta(days=60)

    return identity


async def _foreign(stack: _Stack, issued: IssuedTokens) -> AuthnIdentity:
    return attrs.evolve(await stack.bound(issued), principal_id=uuid4())


async def _missing(stack: _Stack, issued: IssuedTokens) -> AuthnIdentity:
    identity = await stack.bound(issued)

    return attrs.evolve(identity, context=AuthnContext(session_id=uuid4().hex))


@pytest.mark.parametrize("spoil", [_revoked, _rotated, _expired, _foreign, _missing])
async def test_reissue_refuses_a_session_it_cannot_rotate(spoil: Any) -> None:
    stack = _Stack()
    identity = await spoil(stack, await stack.issue())

    with pytest.raises(CoreException) as refused:
        await stack.reissue(identity)

    assert refused.value.code == "session_revoked"


async def test_reissue_refuses_a_delegated_identity() -> None:
    stack = _Stack()
    identity = attrs.evolve(
        await stack.bound(await stack.issue()), actor=AuthnIdentity(principal_id=uuid4())
    )

    with pytest.raises(CoreException) as refused:
        await stack.reissue(identity)

    assert refused.value.code == "delegate_denied"


async def test_reissue_without_a_session_id_is_unavailable() -> None:
    stack = _Stack()

    with pytest.raises(CoreException) as refused:
        await stack.reissue(AuthnIdentity(principal_id=stack.principal))

    assert refused.value.code == "reauthentication_unavailable"


async def test_a_token_without_a_context_reads_as_a_session_only_one() -> None:
    stack = _Stack()
    issued = await stack.issue(None)
    identity = await stack.bound(issued)

    assert identity.context is not None
    assert identity.context.amr == frozenset()
    assert identity.context.auth_time is None
    assert identity.context.session_id is not None

    # Issuing from it writes no context: the new session reads as session-only again.
    again = await stack.bound(await stack.issue(identity.context))
    assert again.context is not None
    assert again.context.amr == frozenset()
    assert again.context.session_id != identity.context.session_id


class _ReissueOnCheck:
    """An eligibility gate that reissues a session once, while a refresh awaits it."""

    def __init__(self, stack: _Stack, *, then_wait: timedelta = timedelta(0)) -> None:
        self.stack = stack
        self.identity: AuthnIdentity | None = None
        self.then_wait = then_wait

    async def require_authentication_allowed(
        self, principal_id: UUID, *, for_update: bool = False
    ) -> None:
        identity, self.identity = self.identity, None

        if identity is not None:
            await self.stack.reissue(identity)
            self.stack.clock.instant += self.then_wait


@pytest.mark.parametrize(
    ("grace", "then_wait", "code"),
    [
        (timedelta(0), timedelta(0), "revision_mismatch"),
        (timedelta(seconds=10), timedelta(0), "refresh_superseded"),
        # The gate outlasted the grace: judged at the write, it is no longer an overlap.
        (timedelta(seconds=10), timedelta(seconds=11), "revision_mismatch"),
    ],
)
async def test_a_refresh_refuses_a_session_rotated_while_it_awaited_eligibility(
    grace: timedelta, then_wait: timedelta, code: str
) -> None:
    """The refresh read the session live, then a reissue rotated it: the refresh mints
    nothing, as the real adapter's rotation write finds the session changed."""

    stack = _Stack(grace=grace)
    gate = _ReissueOnCheck(stack, then_wait=then_wait)
    stack.lifecycle = attrs.evolve(stack.lifecycle, eligibility=gate)
    issued = await stack.issue()
    gate.identity = await stack.bound(issued)

    with pytest.raises(CoreException) as refused:
        await stack.rotate(issued)

    assert refused.value.code == code
    assert gate.identity is None
    # The original, now rotated, and the reissue's successor: no second successor.
    assert len(stack.state.identity["authn"]["main"]["sessions"]) == 2
