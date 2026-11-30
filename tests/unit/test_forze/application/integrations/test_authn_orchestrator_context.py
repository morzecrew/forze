"""The orchestrator copies the verifier's authentication context onto the identity it resolves.

Only a factor check sets one: a password login stamps ``pwd`` and the time it passed, unless its
verifier set a context of its own. A token carries whatever its verifier read, and an API key
carries none.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    ApiKeyCredentials,
    AuthnContext,
    AuthnIdentity,
    PasswordCredentials,
    VerifiedAssertion,
)
from forze.application.integrations.authn import AuthnOrchestrator
from forze.base.primitives import FrozenTimeSource, bind_time_source

pytestmark = pytest.mark.unit

# ----------------------- #

_USER = uuid4()
_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_CARRIED = AuthnContext(
    amr=frozenset({"pwd", "otp", "mfa"}),
    auth_time=datetime(2026, 6, 1, 11, 0, tzinfo=UTC),
    session_id="s-1",
)


class _Resolver:
    async def resolve(self, assertion: VerifiedAssertion) -> AuthnIdentity:
        return AuthnIdentity(principal_id=UUID(assertion.subject))


class _Eligibility:
    async def require_authentication_allowed(self, principal_id: UUID) -> None:
        _ = principal_id


class _Verifier:
    """One verifier for every family, emitting *context* on its assertion."""

    def __init__(self, context: AuthnContext | None) -> None:
        self._context = context

    def _assertion(self) -> VerifiedAssertion:
        return VerifiedAssertion(issuer="test", subject=str(_USER), context=self._context)

    async def verify_password(self, credentials: PasswordCredentials) -> VerifiedAssertion:
        return self._assertion()

    async def verify_token(self, credentials: AccessTokenCredentials) -> VerifiedAssertion:
        return self._assertion()

    async def verify_api_key(self, credentials: ApiKeyCredentials) -> VerifiedAssertion:
        return self._assertion()


def _orchestrator(context: AuthnContext | None) -> AuthnOrchestrator:
    verifier = _Verifier(context)

    return AuthnOrchestrator(
        resolver=_Resolver(),
        eligibility=_Eligibility(),
        enabled_methods=frozenset({"password", "token", "api_key"}),
        password_verifier=verifier,
        token_verifier=verifier,
        api_key_verifier=verifier,
    )


# ....................... #


async def test_a_password_login_records_pwd_and_when_it_passed() -> None:
    with bind_time_source(FrozenTimeSource(_NOW)):
        result = await _orchestrator(None).authenticate_with_password(
            PasswordCredentials(login="alice", password="pw")
        )

    assert result.identity.context == AuthnContext(amr=frozenset({"pwd"}), auth_time=_NOW)


async def test_a_password_verifier_that_sets_a_context_keeps_it() -> None:
    result = await _orchestrator(_CARRIED).authenticate_with_password(
        PasswordCredentials(login="alice", password="pw")
    )

    assert result.identity.context == _CARRIED


async def test_a_token_carries_what_its_verifier_read() -> None:
    result = await _orchestrator(_CARRIED).authenticate_with_token(
        AccessTokenCredentials(token="t")
    )

    assert result.identity.context == _CARRIED


async def test_a_token_whose_verifier_read_nothing_carries_no_context() -> None:
    result = await _orchestrator(None).authenticate_with_token(AccessTokenCredentials(token="t"))

    assert result.identity.context is None


async def test_an_api_key_carries_no_context_whatever_its_verifier_says() -> None:
    result = await _orchestrator(_CARRIED).authenticate_with_api_key(ApiKeyCredentials(key="k"))

    assert result.identity.context is None


async def test_the_password_time_is_when_the_password_passed_not_after_resolution() -> None:
    clock = FrozenTimeSource(_NOW)

    class _SlowResolver(_Resolver):
        async def resolve(self, assertion: VerifiedAssertion) -> AuthnIdentity:
            clock.instant += timedelta(seconds=30)  # a slow principal lookup
            return await super().resolve(assertion)

    orchestrator = attrs.evolve(_orchestrator(None), resolver=_SlowResolver())

    with bind_time_source(clock):
        result = await orchestrator.authenticate_with_password(
            PasswordCredentials(login="alice", password="pw")
        )

    assert result.identity.context is not None
    assert result.identity.context.auth_time == _NOW
