"""A refresh token refreshes only under the audience it was issued for.

Two token lifecycles, one per access-token audience, can share one session store. A refresh
token issued under one audience finds no session under the other: refused as an invalid refresh
token, and nothing revoked, since a token presented at the wrong lifecycle is not reuse. A
session stored before refresh digests were bound to the audience still refreshes once, into a
bound successor.
"""

from __future__ import annotations

import base64
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnIdentity,
    IssuedTokens,
    RefreshTokenCredentials,
    RefreshTokenReuseError,
)
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_identity.authn.adapters.token_lifecycle import TokenLifecycleAdapter
from forze_identity.authn.application.specs import session_spec
from forze_identity.authn.domain.models.session import CreateSessionCmd, ReadSession, Session
from forze_identity.authn.services import (
    AccessTokenConfig,
    AccessTokenService,
    Hs256Signer,
    RefreshTokenConfig,
    RefreshTokenService,
)
from forze_mock import MockState
from forze_mock.adapters.document import MockDocumentAdapter
from forze_mock.adapters.identity.authn import MockTokenLifecyclePort

pytestmark = pytest.mark.unit

_SIGNING = bytes(range(32))
_PEPPER_MATERIAL = bytes(range(32, 64))


def _store() -> MockDocumentAdapter[Any, Any, Any, Any]:
    return MockDocumentAdapter(
        spec=session_spec,
        state=MockState(),
        namespace="sessions",
        read_model=ReadSession,
        domain_model=Session,
    )


def _lifecycle(
    sessions: MockDocumentAdapter[Any, Any, Any, Any],
    audience: str | None,
) -> TokenLifecycleAdapter:
    config = AccessTokenConfig() if audience is None else AccessTokenConfig(audience=audience)
    eligibility = MagicMock()
    eligibility.require_authentication_allowed = AsyncMock()

    return TokenLifecycleAdapter(
        access_svc=AccessTokenService(signer=Hs256Signer(secret=_SIGNING), config=config),
        refresh_svc=RefreshTokenService(pepper=_PEPPER_MATERIAL, config=RefreshTokenConfig()),
        session_qry=sessions,
        session_cmd=sessions,
        eligibility=eligibility,
    )


def _refresh(issued: IssuedTokens) -> RefreshTokenCredentials:
    assert issued.refresh is not None

    return issued.refresh.token


async def _live(sessions: MockDocumentAdapter[Any, Any, Any, Any]) -> int:
    page = await sessions.find_many()

    return sum(1 for s in page.hits if s.revoked_at is None and s.rotated_at is None)


async def _refused(lifecycle: Any, token: RefreshTokenCredentials) -> None:
    """*token* is refused as the plain invalid-refresh-token error, not as reuse."""

    with pytest.raises(CoreException) as caught:
        await lifecycle.refresh_tokens(token)

    assert type(caught.value) is CoreException
    assert caught.value.summary == "Invalid refresh token"


async def _aud(lifecycle: TokenLifecycleAdapter, issued: IssuedTokens) -> str:
    claims = await lifecycle.access_svc.verify_token(issued.access.token.token)

    return claims["aud"]


# ----------------------- #


async def test_a_refresh_token_does_not_refresh_under_another_audience() -> None:
    sessions = _store()
    api, admin = _lifecycle(sessions, "api"), _lifecycle(sessions, "admin")
    token = _refresh(await api.issue_tokens(AuthnIdentity(principal_id=uuid4())))

    await _refused(admin, token)

    # Nothing was revoked: the token still refreshes where it was issued.
    assert await _live(sessions) == 1
    rotated = await api.refresh_tokens(token)
    assert await _aud(api, rotated) == "api"


async def test_a_rotated_token_at_another_audience_is_not_reuse() -> None:
    sessions = _store()
    api, admin = _lifecycle(sessions, "api"), _lifecycle(sessions, "admin")
    old = _refresh(await api.issue_tokens(AuthnIdentity(principal_id=uuid4())))
    successor = _refresh(await api.refresh_tokens(old))

    await _refused(admin, old)

    assert await _live(sessions) == 1
    assert (await api.refresh_tokens(successor)).refresh is not None


async def test_logout_by_refresh_token_acts_only_under_its_audience() -> None:
    sessions = _store()
    api, admin = _lifecycle(sessions, "api"), _lifecycle(sessions, "admin")
    token = _refresh(await api.issue_tokens(AuthnIdentity(principal_id=uuid4())))

    await admin.revoke_tokens_by_refresh_token(token)
    assert await _live(sessions) == 1

    await api.revoke_tokens_by_refresh_token(token)
    assert await _live(sessions) == 0


async def test_default_audiences_on_both_lifecycles_share_sessions() -> None:
    sessions = _store()
    one, other = _lifecycle(sessions, None), _lifecycle(sessions, None)
    token = _refresh(await one.issue_tokens(AuthnIdentity(principal_id=uuid4())))

    assert (await other.refresh_tokens(token)).refresh is not None


async def _legacy_session(
    lifecycle: TokenLifecycleAdapter,
    sessions: MockDocumentAdapter[Any, Any, Any, Any],
) -> RefreshTokenCredentials:
    """A live session stored under the unbound digest, as before the binding."""

    token = lifecycle.refresh_svc.generate_token()
    await sessions.create(
        CreateSessionCmd(
            principal_id=uuid4(),
            refresh_digest=lifecycle.refresh_svc.calculate_token_digest(token),
            expires_at=utcnow() + lifecycle.refresh_expires_in,
        )
    )

    return RefreshTokenCredentials(token=token)


async def test_a_legacy_session_refreshes_once_into_a_bound_one() -> None:
    sessions = _store()
    api, admin = _lifecycle(sessions, "api"), _lifecycle(sessions, "admin")
    legacy = await _legacy_session(api, sessions)

    rotated = await api.refresh_tokens(legacy)
    successor = _refresh(rotated)
    assert await _aud(api, rotated) == "api"

    stored = await sessions.find(
        filters={
            "$values": {
                "refresh_digest": api.refresh_svc.calculate_bound_token_digest(
                    successor.token, "api"
                )
            }
        }
    )
    assert stored is not None and stored.rotated_at is None

    # The successor is bound: refused under the other audience, nothing revoked.
    await _refused(admin, successor)
    assert await _live(sessions) == 1
    assert (await api.refresh_tokens(successor)).refresh is not None


@pytest.mark.parametrize("replayed_under", ["api", "admin"])
async def test_a_rotated_legacy_token_replayed_is_reuse_under_any_audience(
    replayed_under: str,
) -> None:
    # A legacy row's digest cannot be rebound, so its replay is reuse wherever it lands: the
    # same family revocation its holder could cause under its own audience, and nothing minted.
    sessions = _store()
    lifecycles = {"api": _lifecycle(sessions, "api"), "admin": _lifecycle(sessions, "admin")}
    legacy = await _legacy_session(lifecycles["api"], sessions)
    _refresh(await lifecycles["api"].refresh_tokens(legacy))

    with pytest.raises(RefreshTokenReuseError):
        await lifecycles[replayed_under].refresh_tokens(legacy)

    assert await _live(sessions) == 0


async def test_logout_by_a_legacy_refresh_token_still_works() -> None:
    sessions = _store()
    api = _lifecycle(sessions, "api")
    legacy = await _legacy_session(api, sessions)

    await api.revoke_tokens_by_refresh_token(legacy)

    assert await _live(sessions) == 0


async def test_a_token_carrying_a_context_is_bound_to_its_audience() -> None:
    sessions = _store()
    api, admin = _lifecycle(sessions, "api"), _lifecycle(sessions, "admin")
    login = AuthnContext(amr=frozenset({"pwd"}), auth_time=utcnow())
    token = _refresh(await api.issue_tokens(AuthnIdentity(principal_id=uuid4(), context=login)))
    random, segment = token.token.split(".")

    await _refused(admin, token)

    for tampered in (random, f"{random}.{segment}AAAA", f"{token.token}."):
        await _refused(api, RefreshTokenCredentials(token=tampered))

    rotated = _refresh(await api.refresh_tokens(token))

    assert "." in rotated.token
    assert await _live(sessions) == 1


async def test_a_reissued_token_is_bound_to_its_audience() -> None:
    sessions = _store()
    api, admin = _lifecycle(sessions, "api"), _lifecycle(sessions, "admin")
    principal = uuid4()
    issued = await api.issue_tokens(AuthnIdentity(principal_id=principal))
    sid = (await api.access_svc.verify_token(issued.access.token.token))["sid"]
    recheck = AuthnContext(amr=frozenset({"pwd"}), auth_time=utcnow(), session_id=sid)

    reissued = _refresh(
        await api.reissue_tokens(AuthnIdentity(principal_id=principal, context=recheck))
    )

    await _refused(admin, reissued)
    assert await _live(sessions) == 1
    assert (await api.refresh_tokens(reissued)).refresh is not None


async def test_a_token_crafted_from_a_bound_digest_input_finds_nothing() -> None:
    # The unbound lookup digests whatever bytes a token decodes to. A token whose bytes are
    # another token's bound digest input must not reach that token's session through it.
    sessions = _store()
    api, admin = _lifecycle(sessions, "api"), _lifecycle(sessions, "admin")
    token = _refresh(await api.issue_tokens(AuthnIdentity(principal_id=uuid4())))
    unbound = bytes.fromhex(api.refresh_svc.calculate_token_digest(token.token))
    framed = b"\x01" + len(b"api").to_bytes(4, "big") + b"api" + unbound

    for forged in (framed, RefreshTokenService.AUDIENCE_BOUND_LABEL + framed):
        crafted = base64.urlsafe_b64encode(forged).rstrip(b"=").decode("ascii")

        await _refused(admin, RefreshTokenCredentials(token=crafted))

    assert await _live(sessions) == 1


# ....................... #
# Digests


_FIXED = b"0123456789abcdef0123456789abcdef"
_TOKEN_43 = base64.urlsafe_b64encode(bytes(range(32))).rstrip(b"=").decode("ascii")


def test_bound_digest_fixed_vectors_and_unchanged_legacy_digest() -> None:
    svc = RefreshTokenService(pepper=_FIXED)

    # The unbound digest is byte for byte what it was: live sessions are stored under it.
    assert (
        svc.calculate_token_digest(_TOKEN_43)
        == "da7164a2bac13505f97e4d5e630fa9e59f47e8ea74fb7b30c59a1ec4cb355363"
    )
    assert (
        svc.calculate_bound_token_digest(_TOKEN_43, "api")
        == "8a276187ba3bf9fc619d518cf1eca6534533b4d06703eaa26653db2de0c7961a"
    )
    assert (
        svc.calculate_bound_token_digest(_TOKEN_43, None)
        == "d2aac58196411c2a19f9e1d255b7e09defd5b49f2b9bde4a47bcb276b976e7bf"
    )
    assert (
        svc.calculate_bound_token_digest(_TOKEN_43, "")
        == "a623790ee457a0720bd50e9188ebd5e98ef4d93403895b69cb724ee76548336d"
    )


def test_bound_digests_differ_by_audience_and_from_the_legacy_digest() -> None:
    svc = RefreshTokenService(pepper=_FIXED)
    digests = {
        svc.calculate_token_digest(_TOKEN_43),
        *(
            svc.calculate_bound_token_digest(_TOKEN_43, audience)
            for audience in (None, "", "api", "admin", "ap", "i")
        ),
    }

    assert len(digests) == 7


# ....................... #
# Mock parity


def _mock_pair() -> tuple[MockTokenLifecyclePort, MockTokenLifecyclePort]:
    state = MockState()

    return (
        MockTokenLifecyclePort(state=state, audience="api"),
        MockTokenLifecyclePort(state=state, audience="admin"),
    )


async def test_the_mock_refuses_another_audience_and_revokes_nothing() -> None:
    api, admin = _mock_pair()
    old = _refresh(await api.issue_tokens(AuthnIdentity(principal_id=uuid4())))

    await _refused(admin, old)
    successor = _refresh(await api.refresh_tokens(old))

    # A rotated token presented to the other audience is not reuse either.
    await _refused(admin, old)

    await admin.revoke_tokens_by_refresh_token(successor)
    assert (await api.refresh_tokens(successor)).refresh is not None


async def test_the_mock_refreshes_a_legacy_session_once_into_a_bound_one() -> None:
    api, admin = _mock_pair()
    legacy = _refresh(await api.issue_tokens(AuthnIdentity(principal_id=uuid4())))

    with api.state.lock:
        for session in api.state.identity["authn"]["main"]["sessions"].values():
            session.pop("audience")

    successor = _refresh(await admin.refresh_tokens(legacy))

    await _refused(api, successor)
    assert (await admin.refresh_tokens(successor)).refresh is not None
