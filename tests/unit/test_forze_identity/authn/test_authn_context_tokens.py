"""The authentication context in first-party tokens.

An access token carries ``amr`` and ``auth_time``, and the JWT verifier reads them back. A refresh
token carries them in a second segment its digest covers: a refresh copies them, never raises
``amr`` nor moves ``auth_time``, and an altered, stripped or appended segment misses the session
row. A refresh token minted before the segment existed refreshes into tokens with no context.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import jwt
import pytest

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnContext,
    AuthnIdentity,
    IssuedTokens,
    RefreshTokenCredentials,
    VerifiedAssertion,
)
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_identity.authn import ForzeJwtTokenVerifier
from forze_identity.authn.adapters.token_lifecycle import TokenLifecycleAdapter
from forze_identity.authn.application.specs import session_spec
from forze_identity.authn.domain.models.session import CreateSessionCmd, ReadSession, Session
from forze_identity.authn.services import (
    AccessTokenService,
    Hs256Signer,
    RefreshTokenConfig,
    RefreshTokenService,
    refresh_token,
)
from forze_mock import MockState
from forze_mock.adapters.document import MockDocumentAdapter

pytestmark = pytest.mark.unit

# ----------------------- #

_SECRET = b"k" * 32
_PEPPER = b"p" * 32
_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_LOGIN = AuthnContext(amr=frozenset({"pwd"}), auth_time=_T0 + timedelta(microseconds=500))


class _Stack:
    def __init__(self, *, grace: timedelta = timedelta(0)) -> None:
        self.clock = FrozenTimeSource(_T0)
        self.sessions: MockDocumentAdapter[Any, Any, Any, Any] = MockDocumentAdapter(
            spec=session_spec,
            state=MockState(),
            namespace="sessions",
            read_model=ReadSession,
            domain_model=Session,
        )
        eligibility = MagicMock()
        eligibility.require_authentication_allowed = AsyncMock()
        self.access = AccessTokenService(signer=Hs256Signer(secret=_SECRET))
        self.refresh = RefreshTokenService(
            pepper=_PEPPER, config=RefreshTokenConfig(reuse_grace=grace)
        )
        self.lifecycle = TokenLifecycleAdapter(
            access_svc=self.access,
            refresh_svc=self.refresh,
            session_qry=self.sessions,
            session_cmd=self.sessions,
            eligibility=eligibility,
        )
        self.verifier = ForzeJwtTokenVerifier(access_svc=self.access, session_qry=self.sessions)

    def advance(self, delta: timedelta) -> None:
        self.clock.instant += delta

    async def issue(self, context: AuthnContext | None) -> IssuedTokens:
        with bind_time_source(self.clock):
            return await self.lifecycle.issue_tokens(
                AuthnIdentity(principal_id=uuid4(), context=context)
            )

    async def rotate(self, token: str) -> IssuedTokens:
        with bind_time_source(self.clock):
            return await self.lifecycle.refresh_tokens(RefreshTokenCredentials(token=token))

    async def verify(self, issued: IssuedTokens) -> VerifiedAssertion:
        with bind_time_source(self.clock):
            return await self.verifier.verify_token(issued.access.token)


def _refresh(issued: IssuedTokens) -> str:
    if issued.refresh is None:
        raise AssertionError("no refresh token issued")

    return issued.refresh.token.token


def _claims(issued: IssuedTokens) -> dict[str, Any]:
    return jwt.decode(issued.access.token.token, options={"verify_signature": False})


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


# ....................... #


async def test_an_access_token_carries_amr_and_auth_time() -> None:
    stack = _Stack()
    issued = await stack.issue(
        AuthnContext(amr=frozenset({"pwd", "otp", "mfa"}), auth_time=_LOGIN.auth_time)
    )

    claims = _claims(issued)

    assert claims["amr"] == ["mfa", "otp", "pwd"]
    assert claims["auth_time"] == int(_T0.timestamp())


async def test_an_identity_without_a_context_issues_tokens_without_one() -> None:
    stack = _Stack()
    issued = await stack.issue(None)

    assert "amr" not in _claims(issued)
    assert "auth_time" not in _claims(issued)
    assert "." not in _refresh(issued)
    # The ``sid`` alone: a session to rotate, no check the guard accepts.
    assert (await stack.verify(issued)).context == AuthnContext(session_id=_claims(issued)["sid"])


async def test_the_verifier_reads_the_context_back_with_the_session() -> None:
    stack = _Stack()
    issued = await stack.issue(_LOGIN)

    context = (await stack.verify(issued)).context

    assert context == AuthnContext(
        amr=frozenset({"pwd"}),
        auth_time=_T0,
        session_id=_claims(issued)["sid"],
    )


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param({"amr": "pwd"}, id="amr-not-a-list"),
        pytest.param({"amr": ["pwd", 1]}, id="amr-not-strings"),
        pytest.param({"amr": [f"m{i}" for i in range(9)]}, id="amr-too-many"),
        pytest.param({"amr": ["x" * 33]}, id="amr-too-long"),
        pytest.param({"amr": [""]}, id="amr-empty-string"),
        pytest.param({"amr": ["pwd"], "auth_time": "1780315200"}, id="auth-time-a-string"),
        pytest.param({"amr": ["pwd"], "auth_time": 1780315200.5}, id="auth-time-a-float"),
        pytest.param({"amr": ["pwd"], "auth_time": True}, id="auth-time-a-bool"),
    ],
)
async def test_the_verifier_refuses_a_malformed_context(extra: dict[str, Any]) -> None:
    access = AccessTokenService(signer=Hs256Signer(secret=_SECRET))
    now = int(_T0.timestamp())
    token = jwt.encode(
        {"iss": "forze", "aud": "forze", "sub": str(uuid4()), "iat": now, "exp": now + 60} | extra,
        _SECRET,
        algorithm="HS256",
    )

    with bind_time_source(FrozenTimeSource(_T0)), pytest.raises(CoreException) as caught:
        await ForzeJwtTokenVerifier(access_svc=access).verify_token(
            AccessTokenCredentials(token=token)
        )

    assert caught.value.code == "invalid_access_token"


async def test_a_refresh_copies_the_context_and_never_moves_it() -> None:
    stack = _Stack()
    issued = await stack.issue(_LOGIN)

    stack.advance(timedelta(hours=1))
    first = await stack.rotate(_refresh(issued))
    stack.advance(timedelta(hours=1))
    second = await stack.rotate(_refresh(first))

    for rotated in (first, second):
        assert _claims(rotated)["amr"] == ["pwd"]
        assert _claims(rotated)["auth_time"] == int(_T0.timestamp())
        # The same context bytes ride the new refresh token.
        assert _refresh(rotated).split(".")[1] == _refresh(issued).split(".")[1]

    context = (await stack.verify(second)).context

    assert context is not None
    assert context.auth_time == _T0
    assert context.session_id == _claims(second)["sid"]


async def test_a_refresh_after_the_reuse_grace_path_keeps_the_context() -> None:
    stack = _Stack(grace=timedelta(seconds=10))
    issued = await stack.issue(_LOGIN)
    rotated = await stack.rotate(_refresh(issued))

    with pytest.raises(CoreException) as caught:
        await stack.rotate(_refresh(issued))

    assert caught.value.code == "refresh_superseded"

    again = await stack.rotate(_refresh(rotated))

    assert _claims(again)["amr"] == ["pwd"]
    assert _claims(again)["auth_time"] == int(_T0.timestamp())


def _altered(token: str) -> str:
    random, segment = token.split(".")
    payload = base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4))

    return f"{random}.{_b64(payload.replace(b'pwd', b'hwk'))}"


@pytest.mark.parametrize(
    "tamper",
    [
        pytest.param(_altered, id="altered"),
        pytest.param(lambda t: t.split(".")[0], id="stripped"),
        pytest.param(lambda t: t.split(".")[0] + ".", id="emptied"),
        pytest.param(lambda t: t + "AAAA", id="appended"),
        pytest.param(lambda t: t + ".", id="appended-dot"),
        pytest.param(lambda t: t + "=", id="appended-padding"),
        pytest.param(lambda t: t + "é", id="appended-non-ascii"),
        pytest.param(lambda t: t.replace(".", "=.", 1), id="random-part-respelled"),
    ],
)
async def test_a_tampered_context_segment_is_an_invalid_refresh_token(tamper: Any) -> None:
    stack = _Stack()
    issued = await stack.issue(_LOGIN)

    with pytest.raises(CoreException) as caught:
        await stack.rotate(tamper(_refresh(issued)))

    assert caught.value.summary == "Invalid refresh token"

    # The genuine token still refreshes: nothing was revoked by the refusals.
    await stack.rotate(_refresh(issued))


async def test_a_refresh_token_minted_before_the_segment_refreshes_without_a_context() -> None:
    stack = _Stack()
    raw = bytes(range(32))
    legacy = _b64(raw)

    with bind_time_source(stack.clock):
        await stack.sessions.create(
            CreateSessionCmd(
                principal_id=uuid4(),
                refresh_digest=hmac.new(_PEPPER, raw, hashlib.sha256).hexdigest(),
                expires_at=_T0 + timedelta(days=1),
            )
        )

    rotated = await stack.rotate(legacy)

    assert "amr" not in _claims(rotated)
    assert "auth_time" not in _claims(rotated)
    assert "." not in _refresh(rotated)
    assert (await stack.verify(rotated)).context == AuthnContext(session_id=_claims(rotated)["sid"])


def test_both_digest_formats_are_pinned() -> None:
    # Digests of live tokens are stored: a change to either format strands every session.
    svc = RefreshTokenService(pepper=_PEPPER)
    legacy = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
    segment = "eyJhbXIiOlsicHdkIl0sImF0IjoxNzgwMzE1MjAwfQ"

    # HMAC(pepper, random), unchanged since before the segment existed.
    assert svc.calculate_token_digest(legacy) == (
        "0b99bdb360aa3ea0eb75af809ba843ee74dca47ab6521499912f3fc60683b131"
    )
    # HMAC(HMAC(pepper, "forze:refresh-token:context"), random || "." || JSON).
    assert svc.calculate_token_digest(f"{legacy}.{segment}") == (
        "2dbb7188a42899d7a9459ba161b65a6d5fa5810bc25f6ee01eabafd93fc27d67"
    )


async def test_the_segment_encodes_the_context_compactly() -> None:
    stack = _Stack()
    issued = await stack.issue(AuthnContext(amr=frozenset({"pwd"}), auth_time=_T0))

    assert _refresh(issued).split(".")[1] == "eyJhbXIiOlsicHdkIl0sImF0IjoxNzgwMzE1MjAwfQ"


@pytest.mark.parametrize("token", ["abcde", "é", "abc.é"])
async def test_a_malformed_refresh_token_is_an_invalid_refresh_token(token: str) -> None:
    with pytest.raises(CoreException) as caught:
        await _Stack().rotate(token)

    assert caught.value.summary == "Invalid refresh token"


async def test_a_context_at_the_limits_issues_tokens_that_verify_and_refresh() -> None:
    stack = _Stack()
    widest = AuthnContext(amr=frozenset(f"{i}" * 32 for i in range(8)), auth_time=_T0)
    issued = await stack.issue(widest)

    rotated = await stack.rotate(_refresh(issued))
    context = (await stack.verify(rotated)).context

    assert context is not None
    assert context.amr == widest.amr


@pytest.mark.parametrize(
    "prefix",
    [
        pytest.param(b"", id="same-bytes"),
        # A label prefixed to the digest input alone would not help: a dotless token decodes to
        # any bytes, the label's included.
        pytest.param(refresh_token._CONTEXT_DIGEST_LABEL, id="label-prefixed"),  # pyright: ignore[reportPrivateUsage]
    ],
)
async def test_a_segmented_token_re_encoded_without_its_dot_finds_no_session(
    prefix: bytes,
) -> None:
    # The same bytes, spelled as one dotless token, must not reach the session while dropping
    # the context that rode it.
    stack = _Stack()
    issued = await stack.issue(_LOGIN)
    random, segment = _refresh(issued).split(".")
    pad = lambda part: part + "=" * (-len(part) % 4)  # noqa: E731
    joined = base64.urlsafe_b64decode(pad(random)) + b"." + base64.urlsafe_b64decode(pad(segment))

    with pytest.raises(CoreException) as caught:
        await stack.rotate(_b64(prefix + joined))

    assert caught.value.summary == "Invalid refresh token"


async def test_a_context_without_a_time_round_trips_without_one() -> None:
    stack = _Stack()
    issued = await stack.issue(AuthnContext(amr=frozenset({"pwd"})))
    segment = _refresh(issued).split(".")[1]

    assert _claims(issued)["amr"] == ["pwd"]
    assert "auth_time" not in _claims(issued)
    assert base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4)) == b'{"amr":["pwd"]}'

    rotated = await stack.rotate(_refresh(issued))
    context = (await stack.verify(rotated)).context

    assert "auth_time" not in _claims(rotated)
    assert context is not None
    assert context.amr == frozenset({"pwd"})
    assert context.auth_time is None


async def test_the_context_is_read_without_session_binding() -> None:
    access = AccessTokenService(signer=Hs256Signer(secret=_SECRET))

    with bind_time_source(FrozenTimeSource(_T0)):
        token = await access.issue_token(principal_id=uuid4(), context=_LOGIN)
        assertion = await ForzeJwtTokenVerifier(access_svc=access).verify_token(
            AccessTokenCredentials(token=token)
        )

    assert assertion.context == AuthnContext(amr=frozenset({"pwd"}), auth_time=_T0)


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(b"not json", id="not-json"),
        pytest.param(b"[1]", id="not-an-object"),
        pytest.param(b'{"at":1780315200}', id="no-amr"),
        pytest.param(b'{"amr":"pwd"}', id="amr-not-a-list"),
        pytest.param(b'{"amr":["pwd"],"at":1.5}', id="at-not-an-integer"),
        pytest.param(b'{"amr":["' + b"x" * 33 + b'"]}', id="method-too-long"),
    ],
)
async def test_a_segment_that_does_not_parse_is_an_invalid_refresh_token(payload: bytes) -> None:
    # Only a holder of the pepper could mint one whose digest finds a session; it still answers
    # the uniform refusal, never a server error, and the session it named stays unrotated.
    stack = _Stack()
    token = f"{_b64(bytes(range(32)))}.{_b64(payload)}"

    with bind_time_source(stack.clock):
        session = await stack.sessions.create(
            CreateSessionCmd(
                principal_id=uuid4(),
                refresh_digest=stack.refresh.calculate_token_digest(token),
                expires_at=_T0 + timedelta(days=1),
            ),
            return_new=True,
        )

    with pytest.raises(CoreException) as caught:
        await stack.rotate(token)

    assert caught.value.summary == "Invalid refresh token"

    with bind_time_source(stack.clock):
        page = await stack.sessions.find_many()

    assert [s.id for s in page.hits] == [session.id]
    assert page.hits[0].rotated_at is None
