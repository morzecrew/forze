"""Issuance is gated on verify-admission before signing and before any session retirement.

The wired verifier vetoes an access token whose signer suite is not permitted for ``verify``.
Issuance must refuse the same suite at the source, so a refresh or reissue cannot retire a
session and hand back a replacement the verifier will reject.
"""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

import jwt
import pytest

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnIdentity,
    AuthnSpec,
    RefreshTokenCredentials,
    TokenLifecycleDepKey,
    TokenVerifierDepKey,
)
from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPolicyDepKey,
    SecurityFloorDepKey,
    SecurityFloorState,
    SuiteId,
)
from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.execution import Deps
from forze.base.primitives import utcnow
from forze.testing import context_from_deps
from forze_identity.authn import (
    AuthnDepsModule,
    AuthnKernelConfig,
    ForzeJwtTokenVerifier,
)
from forze_identity.authn.adapters.token_lifecycle import TokenLifecycleAdapter
from forze_identity.authn.application.specs import session_spec
from forze_identity.authn.domain.models.session import ReadSession, Session
from forze_identity.authn.services import (
    AccessTokenService,
    Hs256Signer,
)
from forze_mock import MockState
from forze_mock.adapters.document import MockDocumentAdapter
from tests.support.security_floor import floor_record

pytestmark = pytest.mark.unit

_SECRET = b"k" * 32
_PEPPER = b"p" * 32
_SUITE = "jws/hs256"


def _policy() -> CryptoPolicy:
    return CryptoPolicy(
        name="app/1",
        epoch=1,
        suites={
            "issue": frozenset({SuiteId(_SUITE)}),
            "verify": frozenset({SuiteId(_SUITE)}),
        },
    )


def _admitted_floor() -> SecurityFloorState:
    floor = SecurityFloorState(declared=0, policy_epoch=1)
    floor.apply(floor_record(1), now=utcnow())
    return floor


def _withdrawn_floor() -> SecurityFloorState:
    floor = _admitted_floor()
    floor.observe(floor_record(1, withdrawn={"verify": [_SUITE]}), now=utcnow())
    return floor


def _sessions() -> MockDocumentAdapter[Any, Any, Any, Any]:
    return MockDocumentAdapter(
        spec=session_spec,
        state=MockState(),
        namespace="sessions",
        read_model=ReadSession,
        domain_model=Session,
    )


class _Wired:
    """The authn token lifecycle and verifier wired from deps, with policy and floor deps."""

    def __init__(
        self,
        sessions: MockDocumentAdapter[Any, Any, Any, Any],
        *,
        floor: SecurityFloorState,
        policy: CryptoPolicy,
    ) -> None:
        self.sessions = sessions
        module = AuthnDepsModule(
            kernel=AuthnKernelConfig(
                access_token_secret=_SECRET,
                refresh_token_pepper=_PEPPER,
            ),
            authn={"main": frozenset({"token"})},
            token_lifecycle={"main"},
            eligibility="allow_all",
        )()
        deps = module.merge(
            Deps.routed(
                {
                    DocumentQueryDepKey: {session_spec.name: lambda ctx, spec: sessions},
                    DocumentCommandDepKey: {session_spec.name: lambda ctx, spec: sessions},
                }
            )
        ).merge(
            Deps.plain(
                {
                    SecurityFloorDepKey: floor,
                    CryptoPolicyDepKey: policy,
                }
            )
        )
        self.ctx = context_from_deps(deps)
        self.spec = AuthnSpec(name="main", enabled_methods=frozenset({"token"}))

    def lifecycle(self) -> TokenLifecycleAdapter:
        lifecycle = self.ctx.deps.provide(TokenLifecycleDepKey, route="main")(self.ctx, self.spec)
        assert isinstance(lifecycle, TokenLifecycleAdapter)
        return lifecycle

    def verifier(self) -> ForzeJwtTokenVerifier:
        verifier = self.ctx.deps.provide(TokenVerifierDepKey, route="main")(self.ctx, self.spec)
        assert isinstance(verifier, ForzeJwtTokenVerifier)
        return verifier


def _refresh(issued: Any) -> RefreshTokenCredentials:
    assert issued.refresh is not None
    return issued.refresh.token


def _claims(issued: Any) -> dict[str, Any]:
    return jwt.decode(issued.access.token.token, options={"verify_signature": False})


async def _session(
    sessions: MockDocumentAdapter[Any, Any, Any, Any],
    issued: Any,
) -> ReadSession:
    return await sessions.get(UUID(_claims(issued)["sid"]))


# ....................... #


class _CountingSigner:
    """Wraps an Hs256Signer and counts every actual signing call."""

    def __init__(self) -> None:
        self.inner = Hs256Signer(secret=_SECRET)
        self.calls = 0

    @property
    def algorithm(self) -> str:
        return self.inner.algorithm

    @property
    def kid(self) -> str | None:
        return self.inner.kid

    async def sign(self, signing_input: bytes) -> bytes:
        self.calls += 1
        return await self.inner.sign(signing_input)

    async def verification_key(self) -> Any:
        return await self.inner.verification_key()

    async def public_jwk(self) -> dict[str, Any] | None:
        return await self.inner.public_jwk()


async def test_issue_token_refuses_a_non_admitted_suite_before_signing() -> None:
    signer = _CountingSigner()
    svc = AccessTokenService(signer=signer)
    policy = CryptoPolicy(
        name="app/1",
        suites={
            "issue": frozenset({SuiteId(_SUITE)}),
            "verify": frozenset(),
        },
    )

    with pytest.raises(jwt.InvalidAlgorithmError):
        await svc.issue_token(principal_id=uuid4(), policy=policy)

    assert signer.calls == 0, "nothing may be signed for a suite the verifier refuses"


async def test_issue_token_refuses_a_withdrawn_suite_before_signing() -> None:
    signer = _CountingSigner()
    svc = AccessTokenService(signer=signer)

    with pytest.raises(jwt.InvalidAlgorithmError):
        await svc.issue_token(principal_id=uuid4(), floor=_withdrawn_floor())

    assert signer.calls == 0, "nothing may be signed for a suite the verifier refuses"


@pytest.mark.parametrize("bound", ["policy", "floor"])
async def test_issue_token_refuses_a_suite_denied_by_the_service_bound_authority(
    bound: str,
) -> None:
    signer = _CountingSigner()
    policy = (
        CryptoPolicy(name="app/1", suites={"verify": frozenset()}) if bound == "policy" else None
    )
    floor = _withdrawn_floor() if bound == "floor" else None
    svc = AccessTokenService(signer=signer, policy=policy, floor=floor)

    with pytest.raises(jwt.InvalidAlgorithmError):
        await svc.issue_token(principal_id=uuid4())

    assert signer.calls == 0, "nothing may be signed for a suite the verifier refuses"


async def test_admitted_issuance_still_mints_a_verifiable_token() -> None:
    sessions = _sessions()
    wired = _Wired(sessions, floor=_admitted_floor(), policy=_policy())

    issued = await wired.lifecycle().issue_tokens(AuthnIdentity(principal_id=uuid4()))
    assertion = await wired.verifier().verify_token(issued.access.token)

    assert assertion.subject


async def test_wired_issue_refuses_when_the_signer_suite_is_withdrawn_for_verify() -> None:
    sessions = _sessions()
    wired = _Wired(sessions, floor=_withdrawn_floor(), policy=_policy())

    with pytest.raises(jwt.InvalidAlgorithmError):
        await wired.lifecycle().issue_tokens(AuthnIdentity(principal_id=uuid4()))


# ....................... #


async def test_wired_refresh_keeps_the_old_session_and_family_usable() -> None:
    sessions = _sessions()
    floor = _admitted_floor()
    wired = _Wired(sessions, floor=floor, policy=_policy())
    lifecycle = wired.lifecycle()

    issued = await lifecycle.issue_tokens(AuthnIdentity(principal_id=uuid4()))
    old_refresh = _refresh(issued)
    old_session = await _session(sessions, issued)
    old_access = issued.access.token

    floor.observe(floor_record(1, withdrawn={"verify": [_SUITE]}), now=utcnow())

    with pytest.raises(jwt.InvalidAlgorithmError):
        await lifecycle.refresh_tokens(old_refresh)

    # The old session was not retired and its family was not revoked.
    after = await sessions.get(old_session.id)
    assert after.rotated_at is None
    assert after.revoked_at is None

    # The old access token still verifies where verify is admitted.
    verifier = ForzeJwtTokenVerifier(
        access_svc=lifecycle.access_svc,
        session_qry=sessions,
        policy=_policy(),
        floor=_admitted_floor(),
    )
    assertion = await verifier.verify_token(old_access)
    assert assertion.subject == str(old_session.principal_id)

    # And the old refresh token still refreshes, as the session was never rotated.
    admitted = _Wired(sessions, floor=_admitted_floor(), policy=_policy()).lifecycle()
    refreshed = await admitted.refresh_tokens(old_refresh)
    assert refreshed.access.token.token != old_access


async def test_wired_reissue_keeps_the_old_session_usable() -> None:
    sessions = _sessions()
    floor = _admitted_floor()
    wired = _Wired(sessions, floor=floor, policy=_policy())
    lifecycle = wired.lifecycle()
    principal = uuid4()

    issued = await lifecycle.issue_tokens(AuthnIdentity(principal_id=principal))
    old_session = await _session(sessions, issued)

    floor.observe(floor_record(1, withdrawn={"verify": [_SUITE]}), now=utcnow())
    identity = AuthnIdentity(
        principal_id=principal,
        context=AuthnContext(
            amr=frozenset({"pwd"}),
            auth_time=utcnow(),
            session_id=str(old_session.id),
        ),
    )

    with pytest.raises(jwt.InvalidAlgorithmError):
        await lifecycle.reissue_tokens(identity)

    after = await sessions.get(old_session.id)
    assert after.rotated_at is None
    assert after.revoked_at is None

    admitted = _Wired(sessions, floor=_admitted_floor(), policy=_policy()).lifecycle()
    reissued = await admitted.reissue_tokens(identity)
    assert _claims(reissued)["sid"] != _claims(issued)["sid"]
