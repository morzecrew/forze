"""A refused issuance stores no session row, and retries do not accumulate any.

``issue_tokens``, ``refresh_tokens`` and ``reissue_tokens`` gate the signing suite before
creating the successor session, so a policy or floor refusal leaves the store exactly as it
was.
"""

from __future__ import annotations

import base64
import json
from typing import Any
from uuid import UUID, uuid4

import attrs
import jwt
import pytest

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnIdentity,
    AuthnSpec,
    RefreshTokenCredentials,
    TokenLifecycleDepKey,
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
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig
from forze_identity.authn.adapters.token_lifecycle import TokenLifecycleAdapter
from forze_identity.authn.application.specs import session_spec
from forze_identity.authn.domain.models.session import ReadSession, Session
from forze_mock import MockState
from forze_mock.adapters.document import MockDocumentAdapter
from tests.support.security_floor import floor_record

pytestmark = pytest.mark.unit

_SECRET = b"k" * 32
_PEPPER = b"p" * 32
_SUITE = "jws/hs256"


def _policy(*, verify: bool = True) -> CryptoPolicy:
    return CryptoPolicy(
        name="app/1",
        epoch=1,
        suites={
            "issue": frozenset({SuiteId(_SUITE)}),
            "verify": frozenset({SuiteId(_SUITE)}) if verify else frozenset(),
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

    def lifecycle(
        self,
        *,
        policy: CryptoPolicy | None = None,
        floor: SecurityFloorState | None = None,
    ) -> TokenLifecycleAdapter:
        lifecycle = self.ctx.deps.provide(TokenLifecycleDepKey, route="main")(self.ctx, self.spec)
        assert isinstance(lifecycle, TokenLifecycleAdapter)
        if policy is not None or floor is not None:
            return attrs.evolve(
                lifecycle,
                policy=lifecycle.policy if policy is None else policy,
                floor=lifecycle.floor if floor is None else floor,
            )
        return lifecycle


def _refresh(issued: Any) -> RefreshTokenCredentials:
    assert issued.refresh is not None
    return issued.refresh.token


def _session_id(issued: Any) -> UUID:
    _, payload, _ = issued.access.token.token.split(".")
    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    return UUID(claims["sid"])


def _refusing(*, floor: bool) -> dict[str, Any]:
    if floor:
        return {"floor": _withdrawn_floor(), "policy": _policy()}

    return {"floor": _admitted_floor(), "policy": _policy(verify=False)}


@pytest.mark.parametrize("floor", [True, False], ids=["floor", "policy"])
async def test_refused_issue_leaves_no_session_row(floor: bool) -> None:
    sessions = _sessions()
    wired = _Wired(sessions, floor=_admitted_floor(), policy=_policy())
    refused = wired.lifecycle(**_refusing(floor=floor))

    with pytest.raises(jwt.InvalidAlgorithmError):
        await refused.issue_tokens(AuthnIdentity(principal_id=uuid4()))

    assert await sessions.count() == 0

    with pytest.raises(jwt.InvalidAlgorithmError):
        await refused.issue_tokens(AuthnIdentity(principal_id=uuid4()))

    assert await sessions.count() == 0


@pytest.mark.parametrize("floor", [True, False], ids=["floor", "policy"])
async def test_refused_refresh_leaves_no_session_row(floor: bool) -> None:
    sessions = _sessions()
    admitted = _Wired(sessions, floor=_admitted_floor(), policy=_policy())
    principal = uuid4()
    issued = await admitted.lifecycle().issue_tokens(AuthnIdentity(principal_id=principal))
    assert await sessions.count() == 1

    refused = admitted.lifecycle(**_refusing(floor=floor))
    old_refresh = _refresh(issued)

    with pytest.raises(jwt.InvalidAlgorithmError):
        await refused.refresh_tokens(old_refresh)

    assert await sessions.count() == 1

    with pytest.raises(jwt.InvalidAlgorithmError):
        await refused.refresh_tokens(old_refresh)

    assert await sessions.count() == 1

    # The old session stayed usable.
    refreshed = await admitted.lifecycle().refresh_tokens(old_refresh)
    assert refreshed.access is not None


@pytest.mark.parametrize("floor", [True, False], ids=["floor", "policy"])
async def test_refused_reissue_leaves_no_session_row(floor: bool) -> None:
    sessions = _sessions()
    admitted = _Wired(sessions, floor=_admitted_floor(), policy=_policy())
    principal = uuid4()
    issued = await admitted.lifecycle().issue_tokens(AuthnIdentity(principal_id=principal))
    sid = _session_id(issued)
    identity = AuthnIdentity(
        principal_id=principal,
        context=AuthnContext(
            amr=frozenset({"pwd"}),
            auth_time=utcnow(),
            session_id=str(sid),
        ),
    )
    assert await sessions.count() == 1

    refused = admitted.lifecycle(**_refusing(floor=floor))

    with pytest.raises(jwt.InvalidAlgorithmError):
        await refused.reissue_tokens(identity)

    assert await sessions.count() == 1

    with pytest.raises(jwt.InvalidAlgorithmError):
        await refused.reissue_tokens(identity)

    assert await sessions.count() == 1

    reissued = await admitted.lifecycle().reissue_tokens(identity)
    assert reissued.access is not None
