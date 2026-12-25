"""A floor above the running policy epoch keeps ``core.crypto.policy_below_floor``."""

from __future__ import annotations

from uuid import uuid4

import pytest

from forze.application.contracts.crypto import (
    CryptoPolicy,
    SecurityFloorState,
    SuiteId,
)
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_identity.authn.services import AccessTokenService, Hs256Signer
from tests.support.security_floor import floor_record

pytestmark = pytest.mark.unit

_SECRET = b"k" * 32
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


def _floor_above_policy() -> SecurityFloorState:
    floor = SecurityFloorState(declared=0, policy_epoch=1)
    floor.observe(floor_record(2), now=utcnow())
    assert floor.below
    return floor


async def _token(svc: AccessTokenService) -> str:
    return await svc.issue_token(principal_id=uuid4(), policy=_policy())


async def test_verify_propagates_policy_below_floor() -> None:
    svc = AccessTokenService(signer=Hs256Signer(secret=_SECRET))
    token = await _token(svc)

    with pytest.raises(CoreException) as caught:
        await svc.verify_token(token, policy=_policy(), floor=_floor_above_policy())

    assert caught.value.code == "core.crypto.policy_below_floor"


async def test_cached_verify_propagates_policy_below_floor() -> None:
    svc = AccessTokenService(signer=Hs256Signer(secret=_SECRET))
    token = await _token(svc)
    admitted = _admitted_floor()
    await svc.verify_token(token, policy=_policy(), floor=admitted)

    with pytest.raises(CoreException) as caught:
        await svc.verify_token(token, policy=_policy(), floor=_floor_above_policy())

    assert caught.value.code == "core.crypto.policy_below_floor"


async def test_issue_propagates_policy_below_floor() -> None:
    svc = AccessTokenService(signer=Hs256Signer(secret=_SECRET))

    with pytest.raises(CoreException) as caught:
        await svc.issue_token(principal_id=uuid4(), policy=_policy(), floor=_floor_above_policy())

    assert caught.value.code == "core.crypto.policy_below_floor"
