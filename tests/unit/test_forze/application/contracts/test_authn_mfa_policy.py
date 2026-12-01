"""``MfaPolicy`` refuses what it cannot offer and stays hashable."""

from __future__ import annotations

from datetime import timedelta

import pytest

from forze.application.contracts.authn import MfaPolicy
from forze.base.exceptions import CoreException

pytestmark = pytest.mark.unit

# ----------------------- #


def test_factors_given_as_a_set_are_frozen() -> None:
    policy = MfaPolicy(factors={"totp"})  # type: ignore[arg-type]

    assert policy.factors == frozenset({"totp"})
    assert hash(policy) == hash(MfaPolicy(factors=frozenset({"totp"})))


@pytest.mark.parametrize(
    "kwargs",
    [{"factors": {"sms"}}, {"recheck_window": timedelta(0)}],
    ids=["unknown-factor", "no-window"],
)
def test_the_policy_refuses_what_it_cannot_offer(kwargs: dict[str, object]) -> None:
    with pytest.raises(CoreException):
        MfaPolicy(**kwargs)  # type: ignore[arg-type]
