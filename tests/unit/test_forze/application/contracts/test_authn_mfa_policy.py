"""``MfaPolicy``: the multi-factor login's mode and ticket, and the policies it refuses."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from forze.application.contracts.authn import AuthnSpec, MfaPolicy, RecoveryCodeFactor
from forze.base.exceptions import CoreException, ExceptionKind

pytestmark = pytest.mark.unit

# ----------------------- #


def _refusal(**kwargs: Any) -> CoreException:
    with pytest.raises(CoreException) as caught:
        MfaPolicy(**kwargs)

    assert caught.value.kind is ExceptionKind.CONFIGURATION

    return caught.value


def test_the_default_is_off_with_the_documented_ticket() -> None:
    policy = MfaPolicy()

    assert policy.mode == "off"
    assert policy.ticket_ttl == timedelta(minutes=5)
    assert policy.ticket_attempts == 3
    assert policy.passkey_uv_satisfies_mfa is True


@pytest.mark.parametrize(
    "kwargs",
    [
        {"mode": "optional", "factors": frozenset({"totp"})},
        {"mode": "optional", "factors": frozenset({"password"})},
        {"mode": "optional", "factors": frozenset({"totp", "recovery_code"})},
        {"mode": "required", "factors": frozenset({"totp"})},
        {"mode": "required", "factors": frozenset({"totp", "recovery_code", "password"})},
        {"mode": "off", "factors": frozenset({"recovery_code"})},
    ],
)
def test_a_satisfiable_policy_builds(kwargs: dict[str, Any]) -> None:
    assert MfaPolicy(**kwargs).mode == kwargs["mode"]


@pytest.mark.parametrize(
    "kwargs",
    [
        # Recovery codes alone never trigger a second factor.
        {"mode": "optional", "factors": frozenset({"recovery_code"})},
        {"mode": "required", "factors": frozenset({"recovery_code"})},
        {"mode": "optional", "factors": frozenset()},
        # Nothing a principal could enrol at login.
        {"mode": "required", "factors": frozenset({"password"})},
        {"mode": "required", "factors": frozenset({"password", "recovery_code"})},
    ],
)
def test_an_unsatisfiable_policy_is_refused(kwargs: dict[str, Any]) -> None:
    assert _refusal(**kwargs).code == "mfa_policy_unsatisfiable"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"mode": "sometimes"},
        {"factors": frozenset({"webauthn"})},
        {"ticket_ttl": timedelta(0)},
        {"ticket_ttl": timedelta(minutes=15, seconds=1)},
        {"ticket_attempts": 0},
        {"ticket_attempts": 11},
        # Not the declared types: True is an int, and seconds are no timedelta.
        {"ticket_attempts": True},
        {"ticket_attempts": 3.0},
        {"ticket_ttl": 300},
        {"recheck_window": 300},
    ],
)
def test_out_of_range_values_are_refused(kwargs: dict[str, Any]) -> None:
    _refusal(**kwargs)


def test_the_ticket_bounds_are_inclusive() -> None:
    policy = MfaPolicy(ticket_ttl=timedelta(minutes=15), ticket_attempts=10)

    assert MfaPolicy(ticket_attempts=1).ticket_attempts == 1
    assert policy.ticket_attempts == 10


def test_a_recovery_code_stays_out_of_repr() -> None:
    assert "ABCDE" not in repr(RecoveryCodeFactor(code="ABCDE-12345"))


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


@pytest.mark.parametrize(
    ("methods", "factors"),
    [
        ({"password"}, {"totp"}),
        ({"password"}, {"password", "totp"}),
        # No login of this route starts with a password.
        ({"token"}, {"password"}),
    ],
)
def test_a_route_whose_logins_can_be_asked_builds(methods: set[str], factors: set[str]) -> None:
    policy = MfaPolicy(mode="optional", factors=factors)  # type: ignore[arg-type]

    assert AuthnSpec(name="main", enabled_methods=methods, mfa=policy).mfa is policy  # type: ignore[arg-type]


@pytest.mark.parametrize("factors", [{"password"}, {"password", "recovery_code"}])
def test_a_password_route_offering_only_the_password_is_refused(factors: set[str]) -> None:
    # The password is a password login's first factor: such a policy would never ask.
    policy = MfaPolicy(mode="optional", factors=factors)  # type: ignore[arg-type]

    with pytest.raises(CoreException) as caught:
        AuthnSpec(name="main", enabled_methods=frozenset({"password"}), mfa=policy)

    assert caught.value.code == "mfa_policy_unsatisfiable"
