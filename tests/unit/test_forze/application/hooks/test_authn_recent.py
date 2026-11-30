"""The step-up guard: a recent check with an accepted method, or a refusal step-up can act on."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from forze.application.contracts.authn import AuthnContext, AuthnIdentity
from forze.application.execution import Deps, InvocationMetadata
from forze.application.hooks.authn import AuthnRequired, RecentAuthRequired
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import FrozenTimeSource, bind_time_source
from tests.support.execution_context import context_from_deps

pytestmark = pytest.mark.unit

# ----------------------- #

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_GUARD = RecentAuthRequired(max_age=timedelta(minutes=5))


def _identity(
    *,
    amr: frozenset[str] = frozenset({"pwd"}),
    ago: timedelta | None = timedelta(minutes=1),
    actor: AuthnIdentity | None = None,
) -> AuthnIdentity:
    return AuthnIdentity(
        principal_id=uuid4(),
        actor=actor,
        context=AuthnContext(amr=amr, auth_time=None if ago is None else _NOW - ago),
    )


async def _run(guard: RecentAuthRequired, identity: AuthnIdentity | None) -> None:
    ctx = context_from_deps(Deps())
    metadata = InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4())

    with (
        bind_time_source(FrozenTimeSource(_NOW)),
        ctx.inv_ctx.bind(metadata=metadata, authn=identity),
    ):
        await guard(ctx)(None)


async def _refused(guard: RecentAuthRequired, identity: AuthnIdentity | None) -> CoreException:
    with pytest.raises(CoreException) as caught:
        await _run(guard, identity)

    return caught.value


# ....................... #


async def test_a_fresh_check_passes() -> None:
    await _run(_GUARD, _identity())


async def test_no_identity_is_refused_as_authn_required_is() -> None:
    error = await _refused(_GUARD, None)

    assert error.kind is ExceptionKind.AUTHENTICATION
    assert error.code == "auth_required"


@pytest.mark.parametrize(
    "identity",
    [
        pytest.param(_identity(actor=AuthnIdentity(principal_id=uuid4())), id="delegated"),
        pytest.param(AuthnIdentity(principal_id=uuid4()), id="no-context"),
        pytest.param(_identity(ago=None), id="no-auth-time"),
        pytest.param(_identity(ago=-timedelta(seconds=11)), id="future-dated"),
        pytest.param(_identity(ago=timedelta(minutes=5, seconds=1)), id="stale"),
    ],
)
async def test_a_check_that_does_not_count_is_refused(identity: AuthnIdentity) -> None:
    error = await _refused(_GUARD, identity)

    assert error.kind is ExceptionKind.AUTHENTICATION
    assert error.code == "insufficient_user_authentication"


async def test_an_identity_rebuilt_from_ids_is_refused() -> None:
    # As the Temporal codec, the Inngest context or MCP rebuild one: ids only, no context.
    rebuilt = AuthnIdentity(
        principal_id=uuid4(),
        actor=None,
    )

    error = await _refused(_GUARD, rebuilt)

    assert error.code == "insufficient_user_authentication"


async def test_the_boundary_is_max_age_inclusive() -> None:
    await _run(_GUARD, _identity(ago=timedelta(minutes=5)))

    error = await _refused(_GUARD, _identity(ago=timedelta(minutes=5, seconds=1)))

    assert error.code == "insufficient_user_authentication"


async def test_a_clock_skew_within_the_leeway_passes() -> None:
    await _run(_GUARD, _identity(ago=-timedelta(seconds=10)))


async def test_a_named_method_must_be_among_those_used() -> None:
    guard = RecentAuthRequired(max_age=timedelta(minutes=5), amr=frozenset({"otp", "hwk"}))

    error = await _refused(guard, _identity(amr=frozenset({"pwd"})))
    assert error.code == "insufficient_user_authentication"

    await _run(guard, _identity(amr=frozenset({"pwd", "otp", "mfa"})))


async def test_an_empty_method_set_accepts_any_method() -> None:
    await _run(_GUARD, _identity(amr=frozenset()))


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_age": timedelta(0)},
        {"max_age": timedelta(seconds=-1)},
        {"max_age": 300},
        {"max_age": timedelta(minutes=5), "amr": {"pwd"}},
        {"max_age": timedelta(minutes=5), "amr": "pwd"},
        # A method no context can hold would make the guard refuse everyone.
        {"max_age": timedelta(minutes=5), "amr": frozenset({""})},
        {"max_age": timedelta(minutes=5), "amr": frozenset({"x" * 33})},
    ],
)
def test_settings_are_validated(kwargs: dict[str, Any]) -> None:
    with pytest.raises(CoreException) as caught:
        RecentAuthRequired(**kwargs)

    assert caught.value.kind is ExceptionKind.CONFIGURATION


def test_its_step_runs_after_authentication() -> None:
    step = _GUARD.to_step()

    assert step.id == "authn.recent"
    assert "authn.principal" in step.requires
    assert "authn.principal" not in step.provides
    assert AuthnRequired().to_step().provides == ("authn.principal",)
    assert _GUARD.requires_authn() is True


def test_equality_ignores_the_context() -> None:
    pid = uuid4()
    plain = AuthnIdentity(principal_id=pid)
    stamped = AuthnIdentity(
        principal_id=pid,
        context=AuthnContext(amr=frozenset({"pwd"}), auth_time=_NOW),
    )

    assert plain == stamped
    assert hash(plain) == hash(stamped)


def test_a_naive_auth_time_is_refused() -> None:
    with pytest.raises(CoreException):
        AuthnContext(auth_time=datetime(2026, 1, 1))


@pytest.mark.parametrize(
    "amr",
    [
        pytest.param(frozenset(f"m{i}" for i in range(9)), id="too-many-methods"),
        pytest.param(frozenset({"x" * 33}), id="method-too-long"),
        pytest.param(frozenset({""}), id="empty-method"),
    ],
)
def test_a_context_no_token_could_carry_is_refused(amr: frozenset[str]) -> None:
    # The access-token verifier refuses these, so a token minted from one would never verify.
    with pytest.raises(CoreException):
        AuthnContext(amr=amr)


def test_a_context_at_the_limits_is_accepted() -> None:
    AuthnContext(amr=frozenset(f"{i}" * 32 for i in range(8)))
    RecentAuthRequired(max_age=timedelta(minutes=5), amr=frozenset({"x" * 32}))
