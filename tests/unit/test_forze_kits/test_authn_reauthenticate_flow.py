"""Reauthentication through the authn kit, on the identity plane and on the mock.

``reauthenticate`` checks the password again for the caller's own session and rotates that
session with ``amr`` replaced by ``pwd`` and a fresh ``auth_time``, so a step-up guard that
refused the caller passes it. The old access token stops verifying and the old refresh token
is reuse. Wrong passwords count on the principal's lockout. A caller with no session (an API
key) cannot reauthenticate, and one whose token predates the context can.
"""

from __future__ import annotations

import secrets
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import attrs
import pytest

jwt = pytest.importorskip("jwt")
pytest.importorskip("argon2")

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnContext,
    AuthnIdentity,
    AuthnSpec,
    MfaPolicy,
    PasswordCredentials,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import ExecutionContext, InvocationMetadata
from forze.application.execution.operations import run_operation
from forze.application.hooks.authn import RecentAuthRequired
from forze.application.integrations.authn import LOCKED_LOGIN_CODE, LockoutConfig
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_kits.aggregates.authn import (
    AuthnKernelOp,
    AuthnLoginRequestDTO,
    AuthnReauthenticateRequestDTO,
    AuthnRefreshRequestDTO,
    AuthnTokenResponseDTO,
    build_authn_registry,
)
from forze_kits.aggregates.tenancy import SwitchTenant, TenantSwitchRequestDTO
from forze_mock import MockStateDepKey
from forze_mock.adapters.identity import seed_password_account
from tests.support.authn_stacks import (
    AUTHN_KERNEL,
    AUTHN_ROUTE,
    identity_authn_context,
    mock_authn_context,
    stack_principal,
)
from tests.support.knowledge_factor import AppKnowledge, AppLogin

pytestmark = pytest.mark.unit

# ----------------------- #

SPEC = AuthnSpec(
    name=AUTHN_ROUTE,
    enabled_methods=frozenset({"token", "password"}),
    mfa=MfaPolicy(reauthentication=True),
)
NS = SPEC.default_namespace
_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_RIGHT = secrets.token_urlsafe(12)
_WRONG = _RIGHT + "-not"
_LOCKOUT = LockoutConfig(threshold=5, window=timedelta(minutes=15))
STACKS = pytest.mark.parametrize("on_mock", [False, True], ids=["identity", "mock"])


def _context(*, on_mock: bool) -> ExecutionContext:
    if on_mock:
        return mock_authn_context(lockout=_LOCKOUT)

    return identity_authn_context(reauthentication={AUTHN_ROUTE}, lockout=_LOCKOUT)


class _AnyTenant:
    async def resolve_from_principal(
        self, principal_id: UUID, *, requested_tenant_id: UUID | None = None
    ) -> TenantIdentity:
        return TenantIdentity(tenant_id=requested_tenant_id or uuid4())


async def _account(ctx: ExecutionContext, *, on_mock: bool) -> UUID:
    principal = await stack_principal(ctx)

    if on_mock:
        seed_password_account(
            ctx.deps.provide(MockStateDepKey),
            login="alice",
            password=_RIGHT,
            principal_id=principal,
        )

    else:
        await ctx.authn.password_account_provisioning(SPEC).register_with_password(
            principal, PasswordCredentials(login="alice", password=_RIGHT)
        )

    return principal


async def _login(ctx: ExecutionContext, *, on_mock: bool) -> AuthnTokenResponseDTO:
    await _account(ctx, on_mock=on_mock)

    return await run_operation(
        build_authn_registry(SPEC).freeze(),
        NS.key(AuthnKernelOp.PASSWORD_LOGIN),
        AuthnLoginRequestDTO(login="alice", password=_RIGHT),
        ctx,
    )


async def _bound(ctx: ExecutionContext, response: AuthnTokenResponseDTO) -> AuthnIdentity:
    if response.access_token is None:
        raise AssertionError("no access token")

    result = await ctx.authn.authn(SPEC).authenticate_with_token(
        AccessTokenCredentials(token=response.access_token)
    )

    return result.identity


def _bind(ctx: ExecutionContext, identity: AuthnIdentity) -> Any:
    metadata = InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4())

    return ctx.inv_ctx.bind(metadata=metadata, authn=identity)


async def _reauthenticate(
    ctx: ExecutionContext, identity: AuthnIdentity, secret: str = _RIGHT
) -> AuthnTokenResponseDTO:
    with _bind(ctx, identity):
        return await run_operation(
            build_authn_registry(SPEC).freeze(),
            NS.key(AuthnKernelOp.REAUTHENTICATE),
            AuthnReauthenticateRequestDTO(password=secret),
            ctx,
        )


async def _guard(ctx: ExecutionContext, identity: AuthnIdentity, **kwargs: Any) -> None:
    with _bind(ctx, identity):
        await RecentAuthRequired(**kwargs)(ctx)(None)


# ....................... #


@STACKS
async def test_the_guard_refuses_a_stale_session_and_passes_after_reauthenticate(
    on_mock: bool,
) -> None:
    ctx = _context(on_mock=on_mock)
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        login = await _login(ctx, on_mock=on_mock)
        stale = await _bound(ctx, login)

        clock.instant += timedelta(hours=1)

        with pytest.raises(CoreException) as refused:
            await _guard(ctx, stale, max_age=timedelta(minutes=5))

        fresh = await _bound(ctx, await _reauthenticate(ctx, stale))
        await _guard(ctx, fresh, max_age=timedelta(minutes=5), amr=frozenset({"pwd"}))

        # The old access token's session was rotated.
        with pytest.raises(CoreException) as old:
            await _bound(ctx, login)

    assert refused.value.code == "insufficient_user_authentication"
    assert fresh.context is not None and stale.context is not None
    assert fresh.context.amr == frozenset({"pwd"})
    assert fresh.context.auth_time == _T0 + timedelta(hours=1)
    assert fresh.context.session_id != stale.context.session_id
    assert old.value.kind.value == "authentication"


@STACKS
async def test_reauthenticate_replaces_amr_instead_of_merging_it(on_mock: bool) -> None:
    ctx = _context(on_mock=on_mock)

    with bind_time_source(FrozenTimeSource(_T0)):
        bound = await _bound(ctx, await _login(ctx, on_mock=on_mock))

        if bound.context is None:
            raise AssertionError("no context")

        # As after a login with a password and an OTP.
        two_factors = attrs.evolve(
            bound, context=attrs.evolve(bound.context, amr=frozenset({"pwd", "otp", "mfa"}))
        )
        fresh = await _bound(ctx, await _reauthenticate(ctx, two_factors))

        with pytest.raises(CoreException) as refused:
            await _guard(ctx, fresh, max_age=timedelta(minutes=5), amr=frozenset({"otp"}))

    assert refused.value.code == "insufficient_user_authentication"


@STACKS
async def test_wrong_passwords_lock_the_principal(on_mock: bool) -> None:
    ctx = _context(on_mock=on_mock)

    with bind_time_source(FrozenTimeSource(_T0)):
        bound = await _bound(ctx, await _login(ctx, on_mock=on_mock))

        for _ in range(5):
            with pytest.raises(CoreException) as wrong:
                await _reauthenticate(ctx, bound, _WRONG)

            assert wrong.value.code == "invalid_credentials"

        with pytest.raises(CoreException) as locked:
            await _reauthenticate(ctx, bound, _RIGHT)

        # The guesses came out of the login's budget too: the password login is locked.
        with pytest.raises(CoreException) as login_locked:
            await _login_again(ctx, _RIGHT)

    assert locked.value.code == "login_locked"
    assert login_locked.value.code == "login_locked"


@STACKS
async def test_a_code_on_a_route_without_totp_is_a_wrong_factor(on_mock: bool) -> None:
    ctx = _context(on_mock=on_mock)

    with bind_time_source(FrozenTimeSource(_T0)):
        bound = await _bound(ctx, await _login(ctx, on_mock=on_mock))

        for _ in range(5):
            with pytest.raises(CoreException) as wrong, _bind(ctx, bound):
                await run_operation(
                    build_authn_registry(SPEC).freeze(),
                    NS.key(AuthnKernelOp.REAUTHENTICATE),
                    AuthnReauthenticateRequestDTO(totp_code="123456"),
                    ctx,
                )

            assert wrong.value.code == "invalid_credentials"

        with pytest.raises(CoreException) as locked:
            await _reauthenticate(ctx, bound, _RIGHT)

        # Counted on the principal alone: the password login keeps its budget.
        await _login_again(ctx, _RIGHT)

    assert locked.value.code == "login_locked"


@pytest.mark.parametrize(
    "factors", [{}, {"password": _RIGHT, "totp_code": "123456"}], ids=["neither", "both"]
)
def test_reauthenticate_takes_exactly_one_factor(factors: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="exactly one factor"):
        AuthnReauthenticateRequestDTO(**factors)


@pytest.mark.parametrize("factor", ["password", "totp_code"])
@pytest.mark.parametrize("blank", ["", "   "])
def test_reauthenticate_refuses_a_blank_factor(factor: str, blank: str) -> None:
    # Malformed, never a wrong guess to count.
    with pytest.raises(ValueError, match="non-blank"):
        AuthnReauthenticateRequestDTO(**{factor: blank})


@STACKS
async def test_failed_logins_and_wrong_rechecks_reach_the_threshold_together(
    on_mock: bool,
) -> None:
    ctx = _context(on_mock=on_mock)

    with bind_time_source(FrozenTimeSource(_T0)):
        bound = await _bound(ctx, await _login(ctx, on_mock=on_mock))

        for _ in range(3):
            with pytest.raises(CoreException):
                await _login_again(ctx, _WRONG)

        for _ in range(2):
            with pytest.raises(CoreException) as wrong:
                await _reauthenticate(ctx, bound, _WRONG)

            assert wrong.value.code == "invalid_credentials"

        with pytest.raises(CoreException) as locked:
            await _reauthenticate(ctx, bound, _RIGHT)

    assert locked.value.code == "login_locked"


@STACKS
async def test_a_right_recheck_resets_the_login_budget(on_mock: bool) -> None:
    ctx = _context(on_mock=on_mock)

    with bind_time_source(FrozenTimeSource(_T0)):
        bound = await _bound(ctx, await _login(ctx, on_mock=on_mock))

        for _ in range(4):
            with pytest.raises(CoreException):
                await _login_again(ctx, _WRONG)

        await _reauthenticate(ctx, bound, _RIGHT)

        for _ in range(4):
            with pytest.raises(CoreException):
                await _login_again(ctx, _WRONG)

        # Eight failed logins in one window, but the re-check's success reset the count.
        await _login_again(ctx, _RIGHT)


@STACKS
async def test_a_right_recheck_keeps_the_principal_count(on_mock: bool) -> None:
    ctx = _context(on_mock=on_mock)

    with bind_time_source(FrozenTimeSource(_T0)):
        bound = await _bound(ctx, await _login(ctx, on_mock=on_mock))

        for _ in range(4):
            with pytest.raises(CoreException):
                await _reauthenticate(ctx, bound, _WRONG)

        await _reauthenticate(ctx, bound, _RIGHT)

        # The check runs before the session is rotated, so the old identity still counts.
        with pytest.raises(CoreException):
            await _reauthenticate(ctx, bound, _WRONG)

        # The principal key, shared across factors, kept its count: the window is spent.
        with pytest.raises(CoreException) as locked:
            await _reauthenticate(ctx, bound, _RIGHT)

        assert locked.value.code == LOCKED_LOGIN_CODE


async def _login_again(ctx: ExecutionContext, secret: str) -> None:
    await run_operation(
        build_authn_registry(SPEC).freeze(),
        NS.key(AuthnKernelOp.PASSWORD_LOGIN),
        AuthnLoginRequestDTO(login="alice", password=secret),
        ctx,
    )


@STACKS
async def test_an_identity_without_a_session_cannot_reauthenticate(on_mock: bool) -> None:
    ctx = _context(on_mock=on_mock)

    with bind_time_source(FrozenTimeSource(_T0)):
        principal = await _account(ctx, on_mock=on_mock)

        # As an API key binds one: no context, so no session to rotate. Refused before the
        # password is checked, so even a wrong one answers so and counts nothing.
        with pytest.raises(CoreException) as refused:
            await _reauthenticate(ctx, AuthnIdentity(principal_id=principal), _WRONG)

    assert refused.value.code == "reauthentication_unavailable"


@STACKS
async def test_a_session_from_before_the_context_can_reauthenticate(on_mock: bool) -> None:
    ctx = _context(on_mock=on_mock)
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        principal = await _account(ctx, on_mock=on_mock)
        lifecycle = ctx.authn.token_lifecycle(SPEC)

        async with ctx.tx_ctx.scope("default"):
            issued = await lifecycle.issue_tokens(AuthnIdentity(principal_id=principal))

        legacy = await _bound(ctx, AuthnTokenResponseDTO(access_token=issued.access.token.token))

        assert legacy.context is not None
        assert legacy.context.amr == frozenset()
        assert legacy.context.auth_time is None

        with pytest.raises(CoreException) as refused:
            await _guard(ctx, legacy, max_age=timedelta(minutes=5))

        # A tenant switch from it writes no ``amr`` claim.
        switched = await SwitchTenant(
            resolver=lambda: legacy,
            tenant_resolver=_AnyTenant(),
            token_lifecycle=lifecycle,
        )(TenantSwitchRequestDTO(id=uuid4()))

        if not on_mock:
            if switched.access_token is None:
                raise AssertionError("no access token")

            claims = jwt.decode(switched.access_token, options={"verify_signature": False})
            assert "amr" not in claims

        switched_identity = await _bound(ctx, switched)
        assert switched_identity.context is not None
        assert switched_identity.context.amr == frozenset()

        clock.instant += timedelta(minutes=1)
        fresh = await _bound(ctx, await _reauthenticate(ctx, legacy))
        await _guard(ctx, fresh, max_age=timedelta(minutes=5))

    assert refused.value.code == "insufficient_user_authentication"
    assert fresh.context is not None
    assert fresh.context.amr == frozenset({"pwd"})
    assert fresh.context.auth_time == _T0 + timedelta(minutes=1)


@STACKS
async def test_the_old_refresh_token_is_reuse_after_reauthenticate(on_mock: bool) -> None:
    ctx = _context(on_mock=on_mock)

    with bind_time_source(FrozenTimeSource(_T0)):
        login = await _login(ctx, on_mock=on_mock)
        fresh = await _reauthenticate(ctx, await _bound(ctx, login))

        if login.refresh_token is None or fresh.refresh_token is None:
            raise AssertionError("no refresh token")

        registry = build_authn_registry(SPEC).freeze()

        with pytest.raises(CoreException) as reused:
            await run_operation(
                registry,
                NS.key(AuthnKernelOp.REFRESH_TOKENS),
                AuthnRefreshRequestDTO(refresh_token=login.refresh_token),
                ctx,
            )

        # Reuse revoked the family, the reauthenticated session with it.
        with pytest.raises(CoreException):
            await run_operation(
                registry,
                NS.key(AuthnKernelOp.REFRESH_TOKENS),
                AuthnRefreshRequestDTO(refresh_token=fresh.refresh_token),
                ctx,
            )

    assert reused.value.summary == "Invalid refresh token"


async def test_reauthenticate_registers_only_when_the_spec_asks() -> None:
    plain = AuthnSpec(name=AUTHN_ROUTE, enabled_methods=frozenset({"token", "password"}))

    assert NS.key(AuthnKernelOp.REAUTHENTICATE) not in build_authn_registry(plain).freeze().handlers
    assert NS.key(AuthnKernelOp.REAUTHENTICATE) in build_authn_registry(SPEC).freeze().handlers


async def test_reauthenticate_requires_a_bound_identity() -> None:
    ctx = _context(on_mock=True)

    with pytest.raises(CoreException) as refused:
        await run_operation(
            build_authn_registry(SPEC).freeze(),
            NS.key(AuthnKernelOp.REAUTHENTICATE),
            AuthnReauthenticateRequestDTO(password=_RIGHT),
            ctx,
        )

    assert refused.value.code == "auth_required"


async def test_a_session_only_context_means_no_check_to_the_guard() -> None:
    ctx = _context(on_mock=True)
    identity = AuthnIdentity(principal_id=uuid4(), context=AuthnContext(session_id="s"))

    with pytest.raises(CoreException) as refused:
        await _guard(ctx, identity, max_age=timedelta(days=1))

    assert refused.value.code == "insufficient_user_authentication"


# ....................... #
# The app's own secret, with no password account and no kernel.password


async def test_the_apps_own_secret_rechecks_and_rotates_the_session() -> None:
    login = AppLogin(secret=_RIGHT)
    knowledge = AppKnowledge(secret=_RIGHT, names=("alice",))
    ctx = identity_authn_context(
        kernel=attrs.evolve(AUTHN_KERNEL, password=None),
        password_lifecycle=None,
        password_account_provisioning=None,
        password_reset=None,
        password_verifiers={AUTHN_ROUTE: lambda ctx, spec: login},
        knowledge_factors={AUTHN_ROUTE: lambda ctx, spec: knowledge},
        reauthentication={AUTHN_ROUTE},
        lockout=_LOCKOUT,
    )
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        principal = login.principals["alice"] = await stack_principal(ctx)
        issued = await run_operation(
            build_authn_registry(SPEC).freeze(),
            NS.key(AuthnKernelOp.PASSWORD_LOGIN),
            AuthnLoginRequestDTO(login="alice", password=_RIGHT),
            ctx,
        )
        stale = await _bound(ctx, issued)
        clock.instant += timedelta(hours=1)

        fresh = await _bound(ctx, await _reauthenticate(ctx, stale))

        with pytest.raises(CoreException) as old:
            await _bound(ctx, issued)

    assert knowledge.checked == [principal]
    assert fresh.context is not None and stale.context is not None
    assert fresh.context.amr == frozenset({"pwd"})
    assert fresh.context.auth_time == _T0 + timedelta(hours=1)
    assert fresh.context.session_id != stale.context.session_id
    assert old.value.kind.value == "authentication"
