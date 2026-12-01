"""TOTP and recovery codes through the authn kit, on the identity plane over mock documents."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

pytest.importorskip("jwt")
pytest.importorskip("argon2")

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnIdentity,
    AuthnSpec,
    MfaPolicy,
    PasswordCredentials,
    TotpEnrolment,
)
from forze.application.contracts.execution import BeforeStep
from forze.application.execution import ExecutionContext, InvocationMetadata
from forze.application.execution.operations import (
    FrozenOperationRegistry,
    OperationKind,
    run_operation,
)
from forze.application.hooks.authn import AuthnRequired
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_kits.aggregates.authn import (
    AuthnKernelOp,
    AuthnLoginRequestDTO,
    AuthnPrincipalRefDTO,
    AuthnReauthenticateRequestDTO,
    AuthnTotpConfirmRequestDTO,
    build_authn_registry,
)
from tests.support.authn_stacks import identity_authn_context, stack_principal
from tests.support.second_factor_conformance import code_for, wrong_code

pytestmark = pytest.mark.unit

# ----------------------- #

_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_FACTORS = MfaPolicy(reauthentication=True, factors=frozenset({"totp", "recovery_code"}))
SPEC = AuthnSpec(name="main", enabled_methods=frozenset({"token", "password"}), mfa=_FACTORS)
NS = SPEC.default_namespace
_SECOND_FACTOR_OPS = {
    AuthnKernelOp.TOTP_ENROL,
    AuthnKernelOp.TOTP_CONFIRM,
    AuthnKernelOp.TOTP_DISABLE,
    AuthnKernelOp.TOTP_RESET,
    AuthnKernelOp.GENERATE_RECOVERY_CODES,
    AuthnKernelOp.COUNT_RECOVERY_CODES,
}


def _ops(registry: FrozenOperationRegistry) -> set[str]:
    return {str(key).partition(".")[2] for key in registry.handlers}


def _registry(**kwargs: Any) -> FrozenOperationRegistry:
    return build_authn_registry(kwargs.pop("spec", SPEC), **kwargs).freeze()


def _admin_guards() -> tuple[BeforeStep, ...]:
    async def admit(args: Any) -> None:
        _ = args

    return AuthnRequired().to_step(), BeforeStep(id="app.admin", factory=lambda ctx: admit)


async def _logged_in(ctx: ExecutionContext) -> AuthnIdentity:
    """A password login's identity, as the token it issued binds it."""

    principal = await stack_principal(ctx)
    await ctx.authn.password_account_provisioning(SPEC).register_with_password(
        principal, PasswordCredentials(login="alice", password="pw-1")
    )
    tokens = await run_operation(
        _registry(),
        NS.key(AuthnKernelOp.PASSWORD_LOGIN),
        AuthnLoginRequestDTO(login="alice", password="pw-1"),
        ctx,
    )
    assert tokens.access_token is not None
    result = await ctx.authn.authn(SPEC).authenticate_with_token(
        AccessTokenCredentials(token=tokens.access_token)
    )

    return result.identity


async def _run(ctx: ExecutionContext, identity: AuthnIdentity, op: str, args: Any = None) -> Any:
    metadata = InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4())

    with ctx.inv_ctx.bind(metadata=metadata, authn=identity):
        return await run_operation(_registry(), NS.key(op), args, ctx)


async def _refused(call: Any, code: str) -> None:
    with pytest.raises(CoreException) as caught:
        await call

    assert caught.value.code == code


# ....................... #


class TestRegistration:
    def test_the_default_policy_registers_none_of_them(self) -> None:
        plain = AuthnSpec(name="main", enabled_methods=frozenset({"token", "password"}))

        assert not _ops(_registry(spec=plain)) & _SECOND_FACTOR_OPS

    def test_each_factor_registers_its_own_operations(self) -> None:
        totp = AuthnSpec(name="main", mfa=MfaPolicy(factors=frozenset({"totp"})))
        codes = AuthnSpec(name="main", mfa=MfaPolicy(factors=frozenset({"recovery_code"})))

        assert _ops(_registry(spec=totp)) & _SECOND_FACTOR_OPS == {
            AuthnKernelOp.TOTP_ENROL,
            AuthnKernelOp.TOTP_CONFIRM,
            AuthnKernelOp.TOTP_DISABLE,
        }
        assert _ops(_registry(spec=codes)) & _SECOND_FACTOR_OPS == {
            AuthnKernelOp.GENERATE_RECOVERY_CODES,
            AuthnKernelOp.COUNT_RECOVERY_CODES,
        }

    def test_the_reset_needs_admin_guards(self) -> None:
        guarded = _registry(admin_guards=_admin_guards(), trust_admin_guards=True)

        assert AuthnKernelOp.TOTP_RESET in _ops(guarded)

    def test_counting_codes_is_a_query(self) -> None:
        plan = (
            build_authn_registry(SPEC).get_plans().get(NS.key(AuthnKernelOp.COUNT_RECOVERY_CODES))
        )

        assert plan is not None and plan.kind is OperationKind.QUERY


# ....................... #


async def test_enrol_confirm_and_a_fresh_check_to_disable() -> None:
    ctx = identity_authn_context(second_factors=True)
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        me = await _logged_in(ctx)
        enrolment = await _run(ctx, me, AuthnKernelOp.TOTP_ENROL)

        assert enrolment.uri.startswith("otpauth://totp/Forze:alice?")

        await _run(
            ctx,
            me,
            AuthnKernelOp.TOTP_CONFIRM,
            AuthnTotpConfirmRequestDTO(
                enrolment_id=enrolment.enrolment_id,
                code=code_for(_as_enrolment(enrolment), clock.instant),
            ),
        )

        # Past the recheck window the login no longer counts as a fresh check.
        clock.instant += timedelta(minutes=5, seconds=1)
        await _refused(
            _run(ctx, me, AuthnKernelOp.TOTP_DISABLE), "insufficient_user_authentication"
        )

        clock.instant = _T0 + timedelta(minutes=4)
        await _run(ctx, me, AuthnKernelOp.TOTP_DISABLE)

        # Disabled, so the principal can enrol again.
        await _run(ctx, me, AuthnKernelOp.TOTP_ENROL)


async def test_recovery_codes_need_a_fresh_check_to_generate() -> None:
    ctx = identity_authn_context(second_factors=True)
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        me = await _logged_in(ctx)
        context_less = AuthnIdentity(principal_id=me.principal_id)

        await _refused(
            _run(ctx, context_less, AuthnKernelOp.GENERATE_RECOVERY_CODES),
            "insufficient_user_authentication",
        )

        generated = await _run(ctx, me, AuthnKernelOp.GENERATE_RECOVERY_CODES)
        counted = await _run(ctx, context_less, AuthnKernelOp.COUNT_RECOVERY_CODES)

    assert len(generated.codes) == 10
    assert counted.remaining == 10


async def test_an_agent_cannot_enrol_for_its_principal() -> None:
    ctx = identity_authn_context(second_factors=True)
    delegated = AuthnIdentity(principal_id=uuid4(), actor=AuthnIdentity(principal_id=uuid4()))

    await _refused(_run(ctx, delegated, AuthnKernelOp.TOTP_ENROL), "delegate_denied")


async def test_an_administrator_resets_anyones_totp() -> None:
    ctx = identity_authn_context(second_factors=True)
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        me = await _logged_in(ctx)
        enrolment = await _run(ctx, me, AuthnKernelOp.TOTP_ENROL)
        await _run(
            ctx,
            me,
            AuthnKernelOp.TOTP_CONFIRM,
            AuthnTotpConfirmRequestDTO(
                enrolment_id=enrolment.enrolment_id,
                code=code_for(_as_enrolment(enrolment), clock.instant),
            ),
        )

        admin = AuthnIdentity(principal_id=uuid4())
        metadata = InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4())

        with ctx.inv_ctx.bind(metadata=metadata, authn=admin):
            await run_operation(
                _registry(admin_guards=_admin_guards(), trust_admin_guards=True),
                NS.key(AuthnKernelOp.TOTP_RESET),
                AuthnPrincipalRefDTO(id=me.principal_id),
                ctx,
            )

        await _run(ctx, me, AuthnKernelOp.TOTP_ENROL)


async def _enrolled(ctx: ExecutionContext, clock: FrozenTimeSource) -> tuple[AuthnIdentity, Any]:
    """A logged-in identity with a confirmed TOTP, and its enrolment."""

    me = await _logged_in(ctx)
    enrolment = await _run(ctx, me, AuthnKernelOp.TOTP_ENROL)
    await _run(
        ctx,
        me,
        AuthnKernelOp.TOTP_CONFIRM,
        AuthnTotpConfirmRequestDTO(
            enrolment_id=enrolment.enrolment_id,
            code=code_for(_as_enrolment(enrolment), clock.instant),
        ),
    )

    return me, enrolment


async def test_a_totp_code_reauthenticates_once_with_otp() -> None:
    ctx = identity_authn_context(second_factors=True, reauthentication={"main"})
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        me, enrolment = await _enrolled(ctx, clock)
        clock.instant += timedelta(seconds=30)  # the next step: the confirming code is spent
        code = code_for(_as_enrolment(enrolment), clock.instant)

        tokens = await _run(
            ctx, me, AuthnKernelOp.REAUTHENTICATE, AuthnReauthenticateRequestDTO(totp_code=code)
        )
        result = await ctx.authn.authn(SPEC).authenticate_with_token(
            AccessTokenCredentials(token=tokens.access_token)
        )

        assert result.identity.context is not None
        assert result.identity.context.amr == frozenset({"otp"})
        assert result.identity.context.auth_time == clock.instant

        # A code is accepted once.
        await _refused(
            _run(
                ctx,
                result.identity,
                AuthnKernelOp.REAUTHENTICATE,
                AuthnReauthenticateRequestDTO(totp_code=code),
            ),
            "invalid_credentials",
        )


async def test_wrong_codes_lock_the_principal_but_not_its_login() -> None:
    # The stack's lockout locks at three failures.
    ctx = identity_authn_context(second_factors=True, reauthentication={"main"})
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        me, enrolment = await _enrolled(ctx, clock)
        wrong = AuthnReauthenticateRequestDTO(totp_code=wrong_code(enrolment.secret, clock.instant))

        for _ in range(3):
            await _refused(_run(ctx, me, AuthnKernelOp.REAUTHENTICATE, wrong), "invalid_credentials")

        clock.instant += timedelta(seconds=30)
        right = AuthnReauthenticateRequestDTO(
            totp_code=code_for(_as_enrolment(enrolment), clock.instant)
        )
        await _refused(_run(ctx, me, AuthnKernelOp.REAUTHENTICATE, right), "login_locked")

        # A code has no login string, so the password login keeps its own budget.
        await run_operation(
            _registry(),
            NS.key(AuthnKernelOp.PASSWORD_LOGIN),
            AuthnLoginRequestDTO(login="alice", password="pw-1"),
            ctx,
        )


def _as_enrolment(dto: Any) -> TotpEnrolment:
    return TotpEnrolment(
        enrolment_id=dto.enrolment_id, secret=dto.secret, uri=dto.uri, expires_at=dto.expires_at
    )
