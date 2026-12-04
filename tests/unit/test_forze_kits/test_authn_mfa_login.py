"""The multi-factor login through the authn kit, on the identity plane over mock documents.

With a mode other than ``off`` a passed password answers a ticket instead of tokens, and
``mfa_verify`` completes the login with a second factor (``mfa_challenge`` starts a TOTP
enrolment for a principal that must enrol). With ``off`` nothing changes.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnEvent,
    AuthnEventKind,
    AuthnEventSink,
    AuthnIdentity,
    AuthnSpec,
    MfaDepKey,
    MfaPolicy,
    PasswordCredentials,
    RecoveryCodesDepKey,
    TotpEnrolment,
    TotpLifecycleDepKey,
)
from forze.application.execution import Deps, ExecutionContext, InvocationMetadata
from forze.application.execution.operations import FrozenOperationRegistry, run_operation
from forze.application.hooks.authn import RecentAuthRequired
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_kits.aggregates.authn import (
    AuthnKernelOp,
    AuthnLoginRequestDTO,
    AuthnLoginResponseDTO,
    AuthnMfaChallengeRequestDTO,
    AuthnMfaVerifyRequestDTO,
    AuthnTokenResponseDTO,
    build_authn_registry,
)
from tests.support.authn_stacks import AUTHN_ROUTE, identity_authn_context, stack_principal
from tests.support.knowledge_factor import AppKnowledge, AppLogin
from tests.support.second_factor_conformance import code_for, enrol, wrong_code

pytest.importorskip("jwt")
pytest.importorskip("argon2")

pytestmark = pytest.mark.unit

# ----------------------- #

_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_METHODS = frozenset({"token", "password"})
_FACTORS = frozenset({"totp", "recovery_code"})
OFF = AuthnSpec(name=AUTHN_ROUTE, enabled_methods=_METHODS)
OPTIONAL = AuthnSpec(
    name=AUTHN_ROUTE, enabled_methods=_METHODS, mfa=MfaPolicy(mode="optional", factors=_FACTORS)
)
REQUIRED = AuthnSpec(
    name=AUTHN_ROUTE, enabled_methods=_METHODS, mfa=MfaPolicy(mode="required", factors=_FACTORS)
)
_MFA_OPS = {AuthnKernelOp.MFA_CHALLENGE, AuthnKernelOp.MFA_VERIFY}


class _Sink(AuthnEventSink):
    def __init__(self) -> None:
        self.events: list[AuthnEvent] = []

    async def record(self, event: AuthnEvent) -> None:
        self.events.append(event)

    def kinds(self) -> list[AuthnEventKind]:
        return [event.kind for event in self.events]


def _context(sink: _Sink | None = None, *extra: Deps, **module: Any) -> ExecutionContext:
    if sink is not None:
        module["events"] = lambda ctx, spec: sink

    return identity_authn_context(*extra, second_factors=True, mfa={AUTHN_ROUTE}, **module)


def _registry(spec: AuthnSpec) -> FrozenOperationRegistry:
    return build_authn_registry(spec).freeze()


async def _account(ctx: ExecutionContext) -> UUID:
    principal = await stack_principal(ctx)
    await ctx.authn.password_account_provisioning(OFF).register_with_password(
        principal, PasswordCredentials(login="alice", password="pw-1")
    )

    return principal


async def _run(ctx: ExecutionContext, spec: AuthnSpec, op: str, args: Any) -> Any:
    return await run_operation(_registry(spec), spec.default_namespace.key(op), args, ctx)


async def _login(ctx: ExecutionContext, spec: AuthnSpec) -> Any:
    return await _run(
        ctx, spec, AuthnKernelOp.PASSWORD_LOGIN, AuthnLoginRequestDTO(login="alice", password="pw-1")
    )


async def _verify(ctx: ExecutionContext, spec: AuthnSpec, ticket: str, **factor: str) -> Any:
    return await _run(
        ctx, spec, AuthnKernelOp.MFA_VERIFY, AuthnMfaVerifyRequestDTO(ticket=ticket, **factor)
    )


async def _enrolled(ctx: ExecutionContext, principal: UUID, at: datetime) -> TotpEnrolment:
    totp = ctx.deps.resolve_configurable(ctx, TotpLifecycleDepKey, OPTIONAL, route=AUTHN_ROUTE)

    return await enrol(totp, principal, at)


async def _codes(ctx: ExecutionContext, principal: UUID) -> list[str]:
    codes = ctx.deps.resolve_configurable(ctx, RecoveryCodesDepKey, OPTIONAL, route=AUTHN_ROUTE)

    return list(await codes.generate(AuthnIdentity(principal_id=principal)))


async def _bound(ctx: ExecutionContext, tokens: Any) -> AuthnIdentity:
    assert tokens.access_token is not None
    result = await ctx.authn.authn(OPTIONAL).authenticate_with_token(
        AccessTokenCredentials(token=tokens.access_token)
    )

    return result.identity


async def _refused(call: Any, code: str) -> None:
    with pytest.raises(CoreException) as caught:
        await call

    assert caught.value.code == code


# ....................... #


class TestRegistration:
    def test_the_mfa_ops_register_only_when_the_mode_is_not_off(self) -> None:
        ops = {str(key).partition(".")[2] for key in _registry(OFF).handlers}

        assert not ops & _MFA_OPS
        assert {str(k).partition(".")[2] for k in _registry(OPTIONAL).handlers} >= _MFA_OPS

    def test_the_login_declares_the_pending_shape_only_when_it_can_answer_one(self) -> None:
        for spec, output in ((OFF, AuthnTokenResponseDTO), (OPTIONAL, AuthnLoginResponseDTO)):
            catalog = _registry(spec).catalog()
            login = catalog[spec.default_namespace.key(AuthnKernelOp.PASSWORD_LOGIN)]
            refresh = catalog[spec.default_namespace.key(AuthnKernelOp.REFRESH_TOKENS)]

            assert login.descriptor is not None and login.descriptor.output_type is output
            assert refresh.descriptor is not None
            assert refresh.descriptor.output_type is AuthnTokenResponseDTO

    def test_the_mfa_ops_are_anonymous(self) -> None:
        catalog = _registry(REQUIRED).catalog()

        for op in _MFA_OPS:
            assert not catalog[REQUIRED.default_namespace.key(op)].requires_authn


async def test_off_logs_in_as_before_and_resolves_no_mfa() -> None:
    def refuse(ctx: ExecutionContext, spec: AuthnSpec) -> Any:
        raise exc.internal("the MFA port was resolved under mode off")

    ctx = identity_authn_context(Deps.routed({MfaDepKey: {AUTHN_ROUTE: refuse}}))
    await _account(ctx)

    tokens = await _login(ctx, OFF)

    assert type(tokens) is AuthnTokenResponseDTO
    assert tokens.access_token and tokens.refresh_token


async def test_a_holder_of_totp_gets_a_ticket_and_no_tokens() -> None:
    sink = _Sink()
    ctx = _context(sink)
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        principal = await _account(ctx)
        await _enrolled(ctx, principal, clock.instant)
        pending = await _login(ctx, OPTIONAL)

    assert isinstance(pending, AuthnLoginResponseDTO)
    assert pending.mfa_required is True
    assert pending.ticket
    assert pending.factors == ["totp"]
    assert pending.enrolment_required is False
    assert pending.access_token is None and pending.refresh_token is None
    assert sink.kinds() == [AuthnEventKind.FACTOR_ENROLLED, AuthnEventKind.SECOND_FACTOR_REQUIRED]


async def test_password_and_totp_complete_with_the_first_factors_auth_time() -> None:
    sink = _Sink()
    ctx = _context(sink)
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        principal = await _account(ctx)
        enrolment = await _enrolled(ctx, principal, clock.instant)
        clock.instant += timedelta(seconds=30)
        password_at = clock.instant
        pending = await _login(ctx, OPTIONAL)
        clock.instant += timedelta(minutes=4)

        tokens = await _verify(
            ctx, OPTIONAL, pending.ticket, totp_code=code_for(enrolment, clock.instant)
        )
        identity = await _bound(ctx, tokens)

        # The password is four minutes old, so a ten-second guard on it refuses at once.
        guard = RecentAuthRequired(max_age=timedelta(seconds=10), amr=frozenset({"pwd"}))
        metadata = InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4())

        with ctx.inv_ctx.bind(metadata=metadata, authn=identity):
            await _refused(guard.to_step().factory(ctx)(None), "insufficient_user_authentication")

    assert isinstance(tokens, AuthnLoginResponseDTO)
    assert tokens.mfa_required is None and tokens.ticket is None
    assert identity.context is not None
    assert identity.context.amr == frozenset({"pwd", "otp", "mfa"})
    assert identity.context.auth_time == password_at
    # One LOGIN_SUCCEEDED, when the login completes.
    assert sink.kinds() == [
        AuthnEventKind.FACTOR_ENROLLED,
        AuthnEventKind.SECOND_FACTOR_REQUIRED,
        AuthnEventKind.LOGIN_SUCCEEDED,
    ]


async def test_password_and_a_recovery_code() -> None:
    sink = _Sink()
    ctx = _context(sink)
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        principal = await _account(ctx)
        await _enrolled(ctx, principal, clock.instant)
        codes = await _codes(ctx, principal)
        pending = await _login(ctx, OPTIONAL)

        assert pending.factors == ["totp", "recovery_code"]

        tokens = await _verify(ctx, OPTIONAL, pending.ticket, recovery_code=codes[0])
        identity = await _bound(ctx, tokens)

    assert identity.context is not None
    assert identity.context.amr == frozenset({"pwd", "recovery", "mfa"})
    assert sink.kinds()[-2:] == [AuthnEventKind.RECOVERY_CODE_USED, AuthnEventKind.LOGIN_SUCCEEDED]
    assert sink.kinds().count(AuthnEventKind.LOGIN_SUCCEEDED) == 1


async def test_wrong_codes_lock_the_password_login_across_tickets() -> None:
    # The stack's lockout locks at three failures; a right password between tickets does not
    # reset the count.
    ctx = _context()
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        principal = await _account(ctx)
        enrolment = await _enrolled(ctx, principal, clock.instant)
        first = await _login(ctx, OPTIONAL)

        for _ in range(2):
            await _refused(_verify(ctx, OPTIONAL, first.ticket, totp_code=wrong_code(enrolment.secret, clock.instant)), "invalid_credentials")

        second = await _login(ctx, OPTIONAL)
        await _refused(_verify(ctx, OPTIONAL, second.ticket, totp_code=wrong_code(enrolment.secret, clock.instant)), "invalid_credentials")

        await _refused(_login(ctx, OPTIONAL), "login_locked")


async def test_required_enrols_totp_at_login() -> None:
    ctx = _context()
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        await _account(ctx)
        pending = await _login(ctx, REQUIRED)

        assert pending.enrolment_required is True
        assert pending.factors == ["totp"]

        enrolment = await _run(
            ctx,
            REQUIRED,
            AuthnKernelOp.MFA_CHALLENGE,
            AuthnMfaChallengeRequestDTO(ticket=pending.ticket, factor="totp"),
        )
        assert enrolment.uri.startswith("otpauth://totp/Forze:alice?")

        tokens = await _verify(
            ctx,
            REQUIRED,
            pending.ticket,
            totp_code=code_for(_as_enrolment(enrolment), clock.instant),
            enrolment_id=enrolment.enrolment_id,
        )
        identity = await _bound(ctx, tokens)

        # Enrolled now: the next login asks for a code instead.
        clock.instant += timedelta(seconds=30)
        again = await _login(ctx, REQUIRED)

    assert identity.context is not None
    assert identity.context.amr >= {"pwd", "otp", "mfa"}
    assert again.enrolment_required is False and again.factors == ["totp"]


async def test_optional_logs_in_a_principal_with_only_recovery_codes() -> None:
    sink = _Sink()
    ctx = _context(sink)

    principal = await _account(ctx)
    await _codes(ctx, principal)
    tokens = await _login(ctx, OPTIONAL)

    assert isinstance(tokens, AuthnLoginResponseDTO)
    assert tokens.access_token and tokens.mfa_required is None
    assert sink.kinds() == [AuthnEventKind.RECOVERY_CODES_GENERATED, AuthnEventKind.LOGIN_SUCCEEDED]


async def test_a_login_through_the_apps_own_verifier_is_never_asked_for_the_password() -> None:
    # Two secrets the user knows are one family, whichever verifier checked either.
    login = AppLogin(secret="pw-1")
    knowledge = AppKnowledge(secret="pw-1")
    ctx = _context(
        password_verifiers={AUTHN_ROUTE: lambda ctx, spec: login},
        knowledge_factors={AUTHN_ROUTE: lambda ctx, spec: knowledge},
    )
    spec = AuthnSpec(
        name=AUTHN_ROUTE,
        enabled_methods=_METHODS,
        mfa=MfaPolicy(mode="optional", factors=frozenset({"totp", "password"})),
    )
    login.principals["alice"] = await stack_principal(ctx)

    tokens = await _login(ctx, spec)

    assert isinstance(tokens, AuthnLoginResponseDTO)
    assert tokens.access_token and tokens.mfa_required is None
    assert knowledge.checked == []


def _as_enrolment(dto: Any) -> TotpEnrolment:
    return TotpEnrolment(
        enrolment_id=dto.enrolment_id, secret=dto.secret, uri=dto.uri, expires_at=dto.expires_at
    )
