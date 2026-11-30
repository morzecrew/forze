"""The authentication context through the authn kit, on the identity plane and on the mock.

A password login stamps ``pwd`` and the time it passed. A refresh and a tenant switch copy that
context unchanged, so neither raises ``amr`` nor moves ``auth_time``, and the step-up guard reads
it from the identity a token binds.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnIdentity,
    AuthnSpec,
    PasswordCredentials,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import ExecutionContext, InvocationMetadata
from forze.application.execution.operations import run_operation
from forze.application.hooks.authn import RecentAuthRequired
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_kits.aggregates.authn import (
    AuthnKernelOp,
    AuthnLoginRequestDTO,
    AuthnRefreshRequestDTO,
    AuthnTokenResponseDTO,
    build_authn_registry,
)
from forze_kits.aggregates.tenancy import SwitchTenant, TenantSwitchRequestDTO
from forze_mock import MockStateDepKey
from forze_mock.adapters.identity import seed_password_account
from tests.support.authn_stacks import (
    identity_authn_context,
    mock_authn_context,
    stack_principal,
)

pytest.importorskip("jwt")
pytest.importorskip("argon2")

pytestmark = pytest.mark.unit

# ----------------------- #

SPEC = AuthnSpec(name="main", enabled_methods=frozenset({"token", "password"}))
NS = SPEC.default_namespace
_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
STACKS = pytest.mark.parametrize("on_mock", [False, True], ids=["identity", "mock"])


class _AnyTenant:
    async def resolve_from_principal(
        self, principal_id: UUID, *, requested_tenant_id: UUID | None = None
    ) -> TenantIdentity:
        return TenantIdentity(tenant_id=requested_tenant_id or uuid4())


async def _login(ctx: ExecutionContext, *, on_mock: bool) -> AuthnTokenResponseDTO:
    principal = await stack_principal(ctx)

    if not on_mock:
        await ctx.authn.password_account_provisioning(SPEC).register_with_password(
            principal, PasswordCredentials(login="alice", password="pw-1")
        )

    else:
        seed_password_account(
            ctx.deps.provide(MockStateDepKey),
            login="alice",
            password="pw-1",
            principal_id=principal,
        )

    return await run_operation(
        build_authn_registry(SPEC).freeze(),
        NS.key(AuthnKernelOp.PASSWORD_LOGIN),
        AuthnLoginRequestDTO(login="alice", password="pw-1"),
        ctx,
    )


async def _bound(ctx: ExecutionContext, response: AuthnTokenResponseDTO) -> AuthnIdentity:
    if response.access_token is None:
        raise AssertionError("no access token")

    result = await ctx.authn.authn(SPEC).authenticate_with_token(
        AccessTokenCredentials(token=response.access_token)
    )

    return result.identity


async def _guard(ctx: ExecutionContext, identity: AuthnIdentity, **kwargs: Any) -> None:
    metadata = InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4())

    with ctx.inv_ctx.bind(metadata=metadata, authn=identity):
        await RecentAuthRequired(**kwargs)(ctx)(None)


# ....................... #


@STACKS
async def test_login_stamps_the_context_and_refresh_and_switch_copy_it(on_mock: bool) -> None:
    ctx = mock_authn_context() if on_mock else identity_authn_context()
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        login = await _login(ctx, on_mock=on_mock)
        first = await _bound(ctx, login)

        assert first.context is not None
        assert first.context.amr == frozenset({"pwd"})
        assert first.context.auth_time == _T0
        assert first.context.session_id is not None

        clock.instant += timedelta(hours=1)

        if login.refresh_token is None:
            raise AssertionError("no refresh token")

        refreshed = await run_operation(
            build_authn_registry(SPEC).freeze(),
            NS.key(AuthnKernelOp.REFRESH_TOKENS),
            AuthnRefreshRequestDTO(refresh_token=login.refresh_token),
            ctx,
        )
        second = await _bound(ctx, refreshed)

        clock.instant += timedelta(hours=1)
        switched = await SwitchTenant(
            resolver=lambda: second,
            tenant_resolver=_AnyTenant(),
            token_lifecycle=ctx.authn.token_lifecycle(SPEC),
        )(TenantSwitchRequestDTO(id=uuid4()))
        third = await _bound(ctx, switched)

    for later in (second, third):
        assert later.context is not None
        assert later.context.amr == frozenset({"pwd"})
        assert later.context.auth_time == _T0

    sessions = {first.context.session_id, second.context.session_id, third.context.session_id}  # type: ignore[union-attr]
    assert len(sessions) == 3


@STACKS
async def test_the_step_up_guard_reads_the_bound_context(on_mock: bool) -> None:
    ctx = mock_authn_context() if on_mock else identity_authn_context()
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        identity = await _bound(ctx, await _login(ctx, on_mock=on_mock))

        await _guard(ctx, identity, max_age=timedelta(minutes=5), amr=frozenset({"pwd"}))

        with pytest.raises(CoreException) as other_method:
            await _guard(ctx, identity, max_age=timedelta(minutes=5), amr=frozenset({"otp"}))

        clock.instant += timedelta(minutes=5, seconds=1)

        with pytest.raises(CoreException) as stale:
            await _guard(ctx, identity, max_age=timedelta(minutes=5))

    assert other_method.value.code == "insufficient_user_authentication"
    assert stale.value.code == "insufficient_user_authentication"
