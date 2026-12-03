"""``AuthnDepsModule(source_limit=...)`` and ``MockDepsModule(source_limit=...)``: one limiter
per module, shared by every route and the application's own checks."""

from __future__ import annotations

from ipaddress import ip_address
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.authn import (
    AuthnSpec,
    PasswordCredentials,
    SourceLimitDepKey,
    VerifiedAssertion,
)
from forze.application.contracts.counter import CounterDepKey
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import Deps, ExecutionContext
from forze.application.execution.context import InvocationMetadata, InvocationSurface
from forze.application.integrations.authn import LockoutConfig, SourceLimitConfig
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.testing.context import frozen_deps_from_deps
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig
from forze_identity.authn.execution.deps import deps as deps_module
from forze_identity.authn.services import PasswordConfig
from forze_mock import MockDepsModule, MockStateDepKey
from forze_mock.adapters.counter import MockCounterAdapter
from forze_mock.adapters.identity import seed_password_account
from forze_mock.execution.factories import ConfigurableMockCounter

pytestmark = pytest.mark.unit

# ----------------------- #

PRINCIPAL = uuid4()
ADDRESS = ip_address("198.51.100.7")
KERNEL = AuthnKernelConfig(
    access_token_secret=b"k" * 32,
    refresh_token_pepper=b"p" * 32,
    password=PasswordConfig(time_cost=1, memory_cost=8, parallelism=1),
)
BAD = PasswordCredentials(login="alice", password="nope")


class _Verifier:
    async def verify_password(self, credentials: PasswordCredentials) -> VerifiedAssertion:
        if credentials.password != "pw-1":
            raise exc.authentication("Invalid login or password", code="invalid_credentials")

        return VerifiedAssertion(issuer="test", subject=str(PRINCIPAL))


def _verifier(ctx: object, spec: object) -> _Verifier:
    return _Verifier()


def _spec(route: str) -> AuthnSpec:
    return AuthnSpec(name=route, enabled_methods=frozenset({"password"}))


def _context(*, counter: Any = None, **module: Any) -> ExecutionContext:
    mock = MockDepsModule()
    deps = AuthnDepsModule(
        kernel=KERNEL,
        authn={"a": frozenset({"password"}), "b": frozenset({"password"})},
        password_verifiers={"a": _verifier, "b": _verifier},
        eligibility="allow_all",
        **module,
    )().merge(
        Deps.plain(
            {
                MockStateDepKey: mock.state,
                CounterDepKey: counter or ConfigurableMockCounter(module=mock),
            }
        )
    )

    # Nothing cached: the budget must live in the module, not in a resolved port.
    return ExecutionContext(deps=frozen_deps_from_deps(deps), cache_ports=False)


async def _code(call: Any) -> str | None:
    try:
        await call
    except CoreException as error:
        return error.code

    return None


# ....................... #


async def test_every_route_and_the_application_share_one_budget() -> None:
    ctx = _context(source_limit=SourceLimitConfig(threshold=3))

    with ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await _code(ctx.authn.authn(_spec("a")).authenticate_with_password(BAD)) == (
            "invalid_credentials"
        )
        assert await _code(ctx.authn.authn(_spec("b")).authenticate_with_password(BAD)) == (
            "invalid_credentials"
        )

        limiter = ctx.deps.provide(SourceLimitDepKey)(ctx)

        async with limiter.attempt(ctx.inv_ctx.get_client_address()) as attempt:
            attempt.fail()

        assert await _code(ctx.authn.authn(_spec("a")).authenticate_with_password(BAD)) == (
            "source_limited"
        )


async def test_the_counter_route_keeps_sources_in_the_counter() -> None:
    ctx = _context(
        source_limit=SourceLimitConfig(threshold=1),
        source_limit_counter_route="authn_source_limit",
    )

    with ctx.inv_ctx.bind_client_address(ADDRESS):
        await _code(ctx.authn.authn(_spec("a")).authenticate_with_password(BAD))

    counters = ctx.deps.provide(MockStateDepKey).counters

    assert [value for key, value in counters.items() if "authn_source:" in str(key[1])] == [1]


async def test_a_tenant_aware_counter_route_is_refused() -> None:
    def tenant_aware(ctx: object, spec: Any) -> MockCounterAdapter:
        return MockCounterAdapter(
            state=MockDepsModule().state,
            namespace=str(spec.name),
            tenant_aware=True,
            tenant_provider=lambda: TenantIdentity(tenant_id=UUID(int=1)),
        )

    ctx = _context(
        counter=tenant_aware,
        source_limit=SourceLimitConfig(),
        source_limit_counter_route="authn_source_limit",
    )

    with pytest.raises(CoreException) as refused:
        ctx.authn.authn(_spec("a"))

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "source_limit_route_tenant_aware"


@pytest.mark.parametrize("module", [AuthnDepsModule, MockDepsModule])
def test_a_route_without_a_config_is_refused(module: Any) -> None:
    with pytest.raises(CoreException) as refused:
        module(source_limit_counter_route="authn_source_limit")

    assert refused.value.code == "source_limit_route_without_config"


async def test_a_check_on_http_without_an_address_warns_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warnings: list[str] = []
    monkeypatch.setattr(
        deps_module,
        "logger",
        SimpleNamespace(warning=lambda event, **extras: warnings.append(event)),
    )
    deps_module._warn_http_check_without_address.cache_clear()  # pyright: ignore[reportPrivateUsage]
    ctx = _context(source_limit=SourceLimitConfig())
    metadata = InvocationMetadata(
        execution_id=uuid4(), correlation_id=uuid4(), surface=InvocationSurface.HTTP
    )

    await _code(ctx.authn.authn(_spec("a")).authenticate_with_password(BAD))
    assert warnings == [], "no warning outside the http surface"

    with ctx.inv_ctx.bind_metadata(metadata=metadata):
        await _code(ctx.authn.authn(_spec("a")).authenticate_with_password(BAD))
        await _code(ctx.authn.authn(_spec("b")).authenticate_with_password(BAD))

    assert warnings == ["authn.source_limit.no_client_address"]


async def test_the_lockout_pairs_only_with_a_source_limit() -> None:
    ctx = _context(lockout=LockoutConfig(threshold=1), source_limit=SourceLimitConfig())

    with ctx.inv_ctx.bind_client_address(ADDRESS):
        await _code(ctx.authn.authn(_spec("a")).authenticate_with_password(BAD))

    # A stranger's lock on its own pair leaves another source's login open.
    with ctx.inv_ctx.bind_client_address(ip_address("203.0.113.9")):
        assert await _code(
            ctx.authn.authn(_spec("a")).authenticate_with_password(
                PasswordCredentials(login="alice", password="pw-1")
            )
        ) is None


# ....................... #


def test_a_module_with_only_a_source_limit_registers_the_limiter() -> None:
    # An app limiting its own checks, such as a key unlock, wires no authn route.
    deps = AuthnDepsModule(source_limit=SourceLimitConfig())()
    ctx = ExecutionContext(deps=frozen_deps_from_deps(deps), cache_ports=False)

    assert ctx.deps.exists(SourceLimitDepKey)


async def test_the_mock_refuses_with_the_same_code() -> None:
    module = MockDepsModule(source_limit=SourceLimitConfig(threshold=1))
    seed_password_account(module.state, login="alice", password="pw-1", principal_id=PRINCIPAL)
    ctx = ExecutionContext(deps=frozen_deps_from_deps(module()), cache_ports=False)
    spec = AuthnSpec(name="main", enabled_methods=frozenset({"password"}))

    with ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await _code(ctx.authn.authn(spec).authenticate_with_password(BAD)) != (
            "source_limited"
        )
        assert await _code(ctx.authn.authn(spec).authenticate_with_password(BAD)) == (
            "source_limited"
        )

    assert ctx.deps.exists(SourceLimitDepKey)
