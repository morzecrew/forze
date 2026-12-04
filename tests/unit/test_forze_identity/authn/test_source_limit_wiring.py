"""``AuthnDepsModule(source_limit=...)`` and ``MockDepsModule(source_limit=...)``: one limiter
per module, shared by every route and the application's own checks."""

from __future__ import annotations

from datetime import UTC, datetime
from ipaddress import ip_address
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.authn import (
    AuthnIdentity,
    AuthnSpec,
    PasswordCredentials,
    SourceLimitDepKey,
    VerifiedAssertion,
    login_digest,
)
from forze.application.contracts.counter import CounterDepKey
from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import Deps, ExecutionContext
from forze.application.execution.context import InvocationMetadata, InvocationSurface
from forze.application.integrations.authn import LockoutConfig, SourceLimitConfig
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze.testing.context import frozen_deps_from_deps
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig
from forze_identity.authn.application.specs import password_account_spec
from forze_identity.authn.domain.models.account import CreatePasswordAccountCmd
from forze_identity.authn.execution.deps import deps as deps_module
from forze_identity.authn.services import PasswordConfig, PasswordService
from forze_mock import MockDepsModule, MockStateDepKey
from forze_mock.adapters.counter import MockCounterAdapter
from forze_mock.adapters.identity import seed_password_account
from forze_mock.execution.factories import ConfigurableMockCounter, ConfigurableMockDocument

pytestmark = pytest.mark.unit

# ----------------------- #

PRINCIPAL = uuid4()
T0 = datetime(2026, 6, 12, 12, 1, tzinfo=UTC)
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


def _context(*, counter: Any = None, accounts: bool = False, **module: Any) -> ExecutionContext:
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

    if accounts:
        document = ConfigurableMockDocument(module=mock)
        deps = deps.merge(
            Deps.routed(
                {
                    DocumentQueryDepKey: {password_account_spec.name: document},
                    DocumentCommandDepKey: {password_account_spec.name: document},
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


# ....................... #
# The current-password check of a password change counts where a login with the call's address
# counts the login alone: its backstop.

LIMITS: dict[str, Any] = {
    "lockout": LockoutConfig(threshold=5),
    "source_limit": SourceLimitConfig(login_backstop=LockoutConfig(threshold=2)),
}
SOURCES = [ip_address(f"203.0.113.{n}") for n in range(1, 5)]
PLANES = pytest.mark.parametrize("plane", ["identity", "mock"])


async def _plane(plane: str, **module: Any) -> tuple[ExecutionContext, AuthnSpec]:
    """A context whose route logs ``alice`` in with ``pw-1`` and changes her password."""

    if plane == "mock":
        mock = MockDepsModule(**module)
        seed_password_account(mock.state, login="alice", password="pw-1", principal_id=PRINCIPAL)
        ctx = ExecutionContext(deps=frozen_deps_from_deps(mock()), cache_ports=False)

        return ctx, AuthnSpec(name="main", enabled_methods=frozenset({"password"}))

    ctx = _context(
        accounts=True,
        password_lifecycle={"a"},
        revoke_sessions_on_password_change=False,
        **module,
    )
    await ctx.doc.command(password_account_spec).create(
        CreatePasswordAccountCmd(
            principal_id=PRINCIPAL,
            username="alice",
            password_hash=PasswordService(config=KERNEL.password).hash_password_sync("pw-1"),
        )
    )

    return ctx, _spec("a")


async def _outcome(call: Any) -> str | None:
    """``None`` for a pass, ``"wrong"`` for a wrong password, else the refusal's code."""

    try:
        await call
    except CoreException as error:
        return "wrong" if error.kind is ExceptionKind.AUTHENTICATION else error.code

    return None


async def _change(ctx: ExecutionContext, spec: AuthnSpec, current: str) -> str | None:
    lifecycle = ctx.authn.password_lifecycle(spec)

    return await _outcome(
        lifecycle.change_password(AuthnIdentity(principal_id=PRINCIPAL), current, "pw-2")
    )


async def _login(ctx: ExecutionContext, spec: AuthnSpec, password: str) -> str | None:
    credentials = PasswordCredentials(login="alice", password=password)

    return await _outcome(ctx.authn.authn(spec).authenticate_with_password(credentials))


@PLANES
async def test_failed_logins_from_many_sources_lock_the_password_change(plane: str) -> None:
    ctx, spec = await _plane(plane, **LIMITS)

    for source in SOURCES[:2]:
        with ctx.inv_ctx.bind_client_address(source):
            assert await _login(ctx, spec, "nope") == "wrong"

    with ctx.inv_ctx.bind_client_address(SOURCES[2]):
        assert await _change(ctx, spec, "pw-1") == "login_locked"


@PLANES
async def test_wrong_current_passwords_count_toward_the_login_backstop(plane: str) -> None:
    ctx, spec = await _plane(plane, **LIMITS)

    with ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await _change(ctx, spec, "nope") == "wrong"
        assert await _change(ctx, spec, "nope") == "wrong"
        assert await _change(ctx, spec, "pw-1") == "login_locked"

    with ctx.inv_ctx.bind_client_address(SOURCES[0]):
        assert await _login(ctx, spec, "pw-1") == "login_locked"


@PLANES
async def test_a_passed_password_change_never_resets_the_backstop(plane: str) -> None:
    ctx, spec = await _plane(plane, **LIMITS)

    with ctx.inv_ctx.bind_client_address(SOURCES[0]):
        assert await _login(ctx, spec, "nope") == "wrong"

    with ctx.inv_ctx.bind_client_address(SOURCES[1]):
        assert await _change(ctx, spec, "pw-1") is None

    with ctx.inv_ctx.bind_client_address(SOURCES[2]):
        assert await _login(ctx, spec, "nope") == "wrong"

    with ctx.inv_ctx.bind_client_address(SOURCES[3]):
        assert await _login(ctx, spec, "pw-1") == "login_locked"


@PLANES
async def test_without_an_address_the_password_change_counts_as_before(plane: str) -> None:
    counters: list[dict[Any, Any]] = []

    with bind_time_source(FrozenTimeSource(T0)):
        for module in ({"lockout": LIMITS["lockout"]}, LIMITS):
            ctx, spec = await _plane(plane, **module)

            assert await _change(ctx, spec, "nope") == "wrong"
            assert await _change(ctx, spec, "pw-1") is None
            assert await _change(ctx, spec, "nope") == "wrong"

            counters.append(dict(ctx.deps.provide(MockStateDepKey).counters))

    assert counters[0] == counters[1]
    assert [key for key in counters[0] if login_digest("alice") in str(key)], "the bare key"
