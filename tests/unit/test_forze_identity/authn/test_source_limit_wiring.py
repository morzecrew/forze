"""``AuthnDepsModule(source_limit=...)`` and ``MockDepsModule(source_limit=...)``: one limiter
per module, shared by every route and the application's own checks."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEventKind,
    AuthnIdentity,
    AuthnResult,
    AuthnSpec,
    MfaDepKey,
    MfaPolicy,
    PasswordCredentials,
    PasswordFactor,
    SourceLimitDepKey,
    TotpEnrolment,
    TotpFactor,
    TotpLifecycleDepKey,
    VerifiedAssertion,
    login_digest,
    principal_digest,
)
from forze.application.contracts.counter import CounterDepKey, CounterSpec
from forze.application.contracts.crypto import KeyringDepKey
from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import Deps, ExecutionContext
from forze.application.execution.context import InvocationMetadata, InvocationSurface
from forze.application.integrations.authn import (
    LOCKOUT_COUNTER_ROUTE,
    ConfigurableSourceLimit,
    LockoutConfig,
    LoginLockoutGuard,
    SourceLimitConfig,
    SourceLimiter,
)
from forze.application.integrations.authn import lockout as lockout_module
from forze.application.integrations.authn.source_limit import is_familiar, pair_lockout_key
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import FrozenTimeSource, bind_time_source, utcnow
from forze.testing.context import frozen_deps_from_deps
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig
from forze_identity.authn.adapters import mfa as mfa_module
from forze_identity.authn.application.specs import (
    challenge_spec,
    password_account_spec,
    session_spec,
    totp_credential_spec,
)
from forze_identity.authn.domain.models.account import CreatePasswordAccountCmd
from forze_identity.authn.execution.deps import deps as deps_module
from forze_identity.authn.services import PasswordConfig, PasswordService, TotpConfig
from forze_mock import MockDepsModule, MockStateDepKey
from forze_mock.adapters.counter import MockCounterAdapter
from forze_mock.adapters.events import RecordingAuthnEventSink
from forze_mock.adapters.identity import seed_password_account
from forze_mock.execution.factories import ConfigurableMockCounter, ConfigurableMockDocument
from tests.support.knowledge_factor import AppKnowledge
from tests.support.second_factor_conformance import code_for, first_factor, keyring, wrong_code

pytestmark = pytest.mark.unit

# ----------------------- #

PRINCIPAL = uuid4()
T0 = datetime(2026, 6, 12, 12, 1, tzinfo=UTC)
ADDRESS = ip_address("198.51.100.7")
KERNEL = AuthnKernelConfig(
    access_token_secret=b"k" * 32,
    refresh_token_pepper=b"p" * 32,
    challenge_token_pepper=b"c" * 32,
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
        names = (
            password_account_spec.name,
            session_spec.name,
            challenge_spec.name,
            totp_credential_spec.name,
        )
        deps = deps.merge(
            Deps.routed(
                {
                    DocumentQueryDepKey: dict.fromkeys(names, document),
                    DocumentCommandDepKey: dict.fromkeys(names, document),
                }
            )
        ).merge(Deps.plain({KeyringDepKey: keyring()}))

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


def test_a_route_beside_a_shared_limiter_is_refused() -> None:
    with pytest.raises(CoreException) as refused:
        AuthnDepsModule(
            source_limit=ConfigurableSourceLimit(config=SourceLimitConfig()),
            source_limit_counter_route="authn_source_limit",
        )

    assert refused.value.code == "source_limit_route_with_limiter"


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
# A password re-check counts where a login with the call's address counts the login alone: its
# backstop. The current-password check of a password change, reauthentication and the password
# factor of a multi-factor login.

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
        token_lifecycle={"a"},
        reauthentication={"a"},
        # A multi-factor route needs TOTP or passkeys wired; its tickets here list the password.
        mfa={"a"},
        totp={"a"},
        totp_config=TotpConfig(issuer="Forze"),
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


async def _reauthenticate(ctx: ExecutionContext, spec: AuthnSpec, password: str) -> str | None:
    identity = AuthnIdentity(principal_id=PRINCIPAL, context=AuthnContext(session_id="sid-1"))
    port = ctx.authn.reauthentication(spec)

    return await _outcome(port.reauthenticate(identity, PasswordFactor(password=password)))


@PLANES
async def test_failed_logins_from_many_sources_lock_reauthentication(plane: str) -> None:
    ctx, spec = await _plane(plane, **LIMITS)

    for source in SOURCES[:2]:
        with ctx.inv_ctx.bind_client_address(source):
            assert await _login(ctx, spec, "nope") == "wrong"

    with ctx.inv_ctx.bind_client_address(SOURCES[2]):
        assert await _reauthenticate(ctx, spec, "pw-1") == "login_locked"


@PLANES
async def test_wrong_reauthentications_count_toward_the_login_backstop(plane: str) -> None:
    ctx, spec = await _plane(plane, **LIMITS)

    with ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await _reauthenticate(ctx, spec, "nope") == "wrong"
        assert await _reauthenticate(ctx, spec, "nope") == "wrong"
        assert await _reauthenticate(ctx, spec, "pw-1") == "login_locked"

    with ctx.inv_ctx.bind_client_address(SOURCES[0]):
        assert await _login(ctx, spec, "pw-1") == "login_locked"


@PLANES
async def test_a_passed_reauthentication_never_resets_the_backstop(plane: str) -> None:
    ctx, spec = await _plane(plane, **LIMITS)

    with ctx.inv_ctx.bind_client_address(SOURCES[0]):
        assert await _login(ctx, spec, "nope") == "wrong"

    with ctx.inv_ctx.bind_client_address(SOURCES[1]):
        assert await _reauthenticate(ctx, spec, "pw-1") is None

    with ctx.inv_ctx.bind_client_address(SOURCES[2]):
        assert await _login(ctx, spec, "nope") == "wrong"

    with ctx.inv_ctx.bind_client_address(SOURCES[3]):
        assert await _login(ctx, spec, "pw-1") == "login_locked"


@PLANES
async def test_without_an_address_reauthentication_counts_as_before(plane: str) -> None:
    counters: list[dict[Any, Any]] = []

    with bind_time_source(FrozenTimeSource(T0)):
        for module in ({"lockout": LIMITS["lockout"]}, LIMITS):
            ctx, spec = await _plane(plane, **module)

            assert await _reauthenticate(ctx, spec, "nope") == "wrong"
            assert await _reauthenticate(ctx, spec, "pw-1") is None
            assert await _reauthenticate(ctx, spec, "nope") == "wrong"

            counters.append(dict(ctx.deps.provide(MockStateDepKey).counters))

    assert counters[0] == counters[1]
    assert [key for key in counters[0] if login_digest("alice") in str(key)], "the bare key"


# The mock has no multi-factor login: these run on the identity plane alone. A password second
# factor follows a passkey, whose own key the ticket carries; the spec is a passkey route's, the
# only kind that offers a password second factor.

MFA_SPEC = AuthnSpec(
    name="a",
    enabled_methods=frozenset({"webauthn"}),
    mfa=MfaPolicy(mode="optional", factors=frozenset({"password", "totp"})),
)


async def _second_password(ctx: ExecutionContext, password: str) -> str | None:
    mfa = ctx.deps.resolve_configurable(ctx, MfaDepKey, MFA_SPEC, route="a")
    passkey = AuthnContext(amr=frozenset({"hwk"}), auth_time=T0)
    pending = await mfa.begin(
        AuthnResult(identity=AuthnIdentity(principal_id=PRINCIPAL, context=passkey)),
        lockout_key="passkey-key",
    )

    if pending is None:
        raise AssertionError("expected a ticket")

    return await _outcome(mfa.verify(pending.ticket, PasswordFactor(password=password)))


async def test_failed_logins_from_many_sources_lock_a_second_factor_password() -> None:
    ctx, spec = await _plane("identity", **LIMITS)

    with bind_time_source(FrozenTimeSource(T0)):
        for source in SOURCES[:2]:
            with ctx.inv_ctx.bind_client_address(source):
                assert await _login(ctx, spec, "nope") == "wrong"

        with ctx.inv_ctx.bind_client_address(SOURCES[2]):
            assert await _second_password(ctx, "pw-1") == "login_locked"


async def test_wrong_second_factor_passwords_count_toward_the_login_backstop() -> None:
    ctx, spec = await _plane("identity", **LIMITS)

    with bind_time_source(FrozenTimeSource(T0)):
        with ctx.inv_ctx.bind_client_address(ADDRESS):
            assert await _second_password(ctx, "nope") == "wrong"
            assert await _second_password(ctx, "nope") == "wrong"
            assert await _second_password(ctx, "pw-1") == "login_locked"

        with ctx.inv_ctx.bind_client_address(SOURCES[0]):
            assert await _login(ctx, spec, "pw-1") == "login_locked"


async def test_a_passed_second_factor_password_never_resets_the_backstop() -> None:
    ctx, spec = await _plane("identity", **LIMITS)

    with bind_time_source(FrozenTimeSource(T0)):
        with ctx.inv_ctx.bind_client_address(SOURCES[0]):
            assert await _login(ctx, spec, "nope") == "wrong"

        with ctx.inv_ctx.bind_client_address(SOURCES[1]):
            assert await _second_password(ctx, "pw-1") is None

        with ctx.inv_ctx.bind_client_address(SOURCES[2]):
            assert await _login(ctx, spec, "nope") == "wrong"

        with ctx.inv_ctx.bind_client_address(SOURCES[3]):
            assert await _login(ctx, spec, "pw-1") == "login_locked"


async def test_without_an_address_a_second_factor_password_counts_as_before() -> None:
    counters: list[dict[Any, Any]] = []

    with bind_time_source(FrozenTimeSource(T0)):
        for module in ({"lockout": LIMITS["lockout"]}, LIMITS):
            ctx, _ = await _plane("identity", **module)

            assert await _second_password(ctx, "nope") == "wrong"
            assert await _second_password(ctx, "pw-1") is None
            assert await _second_password(ctx, "nope") == "wrong"

            counters.append(dict(ctx.deps.provide(MockStateDepKey).counters))

    assert counters[0] == counters[1]
    assert [key for key in counters[0] if login_digest("alice") in str(key)], "the bare key"


@pytest.mark.parametrize("check", ["reauthenticate", "second_factor"])
async def test_a_failing_knowledge_factor_counts_toward_the_login_backstop(check: str) -> None:
    # A check that errors is counted as a wrong password, then raised as it is.
    broken = AppKnowledge(secret="pw-1", names=("alice",), error=ValueError("MAC check failed"))
    ctx, spec = await _plane(
        "identity", knowledge_factors={"a": lambda ctx, spec: broken}, **LIMITS
    )

    with bind_time_source(FrozenTimeSource(T0)):
        with ctx.inv_ctx.bind_client_address(ADDRESS):
            for _ in range(2):
                with pytest.raises(ValueError):
                    if check == "reauthenticate":
                        await _reauthenticate(ctx, spec, "pw-1")
                    else:
                        await _second_password(ctx, "pw-1")

        with ctx.inv_ctx.bind_client_address(SOURCES[0]):
            assert await _login(ctx, spec, "pw-1") == "login_locked"


# ....................... #
# Every check beyond the login runs under the same source limit: the current-password check of a
# password change, reauthentication (a password or a code), the TOTP confirmation and a second
# factor (a password after a passkey, or a code after a password). The source comes first, then
# the lockout gate, then the check. A wrong credential keeps its unit; a pass, a lockout refusal
# and an infrastructure error give theirs back.

LIMITED: dict[str, Any] = {
    "lockout": LockoutConfig(threshold=5),
    "source_limit": SourceLimitConfig(threshold=3),
}
CHECKS: dict[str, tuple[str, ...]] = {
    "password_change": ("identity", "mock"),
    "reauthenticate": ("identity", "mock"),
    "reauthenticate_code": ("identity",),
    "totp_confirmation": ("identity",),
    "second_factor_password": ("identity",),
    "second_factor_code": ("identity",),
}
"""Each check P2 wraps, and the planes that have it: the mock has no TOTP and no multi-factor
login."""

STAGES = {
    "password_change": "password_change",
    "reauthenticate": "reauthenticate",
    "reauthenticate_code": "reauthenticate",
    "totp_confirmation": "totp_confirmation",
    "second_factor_password": "second_factor",
    "second_factor_code": "second_factor",
}
EVERY_CHECK = pytest.mark.parametrize(
    ("check", "plane"), [(check, plane) for check, planes in CHECKS.items() for plane in planes]
)

# A password route that asks for a code after the password: the route the identity plane's
# ``_plane`` registers, with a multi-factor policy.
CODE_SPEC = AuthnSpec(
    name="a",
    enabled_methods=frozenset({"password"}),
    mfa=MfaPolicy(mode="optional", factors=frozenset({"totp"})),
)


@pytest.fixture
def clock() -> Iterator[FrozenTimeSource]:
    clock = FrozenTimeSource(T0)

    with bind_time_source(clock):
        yield clock


def _totp(ctx: ExecutionContext) -> Any:
    return ctx.deps.resolve_configurable(ctx, TotpLifecycleDepKey, CODE_SPEC, route="a")


async def _enrol(ctx: ExecutionContext) -> TotpEnrolment:
    """Enrol alice's TOTP, confirmed with the code of the current step."""

    totp = _totp(ctx)
    identity = AuthnIdentity(principal_id=PRINCIPAL)
    enrolment = await totp.begin_enrolment(identity)
    await totp.confirm_enrolment(identity, enrolment.enrolment_id, code_for(enrolment, utcnow()))

    return enrolment


async def _confirm(ctx: ExecutionContext, *, right: bool) -> str | None:
    totp = _totp(ctx)
    identity = AuthnIdentity(principal_id=PRINCIPAL)
    enrolment = await totp.begin_enrolment(identity)
    now = utcnow()
    code = code_for(enrolment, now) if right else wrong_code(enrolment.secret, now)

    return await _outcome(totp.confirm_enrolment(identity, enrolment.enrolment_id, code))


@attrs.define
class _Check:
    """One kind of credential check on a context, run right or wrong. Where it reads a code,
    alice's TOTP is enrolled first, with no address."""

    name: str
    ctx: ExecutionContext
    spec: AuthnSpec
    clock: FrozenTimeSource
    enrolment: TotpEnrolment | None = None

    async def prepare(self) -> _Check:
        if self.name.endswith("_code"):
            self.enrolment = await _enrol(self.ctx)

        return self

    def _code(self, *, right: bool) -> str:
        if self.enrolment is None:
            raise AssertionError("no TOTP enrolled")

        # Each code is checked at a later step than the last one accepted.
        self.clock.instant += timedelta(seconds=30)

        if right:
            return code_for(self.enrolment, self.clock.instant)

        return wrong_code(self.enrolment.secret, self.clock.instant)

    async def __call__(self, *, right: bool) -> str | None:
        password = "pw-1" if right else "nope"

        if self.name == "password_change":
            return await _change(self.ctx, self.spec, password)

        if self.name == "reauthenticate":
            return await _reauthenticate(self.ctx, self.spec, password)

        if self.name == "second_factor_password":
            return await _second_password(self.ctx, password)

        if self.name == "totp_confirmation":
            return await _confirm(self.ctx, right=right)

        code = TotpFactor(code=self._code(right=right))

        if self.name == "reauthenticate_code":
            identity = AuthnIdentity(principal_id=PRINCIPAL, context=AuthnContext(session_id="s"))
            port = self.ctx.authn.reauthentication(CODE_SPEC)

            return await _outcome(port.reauthenticate(identity, code))

        mfa = self.ctx.deps.resolve_configurable(self.ctx, MfaDepKey, CODE_SPEC, route="a")
        pending = await mfa.begin(first_factor(PRINCIPAL, T0), lockout_key=login_digest("alice"))

        if pending is None:
            raise AssertionError("expected a ticket")

        return await _outcome(mfa.verify(pending.ticket, code))


def _recording(ctx: ExecutionContext, spec: AuthnSpec) -> RecordingAuthnEventSink:
    return RecordingAuthnEventSink(state=ctx.deps.provide(MockStateDepKey))


async def _prepared(
    check: str, plane: str, clock: FrozenTimeSource, *, record: bool = False, **module: Any
) -> _Check:
    if record:
        module["authn_events" if plane == "mock" else "events"] = (
            True if plane == "mock" else _recording
        )

    ctx, spec = await _plane(plane, **module)

    return await _Check(check, ctx, spec, clock).prepare()


def _limiter(ctx: ExecutionContext) -> SourceLimiter:
    return cast("SourceLimiter", ctx.deps.provide(SourceLimitDepKey)(ctx))


async def _reserved(ctx: ExecutionContext, address: Any = ADDRESS) -> int:
    """The units *address*'s source holds in the current window."""

    limiter = _limiter(ctx)
    bucket = int(utcnow().timestamp() // limiter.config.window.total_seconds())

    return await limiter.counter.incr(0, suffix=f"authn_source:{limiter.source(address)}:{bucket}")


def _gate(monkeypatch: pytest.MonkeyPatch, ctx: ExecutionContext, answer: Any) -> list[int]:
    """Answer every lockout gate with *answer*, recording the source's units at each read."""

    during: list[int] = []

    async def locked_until(self: LoginLockoutGuard, key: str) -> datetime | None:
        during.append(await _reserved(ctx))

        return answer()

    monkeypatch.setattr(LoginLockoutGuard, "locked_until", locked_until)

    return during


def _lockout_reads(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    reads: list[str] = []
    real = LoginLockoutGuard.locked_until

    async def locked_until(self: LoginLockoutGuard, key: str) -> datetime | None:
        reads.append(key)

        return await real(self, key)

    monkeypatch.setattr(LoginLockoutGuard, "locked_until", locked_until)

    return reads


async def _failures(ctx: ExecutionContext, key: str) -> int:
    """Failures on the lockout key *key* in the current window."""

    counter = ctx.counter(CounterSpec(name=LOCKOUT_COUNTER_ROUTE))
    guard = LoginLockoutGuard(counter=counter)

    return await counter.incr(0, suffix=guard._suffix(key))  # pyright: ignore[reportPrivateUsage]


@EVERY_CHECK
async def test_a_wrong_check_keeps_its_unit_and_a_pass_gives_its_back(
    check: str, plane: str, clock: FrozenTimeSource
) -> None:
    run = await _prepared(check, plane, clock, **LIMITED)

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await run(right=False) == "wrong"
        assert await _reserved(run.ctx) == 1

        assert await run(right=True) is None
        assert await _reserved(run.ctx) == 1


@EVERY_CHECK
async def test_a_source_over_its_limit_is_refused_before_the_lockout_and_the_check(
    check: str, plane: str, clock: FrozenTimeSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = await _prepared(check, plane, clock, **LIMITED)

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        for _ in range(3):
            assert await run(right=False) == "wrong"

        reads = _lockout_reads(monkeypatch)

        assert await run(right=True) == "source_limited"

    assert reads == [], "a source over its limit reads no lockout counter"


@EVERY_CHECK
async def test_a_lockout_refusal_gives_the_unit_back(
    check: str, plane: str, clock: FrozenTimeSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = await _prepared(check, plane, clock, **LIMITED)
    during = _gate(monkeypatch, run.ctx, lambda: utcnow() + timedelta(minutes=5))

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await run(right=True) == "login_locked"
        assert await _reserved(run.ctx) == 0

    assert during and set(during) == {1}, "the unit was reserved while the gate ran"


@EVERY_CHECK
async def test_an_infrastructure_error_gives_the_unit_back(
    check: str, plane: str, clock: FrozenTimeSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    def down() -> None:
        raise exc.infrastructure("Counter store unavailable", code="counter_down")

    run = await _prepared(check, plane, clock, **LIMITED)
    during = _gate(monkeypatch, run.ctx, down)

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await run(right=True) == "counter_down"
        assert await _reserved(run.ctx) == 0

    assert during == [1]


@pytest.mark.parametrize("check", ["reauthenticate", "second_factor_password"])
async def test_a_knowledge_factor_outage_gives_the_unit_back(
    check: str, clock: FrozenTimeSource
) -> None:
    down = AppKnowledge(
        secret="pw-1",
        names=("alice",),
        error=exc.infrastructure("Key store unavailable", code="key_store_down"),
    )
    run = await _prepared(
        check, "identity", clock, knowledge_factors={"a": lambda ctx, spec: down}, **LIMITED
    )

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await run(right=True) == "key_store_down"
        assert await _reserved(run.ctx) == 0

    assert down.checked == [PRINCIPAL]


@pytest.mark.parametrize("check", ["reauthenticate", "second_factor_password"])
async def test_a_knowledge_factor_error_counted_as_a_wrong_password_keeps_its_unit(
    check: str, clock: FrozenTimeSource
) -> None:
    # The lockout counts a check that errors as a wrong password, so the source does too.
    broken = AppKnowledge(secret="pw-1", names=("alice",), error=ValueError("MAC check failed"))
    run = await _prepared(
        check, "identity", clock, knowledge_factors={"a": lambda ctx, spec: broken}, **LIMITED
    )

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        with pytest.raises(ValueError):
            await run(right=True)

        assert await _reserved(run.ctx) == 1


@EVERY_CHECK
async def test_without_an_address_the_check_counts_as_before(
    check: str, plane: str, clock: FrozenTimeSource
) -> None:
    counters: list[dict[Any, Any]] = []
    # Over a counter route, so a reservation would show in the mock counters.
    limited = {**LIMITED, "source_limit_counter_route": "authn_source_limit"}

    for module in ({"lockout": LIMITED["lockout"]}, limited):
        clock.instant = T0
        run = await _prepared(check, plane, clock, **module)

        assert await run(right=False) == "wrong"
        assert await run(right=False) == "wrong"
        assert await run(right=True) is None

        counters.append(dict(run.ctx.deps.provide(MockStateDepKey).counters))

    assert counters[0] == counters[1]


@pytest.mark.parametrize("check", ["totp_confirmation", "reauthenticate_code", "second_factor_code"])
async def test_a_code_still_counts_on_the_unpaired_principal_key(
    check: str, clock: FrozenTimeSource
) -> None:
    run = await _prepared(check, "identity", clock, **LIMITED)
    principal = principal_digest(PRINCIPAL)

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await run(right=False) == "wrong"

    assert await _failures(run.ctx, principal) == 1
    assert await _failures(run.ctx, pair_lockout_key(principal, _limiter(run.ctx).source(ADDRESS))) == 0


@EVERY_CHECK
async def test_a_refused_check_emits_source_limited(
    check: str, plane: str, clock: FrozenTimeSource
) -> None:
    run = await _prepared(
        check,
        plane,
        clock,
        record=True,
        lockout=LockoutConfig(),
        source_limit=SourceLimitConfig(threshold=1),
    )

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await run(right=False) == "wrong"
        assert await run(right=True) == "source_limited"

    events = run.ctx.deps.provide(MockStateDepKey).authn_events
    limited = [e for e in events if e.kind is AuthnEventKind.SOURCE_LIMITED]

    assert [(e.principal_id, dict(e.details)) for e in limited] == [
        (PRINCIPAL, {"stage": STAGES[check], "source": _limiter(run.ctx).source(ADDRESS)[:16]})
    ]


# ....................... #
# A ticket begun from an address counts on the first factor's pair, as the login from that
# address does, and the step completing the login resets the pair and marks it familiar.


async def test_wrong_second_factors_lock_the_login_from_their_source_alone(
    clock: FrozenTimeSource,
) -> None:
    run = await _prepared(
        "second_factor_code",
        "identity",
        clock,
        lockout=LockoutConfig(threshold=2),
        source_limit=SourceLimitConfig(),
    )

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await run(right=False) == "wrong"
        assert await run(right=False) == "wrong"
        assert await _login(run.ctx, run.spec, "pw-1") == "login_locked"

    with run.ctx.inv_ctx.bind_client_address(SOURCES[0]):
        assert await _login(run.ctx, run.spec, "pw-1") is None


async def test_the_completing_step_resets_the_ticket_pair_and_marks_it_familiar(
    clock: FrozenTimeSource,
) -> None:
    run = await _prepared(
        "second_factor_code",
        "identity",
        clock,
        lockout=LockoutConfig(threshold=3),
        source_limit=SourceLimitConfig(),
    )
    pair = pair_lockout_key(login_digest("alice"), _limiter(run.ctx).source(ADDRESS))
    counter = run.ctx.counter(CounterSpec(name=LOCKOUT_COUNTER_ROUTE))

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await run(right=False) == "wrong"
        assert await _failures(run.ctx, pair) == 1
        assert await _failures(run.ctx, login_digest("alice")) == 0
        assert not await is_familiar(counter, pair)

        assert await run(right=True) is None

    assert await _failures(run.ctx, pair) == 0
    assert await is_familiar(counter, pair)


async def test_a_passed_first_factor_leaves_the_ticket_pair_to_the_completing_step(
    clock: FrozenTimeSource,
) -> None:
    # A right password between wrong codes clears neither of them.
    run = await _prepared(
        "second_factor_code",
        "identity",
        clock,
        lockout=LockoutConfig(threshold=2),
        source_limit=SourceLimitConfig(),
    )

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await run(right=False) == "wrong"
        assert await _login(run.ctx, CODE_SPEC, "pw-1") is None
        assert await run(right=False) == "wrong"
        assert await _login(run.ctx, run.spec, "pw-1") == "login_locked"


async def test_a_login_completed_at_begin_resets_its_pair_and_marks_it_familiar(
    clock: FrozenTimeSource,
) -> None:
    ctx, _ = await _plane("identity", lockout=LockoutConfig(), source_limit=SourceLimitConfig())
    mfa = ctx.deps.resolve_configurable(ctx, MfaDepKey, MFA_SPEC, route="a")
    pair = pair_lockout_key("passkey-key", _limiter(ctx).source(ADDRESS))
    counter = ctx.counter(CounterSpec(name=LOCKOUT_COUNTER_ROUTE))
    await LoginLockoutGuard(counter=counter).record_failure(pair)
    # A passkey that verified its user is both factors.
    verified = AuthnContext(amr=frozenset({"hwk", "mfa"}), auth_time=T0)

    with ctx.inv_ctx.bind_client_address(ADDRESS):
        assert (
            await mfa.begin(
                AuthnResult(identity=AuthnIdentity(principal_id=PRINCIPAL, context=verified)),
                lockout_key="passkey-key",
            )
            is None
        )

    assert await _failures(ctx, pair) == 0
    assert await is_familiar(counter, pair)


# ....................... #
# A passed check's lockout bookkeeping (a key reset, a familiar mark) can run after the check
# spent something: a ticket, a recovery code, a stored credential, a new password. An outage
# there is logged and the check stands; any other error propagates.


def _failing_bookkeeping(monkeypatch: pytest.MonkeyPatch, error: CoreException) -> list[str]:
    """Make every key reset and familiar mark raise *error*; returns the warnings logged."""

    warnings: list[str] = []

    async def record_success(self: LoginLockoutGuard, key: str) -> None:
        raise error

    async def mark_familiar(*args: Any) -> None:
        raise error

    monkeypatch.setattr(LoginLockoutGuard, "record_success", record_success)
    monkeypatch.setattr(mfa_module, "mark_familiar", mark_familiar)
    monkeypatch.setattr(
        lockout_module,
        "_logger",
        SimpleNamespace(warning=lambda event, **extras: warnings.append(event)),
    )

    return warnings


@PLANES
async def test_an_outage_resetting_the_keys_still_changes_the_password(
    plane: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx, spec = await _plane(plane, lockout=LockoutConfig(threshold=5))
    warnings = _failing_bookkeeping(monkeypatch, exc.infrastructure("counter down"))

    assert await _change(ctx, spec, "pw-1") is None
    # The new password holds: the old one is now the wrong one.
    assert await _change(ctx, spec, "pw-1") == "wrong"
    assert len(warnings) == 1


@PLANES
async def test_any_other_error_resetting_the_keys_propagates(
    plane: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx, spec = await _plane(plane, lockout=LockoutConfig(threshold=5))
    error = exc.internal("a defect")
    _failing_bookkeeping(monkeypatch, error)

    assert await _change(ctx, spec, "pw-1") == error.code


async def test_an_outage_marking_the_pair_familiar_still_completes_the_login(
    clock: FrozenTimeSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = await _prepared("second_factor_code", "identity", clock, **LIMITED)
    warnings = _failing_bookkeeping(monkeypatch, exc.infrastructure("counter down"))

    with run.ctx.inv_ctx.bind_client_address(ADDRESS):
        assert await run(right=True) is None

    assert len(warnings) == 1
