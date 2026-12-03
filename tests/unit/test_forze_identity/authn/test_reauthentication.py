"""Reauthentication on the identity plane: a factor checked again, the session rotated.

The re-check replaces ``amr`` with the checked factor and stamps ``auth_time`` now. Failures
count on a lockout key per principal, which no login string shares. ``reissue_tokens`` rotates
the session the context names as a refresh would, so the old access token stops verifying and
the old refresh token answers as after a refresh. A token carrying ``sid`` alone reads as a
session-only context, and issuing writes that context as none.
"""

from __future__ import annotations

import asyncio
import secrets
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import attrs
import jwt
import pytest

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEvent,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnEventSink,
    AuthnIdentity,
    AuthnSpec,
    IssuedTokens,
    MfaPolicy,
    PasswordFactor,
    ReauthenticationDepKey,
    RecoveryCodeFactor,
    RefreshTokenCredentials,
    RefreshTokenReuseError,
    TotpFactor,
    login_digest,
    principal_digest,
)
from forze.application.integrations.authn import LockoutConfig, LoginLockoutGuard
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_identity.authn import AuthnDepsModule
from forze_identity.authn.adapters import PasswordAccountKnowledgeFactor, ReauthenticationAdapter
from forze_identity.authn.adapters.token_lifecycle import TokenLifecycleAdapter
from forze_identity.authn.application.specs import password_account_spec, session_spec
from forze_identity.authn.domain.models.account import (
    CreatePasswordAccountCmd,
    PasswordAccount,
    ReadPasswordAccount,
    UpdatePasswordAccountCmd,
)
from forze_identity.authn.domain.models.session import ReadSession, Session
from forze_identity.authn.execution import (
    ConfigurableReauthentication,
    build_authn_shared_services,
)
from forze_identity.authn.services import (
    AccessTokenService,
    Hs256Signer,
    PasswordConfig,
    PasswordService,
    RefreshTokenConfig,
    RefreshTokenService,
)
from forze_identity.authn.services.password import _TIMING_DUMMY_PASSWORD
from forze_identity.authn.verifiers import ForzeJwtTokenVerifier
from forze_mock import MockState
from forze_mock.adapters.counter import MockCounterAdapter
from forze_mock.adapters.document import MockDocumentAdapter
from tests.support.authn_stacks import AUTHN_KERNEL, identity_authn_context
from tests.support.knowledge_factor import AppKnowledge

pytestmark = pytest.mark.unit

# ----------------------- #

_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_RIGHT = secrets.token_urlsafe(12)
_WRONG = _RIGHT + "-not"
_HASHER = PasswordService(config=PasswordConfig(time_cost=1, memory_cost=8, parallelism=1))


class _Sink(AuthnEventSink):
    def __init__(self, *, on_record: Callable[[], None] | None = None) -> None:
        self.events: list[AuthnEvent] = []
        self._on_record = on_record

    async def record(self, event: AuthnEvent) -> None:
        self.events.append(event)

        if self._on_record is not None:
            self._on_record()


def _advance(clock: FrozenTimeSource, by: timedelta) -> None:
    clock.instant += by


class _Recheck:
    """A password account store, a lockout guard over the mock counter, and the adapter."""

    def __init__(
        self, *, threshold: int = 5, lock_for: timedelta | None = None, totp: Any = None
    ) -> None:
        self.clock = FrozenTimeSource(_T0)
        state = MockState()
        self.accounts: MockDocumentAdapter[Any, Any, Any, Any] = MockDocumentAdapter(
            spec=password_account_spec,
            state=state,
            namespace="accounts",
            read_model=ReadPasswordAccount,
            domain_model=PasswordAccount,
        )
        self.guard = LoginLockoutGuard(
            counter=MockCounterAdapter(state=state, namespace="lockout"),
            config=LockoutConfig(
                threshold=threshold, window=timedelta(minutes=15), lock_for=lock_for
            ),
        )
        self.sink = _Sink()
        self.hasher = _HASHER
        self.knowledge = PasswordAccountKnowledgeFactor(password_svc=self.hasher, pa_qry=self.accounts)
        self.adapter = ReauthenticationAdapter(
            knowledge=self.knowledge,
            lockout=self.guard,
            events=AuthnEventEmitter(sink=self.sink, route="main"),
            totp=totp,
        )

    async def account(
        self,
        principal_id: UUID,
        *,
        active: bool = True,
        email: str | None = None,
        username: str | None = None,
    ) -> None:
        with bind_time_source(self.clock):
            created = await self.accounts.create(
                CreatePasswordAccountCmd(
                    principal_id=principal_id,
                    username=username or _username(principal_id),
                    email=email,
                    password_hash=self.hasher.hash_password_sync(_RIGHT),
                )
            )

            if not active:
                await self.accounts.update(
                    created.id, created.rev, UpdatePasswordAccountCmd(is_active=False)
                )

    async def check(self, identity: AuthnIdentity, secret: str) -> AuthnContext:
        with bind_time_source(self.clock):
            return await self.adapter.reauthenticate(identity, PasswordFactor(password=secret))

    async def check_code(self, identity: AuthnIdentity, code: str) -> AuthnContext:
        with bind_time_source(self.clock):
            return await self.adapter.reauthenticate(identity, TotpFactor(code=code))


def _username(principal_id: UUID) -> str:
    return f"user-{principal_id.hex[:8]}"


def _identity(principal_id: UUID, *, session_id: str | None = "sid-1") -> AuthnIdentity:
    return AuthnIdentity(
        principal_id=principal_id,
        context=AuthnContext(
            amr=frozenset({"pwd", "otp", "mfa"}),
            auth_time=_T0 - timedelta(hours=3),
            session_id=session_id,
        ),
    )


# ....................... #
# The re-check


async def test_a_right_password_replaces_amr_and_stamps_now_on_the_same_session() -> None:
    recheck = _Recheck()
    principal = uuid4()
    await recheck.account(principal)

    context = await recheck.check(_identity(principal), _RIGHT)

    assert context == AuthnContext(amr=frozenset({"pwd"}), auth_time=_T0, session_id="sid-1")
    [event] = recheck.sink.events
    assert event.kind is AuthnEventKind.REAUTHENTICATED
    assert event.principal_id == principal
    assert event.details == {"factor": "password"}


async def test_wrong_passwords_lock_the_principal_and_then_a_right_one_is_refused() -> None:
    recheck = _Recheck(threshold=5)
    principal = uuid4()
    await recheck.account(principal)

    for _ in range(5):
        with pytest.raises(CoreException) as wrong:
            await recheck.check(_identity(principal), _WRONG)

        assert wrong.value.code == "invalid_credentials"

    with pytest.raises(CoreException) as locked:
        await recheck.check(_identity(principal), _RIGHT)

    assert locked.value.code == "login_locked"
    assert locked.value.kind.value == "throttled"

    failed = [e for e in recheck.sink.events if e.kind is AuthnEventKind.LOGIN_FAILED]
    assert len(failed) == 5
    assert all(e.details == {"stage": "reauthenticate", "factor": "password"} for e in failed)
    assert all(e.login_digest == principal_digest(principal) for e in failed)
    assert not [e for e in recheck.sink.events if e.kind is AuthnEventKind.REAUTHENTICATED]


async def test_a_password_success_leaves_the_shared_principal_key() -> None:
    """A right password must not clear another factor's guessing run on the principal key."""

    recheck = _Recheck(threshold=5)
    principal = uuid4()
    await recheck.account(principal)
    shared = principal_digest(principal)

    with bind_time_source(recheck.clock):
        # Four wrong codes of another factor, counted on the principal key.
        for _ in range(4):
            await recheck.guard.record_failure(shared)

    await recheck.check(_identity(principal), _RIGHT)

    with bind_time_source(recheck.clock):
        await recheck.guard.record_failure(shared)

        assert await recheck.guard.locked_until(shared) is not None


@pytest.mark.parametrize("account", ["none", "inactive"])
async def test_a_missing_account_takes_the_wrong_password_branch(account: str) -> None:
    recheck = _Recheck(threshold=1)
    principal = uuid4()

    if account == "inactive":
        await recheck.account(principal, active=False)

    dummy = AsyncMock(wraps=recheck.hasher.timing_dummy_hash)
    recheck.adapter = attrs.evolve(
        recheck.adapter,
        knowledge=attrs.evolve(recheck.knowledge, password_svc=_Spied(recheck.hasher, dummy)),
    )

    with pytest.raises(CoreException) as refused:
        await recheck.check(_identity(principal), _RIGHT)

    assert refused.value.code == "invalid_credentials"
    dummy.assert_awaited_once()

    # Counted like a wrong password: the next attempt is locked.
    with pytest.raises(CoreException) as locked:
        await recheck.check(_identity(principal), _RIGHT)

    assert locked.value.code == "login_locked"


@pytest.mark.parametrize("account", ["none", "inactive"])
async def test_the_timing_dummy_never_verifies_a_missing_account(account: str) -> None:
    # The dummy hashes a known sentinel: only the account check stops it from passing.
    recheck = _Recheck()
    principal = uuid4()

    if account == "inactive":
        await recheck.account(principal, active=False)

    with pytest.raises(CoreException) as refused:
        await recheck.check(_identity(principal), _TIMING_DUMMY_PASSWORD)

    assert refused.value.code == "invalid_credentials"


class _Spied:
    """The hasher with its timing dummy observed."""

    def __init__(self, inner: PasswordService, dummy: AsyncMock) -> None:
        self._inner = inner
        self.timing_dummy_hash = dummy

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_no_login_string_shares_the_principal_key() -> None:
    recheck = _Recheck(threshold=1)
    principal = uuid4()
    await recheck.account(principal)

    # A stranger failing logins under logins spelled like the principal.
    for login in (f"principal:{principal}", str(principal)):
        with bind_time_source(recheck.clock):
            await recheck.guard.record_failure(login_digest(login))

    assert await recheck.check(_identity(principal), _RIGHT) is not None


# ....................... #
# The password factor also counts on every login the account accepts


async def test_failed_logins_and_wrong_rechecks_share_the_login_budget() -> None:
    recheck = _Recheck(threshold=5)
    principal = uuid4()
    await recheck.account(principal, email="alice@example.com")

    # Three failed logins by email, then two wrong re-checks: five on the email's key.
    with bind_time_source(recheck.clock):
        for _ in range(3):
            await recheck.guard.record_failure(login_digest("alice@example.com"))

    for _ in range(2):
        with pytest.raises(CoreException):
            await recheck.check(_identity(principal), _WRONG)

    with pytest.raises(CoreException) as locked:
        await recheck.check(_identity(principal), _RIGHT)

    assert locked.value.code == "login_locked"

    # And the re-checks counted on the username's key too.
    with bind_time_source(recheck.clock):
        for _ in range(2):
            await recheck.guard.record_failure(login_digest(_username(principal)))

        assert await recheck.guard.locked_until(login_digest(_username(principal))) is None

        await recheck.guard.record_failure(login_digest(_username(principal)))

        assert await recheck.guard.locked_until(login_digest(_username(principal))) is not None


async def test_a_login_the_account_spells_twice_is_charged_once() -> None:
    """A username equal to the email up to case is one lockout key, counted once a failure."""

    recheck = _Recheck(threshold=2)
    principal = uuid4()
    await recheck.account(principal, username="Alice@Example.com", email="alice@example.com")

    with pytest.raises(CoreException) as wrong:
        await recheck.check(_identity(principal), _WRONG)

    assert wrong.value.code == "invalid_credentials"

    with bind_time_source(recheck.clock):
        assert await recheck.guard.locked_until(login_digest("alice@example.com")) is None

    await recheck.check(_identity(principal), _RIGHT)


async def test_auth_time_is_when_the_password_matched() -> None:
    """Time spent after the check (resets, the event) does not move ``auth_time``."""

    recheck = _Recheck()
    principal = uuid4()
    await recheck.account(principal)
    recheck.sink = _Sink(on_record=lambda: _advance(recheck.clock, timedelta(seconds=5)))
    recheck.adapter = attrs.evolve(
        recheck.adapter, events=AuthnEventEmitter(sink=recheck.sink, route="main")
    )

    context = await recheck.check(_identity(principal), _RIGHT)

    assert context.auth_time == _T0
    assert recheck.clock.instant == _T0 + timedelta(seconds=5)


async def test_auth_time_is_when_the_code_matched() -> None:
    """Time the event takes does not move ``auth_time``."""

    recheck = _Recheck(totp=_totp())
    recheck.sink = _Sink(on_record=lambda: _advance(recheck.clock, timedelta(seconds=5)))
    recheck.adapter = attrs.evolve(
        recheck.adapter, events=AuthnEventEmitter(sink=recheck.sink, route="main")
    )

    context = await recheck.check_code(_identity(uuid4()), "123456")

    assert context.auth_time == _T0
    assert recheck.clock.instant == _T0 + timedelta(seconds=5)


@pytest.mark.parametrize("login", ["username", "email"])
async def test_a_locked_login_refuses_the_recheck(login: str) -> None:
    recheck = _Recheck(threshold=3)
    principal = uuid4()
    await recheck.account(principal, email="alice@example.com")
    key = login_digest(_username(principal) if login == "username" else "alice@example.com")

    with bind_time_source(recheck.clock):
        for _ in range(3):
            await recheck.guard.record_failure(key)

        until = await recheck.guard.locked_until(key)

    with pytest.raises(CoreException) as locked:
        await recheck.check(_identity(principal), _RIGHT)

    assert locked.value.code == "login_locked"
    assert locked.value.details == {"retry_at": until}


async def test_a_refused_recheck_retries_at_the_latest_lock_end() -> None:
    recheck = _Recheck(threshold=3, lock_for=timedelta(hours=1))
    principal = uuid4()
    await recheck.account(principal)
    username = login_digest(_username(principal))

    for _ in range(3):
        with pytest.raises(CoreException):
            await recheck.check(_identity(principal), _WRONG)

    # Later, the username's key locks again on its own, so its lock ends after the principal's.
    recheck.clock.instant += timedelta(minutes=20)

    with bind_time_source(recheck.clock):
        for _ in range(3):
            await recheck.guard.record_failure(username)

        latest = await recheck.guard.locked_until(username)
        earlier = await recheck.guard.locked_until(principal_digest(principal))

    with pytest.raises(CoreException) as locked:
        await recheck.check(_identity(principal), _RIGHT)

    assert earlier is not None and latest is not None and earlier < latest
    assert locked.value.details == {"retry_at": latest}


async def test_a_right_recheck_resets_the_login_keys_too() -> None:
    recheck = _Recheck(threshold=5)
    principal = uuid4()
    await recheck.account(principal, email="alice@example.com")
    keys = (login_digest(_username(principal)), login_digest("alice@example.com"))

    with bind_time_source(recheck.clock):
        for key in keys:
            for _ in range(4):
                await recheck.guard.record_failure(key)

    await recheck.check(_identity(principal), _RIGHT)

    with bind_time_source(recheck.clock):
        for key in keys:
            for _ in range(4):
                await recheck.guard.record_failure(key)

            assert await recheck.guard.locked_until(key) is None


async def test_a_recovery_code_is_never_a_recheck_factor() -> None:
    """Recovery codes replace a lost device at login; a re-check refuses one, counted on the
    principal key alone, as a code on a route without TOTP is."""

    recheck = _Recheck(threshold=1)
    principal = uuid4()
    await recheck.account(principal, username="alice")

    with bind_time_source(recheck.clock), pytest.raises(CoreException) as refused:
        await recheck.adapter.reauthenticate(
            _identity(principal), RecoveryCodeFactor(code="ABCDE-12345")
        )

    assert refused.value.code == "invalid_credentials"
    [event] = recheck.sink.events
    assert event.kind is AuthnEventKind.LOGIN_FAILED
    assert event.details == {"stage": "reauthenticate", "factor": "recovery_code"}

    with bind_time_source(recheck.clock):
        assert await recheck.guard.locked_until(principal_digest(principal)) is not None
        assert await recheck.guard.locked_until(login_digest("alice")) is None


# ....................... #
# The app's own knowledge factor

_NAMES = ("Alice", "alice", "alice@example.com")
"""Logins the app's secret opens; the first two are one login up to case."""


def _app(recheck: _Recheck, **kwargs: Any) -> tuple[AppKnowledge, MagicMock]:
    """The re-check over the app's own knowledge factor, its lockout observed."""

    app = AppKnowledge(secret=_RIGHT, **kwargs)
    spy = MagicMock(wraps=recheck.guard)
    recheck.adapter = attrs.evolve(recheck.adapter, knowledge=app, lockout=spy)

    return app, spy


def _keys(method: MagicMock) -> list[str]:
    return [call.args[0] for call in method.call_args_list]


def _every_key(principal: UUID) -> list[str]:
    return [principal_digest(principal), login_digest("alice"), login_digest("alice@example.com")]


async def test_the_apps_secret_passes_and_resets_the_logins_it_opens() -> None:
    recheck = _Recheck()
    principal = uuid4()
    app, spy = _app(recheck, names=_NAMES)

    context = await recheck.check(_identity(principal), _RIGHT)

    assert context == AuthnContext(amr=frozenset({"pwd"}), auth_time=_T0, session_id="sid-1")
    assert app.checked == [principal]
    [event] = recheck.sink.events
    assert event.kind is AuthnEventKind.REAUTHENTICATED
    assert event.details == {"factor": "password"}
    # The principal key is shared with the other factors: only its window clears it.
    assert _keys(spy.record_success) == _every_key(principal)[1:]
    spy.record_failure.assert_not_called()


async def test_a_wrong_secret_counts_on_the_principal_and_each_login_once() -> None:
    recheck = _Recheck()
    principal = uuid4()
    _, spy = _app(recheck, names=_NAMES)

    with pytest.raises(CoreException) as wrong:
        await recheck.check(_identity(principal), _WRONG)

    assert wrong.value.code == "invalid_credentials"
    assert _keys(spy.record_failure) == _every_key(principal)
    [event] = recheck.sink.events
    assert event.kind is AuthnEventKind.LOGIN_FAILED
    assert event.details == {"stage": "reauthenticate", "factor": "password"}


async def test_a_locked_login_the_secret_opens_refuses_before_the_check() -> None:
    recheck = _Recheck(threshold=1)
    principal = uuid4()
    app, _ = _app(recheck, names=_NAMES)

    with bind_time_source(recheck.clock):
        await recheck.guard.record_failure(login_digest("alice@example.com"))

    with pytest.raises(CoreException) as locked:
        await recheck.check(_identity(principal), _RIGHT)

    assert locked.value.code == "login_locked"
    assert app.checked == []


async def test_a_secret_opening_no_login_counts_on_the_principal_alone() -> None:
    recheck = _Recheck()
    principal = uuid4()
    _, spy = _app(recheck)

    with pytest.raises(CoreException) as wrong:
        await recheck.check(_identity(principal), _WRONG)

    assert wrong.value.code == "invalid_credentials"
    assert _keys(spy.record_failure) == [principal_digest(principal)]


async def test_an_authentication_error_from_the_check_is_a_wrong_secret() -> None:
    recheck = _Recheck()
    principal = uuid4()
    refused = exc.authentication("The key file did not open", code="key_file_refused")
    _, spy = _app(recheck, names=_NAMES, error=refused)

    with pytest.raises(CoreException) as wrong:
        await recheck.check(_identity(principal), _RIGHT)

    # The uniform answer, never the adapter's own code.
    assert wrong.value.code == "invalid_credentials"
    assert _keys(spy.record_failure) == _every_key(principal)
    assert [e.kind for e in recheck.sink.events] == [AuthnEventKind.LOGIN_FAILED]


@pytest.mark.parametrize(
    "error",
    [ValueError("MAC check failed"), exc.internal("Key file corrupt")],
    ids=["value-error", "internal"],
)
async def test_an_unclassified_error_from_the_check_is_counted_then_raised_as_it_is(
    error: Exception,
) -> None:
    recheck = _Recheck()
    principal = uuid4()
    _, spy = _app(recheck, names=_NAMES, error=error)

    with pytest.raises(type(error)) as raised:
        await recheck.check(_identity(principal), _RIGHT)

    assert raised.value is error
    assert _keys(spy.record_failure) == _every_key(principal)
    [event] = recheck.sink.events
    assert event.kind is AuthnEventKind.LOGIN_FAILED
    assert event.details == {"stage": "reauthenticate", "factor": "password"}


@pytest.mark.parametrize(
    "error",
    [exc.infrastructure("Key store unreachable"), exc.timeout("Deadline elapsed")],
    ids=["infrastructure", "timeout"],
)
async def test_an_outage_of_the_apps_store_propagates_uncounted(error: CoreException) -> None:
    recheck = _Recheck()
    principal = uuid4()
    _, spy = _app(recheck, names=_NAMES, error=error)

    with pytest.raises(CoreException) as raised:
        await recheck.check(_identity(principal), _RIGHT)

    assert raised.value is error
    spy.record_failure.assert_not_called()
    assert recheck.sink.events == []


async def test_a_cancelled_check_propagates_uncounted() -> None:
    # No answer reaches the caller, so nothing was guessed.
    recheck = _Recheck()
    _, spy = _app(recheck, names=_NAMES, error=asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await recheck.check(_identity(uuid4()), _RIGHT)

    spy.record_failure.assert_not_called()
    assert recheck.sink.events == []


def _totp(error: CoreException | None = None) -> MagicMock:
    """A TOTP port whose ``verify_totp`` accepts every code, or raises *error*."""

    port = MagicMock()
    port.verify_totp = AsyncMock(side_effect=error)

    return port


async def test_a_right_code_returns_otp_stamped_now_on_the_same_session() -> None:
    totp = _totp()
    recheck = _Recheck(totp=totp)
    principal = uuid4()

    context = await recheck.check_code(_identity(principal), "123456")

    assert context == AuthnContext(amr=frozenset({"otp"}), auth_time=_T0, session_id="sid-1")
    totp.verify_totp.assert_awaited_once_with(principal, "123456")
    done = [e for e in recheck.sink.events if e.kind is AuthnEventKind.REAUTHENTICATED]
    assert [e.details for e in done] == [{"factor": "totp"}]


@pytest.mark.parametrize(
    "totp",
    [None, _totp(exc.authentication("Invalid credentials", code="invalid_credentials"))],
    ids=["no-totp", "wrong-or-replayed"],
)
async def test_a_refused_code_counts_on_the_principal_key_alone(totp: Any) -> None:
    recheck = _Recheck(threshold=1, totp=totp)
    principal = uuid4()
    await recheck.account(principal)

    with pytest.raises(CoreException) as wrong:
        await recheck.check_code(_identity(principal), "123456")

    assert wrong.value.code == "invalid_credentials"
    failed = [e for e in recheck.sink.events if e.kind is AuthnEventKind.LOGIN_FAILED]
    assert [e.details for e in failed] == [{"stage": "reauthenticate", "factor": "totp"}]
    assert [e.login_digest for e in failed] == [principal_digest(principal)]

    with bind_time_source(recheck.clock):
        assert await recheck.guard.locked_until(principal_digest(principal)) is not None
        assert await recheck.guard.locked_until(login_digest(_username(principal))) is None


async def test_a_locked_principal_refuses_a_code_before_reading_it() -> None:
    totp = _totp()
    recheck = _Recheck(threshold=1, totp=totp)
    principal = uuid4()

    with bind_time_source(recheck.clock):
        await recheck.guard.record_failure(principal_digest(principal))

    with pytest.raises(CoreException) as locked:
        await recheck.check_code(_identity(principal), "123456")

    assert locked.value.code == "login_locked"
    totp.verify_totp.assert_not_awaited()


async def test_a_code_check_failing_otherwise_propagates_uncounted() -> None:
    recheck = _Recheck(threshold=1, totp=_totp(exc.internal("store down")))
    principal = uuid4()

    with pytest.raises(CoreException) as failed:
        await recheck.check_code(_identity(principal), "123456")

    assert failed.value.code != "invalid_credentials"
    assert not [e for e in recheck.sink.events if e.kind is AuthnEventKind.LOGIN_FAILED]


def test_the_adapter_refuses_to_run_without_a_lockout_unless_acknowledged() -> None:
    recheck = _Recheck()

    with pytest.raises(CoreException) as refused:
        ReauthenticationAdapter(knowledge=recheck.knowledge)

    assert refused.value.kind.value == "configuration"

    ReauthenticationAdapter(knowledge=recheck.knowledge, acknowledge_no_lockout=True)


async def test_without_a_lockout_wrong_passwords_never_lock() -> None:
    recheck = _Recheck(threshold=1)
    recheck.adapter = attrs.evolve(recheck.adapter, lockout=None, acknowledge_no_lockout=True)
    principal = uuid4()
    await recheck.account(principal)

    for _ in range(3):
        with pytest.raises(CoreException) as wrong:
            await recheck.check(_identity(principal), _WRONG)

        assert wrong.value.code == "invalid_credentials"

    with bind_time_source(recheck.clock):
        assert await recheck.guard.locked_until(principal_digest(principal)) is None

    await recheck.check(_identity(principal), _RIGHT)

    assert [e.kind for e in recheck.sink.events] == [AuthnEventKind.LOGIN_FAILED] * 3 + [
        AuthnEventKind.REAUTHENTICATED
    ]


def test_the_module_refuses_reauthentication_without_a_lockout_unless_acknowledged() -> None:
    routes = {"reauthentication": {"main"}, "token_lifecycle": {"main"}}

    with pytest.raises(CoreException) as refused:
        AuthnDepsModule(kernel=AUTHN_KERNEL, **routes)

    assert refused.value.kind.value == "configuration"
    assert refused.value.code == "reauthentication_lockout_missing"

    AuthnDepsModule(kernel=AUTHN_KERNEL, **routes, acknowledge_no_lockout=True)
    AuthnDepsModule(kernel=AUTHN_KERNEL, **routes, lockout=LockoutConfig())


@pytest.mark.parametrize("token_lifecycle", [None, {"other"}])
def test_the_module_refuses_reauthentication_without_a_token_lifecycle(
    token_lifecycle: set[str] | None,
) -> None:
    """The kit rotates the session through the route's token lifecycle: without one the
    operation could only fail at request time."""

    with pytest.raises(CoreException) as refused:
        AuthnDepsModule(
            kernel=AUTHN_KERNEL,
            reauthentication={"main", "other"},
            token_lifecycle=token_lifecycle,
            lockout=LockoutConfig(),
        )

    assert refused.value.kind.value == "configuration"
    assert refused.value.code == "reauthentication_token_lifecycle_missing"
    assert "'main'" in refused.value.summary


def test_the_module_refuses_reauthentication_without_kernel_password() -> None:
    module = AuthnDepsModule(
        kernel=attrs.evolve(AUTHN_KERNEL, password=None),
        reauthentication={"main"},
        token_lifecycle={"main"},
        acknowledge_no_lockout=True,
    )

    with pytest.raises(CoreException, match=r"reauthentication routes require kernel\.password"):
        module()


def test_a_route_with_its_own_knowledge_factor_rechecks_without_kernel_password() -> None:
    app = AppKnowledge(secret=_RIGHT)
    ctx = identity_authn_context(
        kernel=attrs.evolve(AUTHN_KERNEL, password=None),
        authn={"main": frozenset({"token"})},
        password_lifecycle=None,
        password_account_provisioning=None,
        password_reset=None,
        reauthentication={"main"},
        knowledge_factors={"main": lambda ctx, spec: app},
        acknowledge_no_lockout=True,
    )

    adapter = ctx.deps.resolve_configurable(
        ctx, ReauthenticationDepKey, AuthnSpec(name="main"), route="main"
    )

    assert isinstance(adapter, ReauthenticationAdapter)
    assert adapter.knowledge is app


def test_an_override_that_reads_as_false_is_still_used() -> None:
    app = AppKnowledge(secret=_RIGHT)

    class _Factory:
        def __call__(self, ctx: Any, spec: AuthnSpec) -> AppKnowledge:
            return app

        def __len__(self) -> int:
            return 0

    factory = ConfigurableReauthentication(
        shared=build_authn_shared_services(attrs.evolve(AUTHN_KERNEL, password=None)),
        knowledge=_Factory(),
        acknowledge_no_lockout=True,
    )

    assert factory(MagicMock(), AuthnSpec(name="main")).knowledge is app


def test_the_factory_refuses_to_build_without_a_password_service() -> None:
    factory = ConfigurableReauthentication(
        shared=build_authn_shared_services(attrs.evolve(AUTHN_KERNEL, password=None)),
        acknowledge_no_lockout=True,
    )

    with pytest.raises(CoreException, match=r"knowledge factor requires kernel\.password"):
        factory(MagicMock(), AuthnSpec(name="main"))


@pytest.mark.parametrize(("factors", "takes_codes"), [(frozenset(), False), ({"totp"}, True)])
def test_only_a_route_offering_totp_rechecks_codes(factors: Any, takes_codes: bool) -> None:
    # The module wires TOTP on the route either way; the spec decides whether codes count.
    ctx = identity_authn_context(second_factors=True, reauthentication={"main"})
    spec = AuthnSpec(name="main", mfa=MfaPolicy(reauthentication=True, factors=factors))

    adapter = ctx.deps.resolve_configurable(ctx, ReauthenticationDepKey, spec, route="main")

    assert isinstance(adapter, ReauthenticationAdapter)
    assert (adapter.totp is not None) is takes_codes


# ....................... #
# The session rotation


_SECRET = b"k" * 32
_PEPPER = b"p" * 32
_LOGIN = AuthnContext(amr=frozenset({"pwd"}), auth_time=_T0)


class _Stack:
    def __init__(self, *, grace: timedelta = timedelta(0)) -> None:
        self.clock = FrozenTimeSource(_T0)
        self.sessions: MockDocumentAdapter[Any, Any, Any, Any] = MockDocumentAdapter(
            spec=session_spec,
            state=MockState(),
            namespace="sessions",
            read_model=ReadSession,
            domain_model=Session,
        )
        eligibility = AsyncMock()
        self.access = AccessTokenService(signer=Hs256Signer(secret=_SECRET))
        self.lifecycle = TokenLifecycleAdapter(
            access_svc=self.access,
            refresh_svc=RefreshTokenService(
                pepper=_PEPPER, config=RefreshTokenConfig(reuse_grace=grace)
            ),
            session_qry=self.sessions,
            session_cmd=self.sessions,
            eligibility=eligibility,
        )
        self.verifier = ForzeJwtTokenVerifier(access_svc=self.access, session_qry=self.sessions)

    async def issue(self, identity: AuthnIdentity) -> IssuedTokens:
        with bind_time_source(self.clock):
            return await self.lifecycle.issue_tokens(identity)

    async def reissue(self, identity: AuthnIdentity) -> IssuedTokens:
        with bind_time_source(self.clock):
            return await self.lifecycle.reissue_tokens(identity)

    async def rotate(self, issued: IssuedTokens) -> IssuedTokens:
        with bind_time_source(self.clock):
            return await self.lifecycle.refresh_tokens(
                RefreshTokenCredentials(token=_refresh(issued))
            )

    async def bound(self, issued: IssuedTokens, principal_id: UUID) -> AuthnIdentity:
        with bind_time_source(self.clock):
            assertion = await self.verifier.verify_token(issued.access.token)

        return AuthnIdentity(principal_id=principal_id, context=assertion.context)

    async def session(self, issued: IssuedTokens) -> ReadSession:
        return await self.sessions.get(UUID(_claims(issued)["sid"]))


def _refresh(issued: IssuedTokens) -> str:
    if issued.refresh is None:
        raise AssertionError("no refresh token issued")

    return issued.refresh.token.token


def _claims(issued: IssuedTokens) -> dict[str, Any]:
    return jwt.decode(issued.access.token.token, options={"verify_signature": False})


def _rechecked(identity: AuthnIdentity, at: datetime) -> AuthnIdentity:
    session_id = identity.context.session_id if identity.context is not None else None

    return attrs.evolve(
        identity,
        context=AuthnContext(amr=frozenset({"pwd"}), auth_time=at, session_id=session_id),
    )


async def test_reissue_rotates_the_session_into_one_carrying_the_new_context() -> None:
    stack = _Stack()
    principal = uuid4()
    issued = await stack.issue(AuthnIdentity(principal_id=principal, context=_LOGIN))
    old = await stack.session(issued)
    bound = await stack.bound(issued, principal)

    stack.clock.instant += timedelta(minutes=10)
    reissued = await stack.reissue(_rechecked(bound, stack.clock.instant))

    assert _claims(reissued)["amr"] == ["pwd"]
    assert _claims(reissued)["auth_time"] == int(stack.clock.instant.timestamp())
    assert _claims(reissued)["sid"] != _claims(issued)["sid"]

    new = await stack.session(reissued)
    rotated = await stack.sessions.get(old.id)

    assert new.family_id == old.family_id
    assert new.tenant_id == old.tenant_id
    assert rotated.rotated_at == stack.clock.instant
    assert rotated.replaced_by == new.id

    # A refresh of the new pair keeps the re-check's time, not the login's.
    stack.clock.instant += timedelta(hours=1)
    refreshed = await stack.rotate(reissued)
    assert _claims(refreshed)["auth_time"] == _claims(reissued)["auth_time"]


async def test_the_old_access_token_is_refused_after_a_reissue() -> None:
    stack = _Stack()
    principal = uuid4()
    issued = await stack.issue(AuthnIdentity(principal_id=principal, context=_LOGIN))

    await stack.reissue(_rechecked(await stack.bound(issued, principal), _T0))

    with pytest.raises(CoreException) as refused:
        await stack.bound(issued, principal)

    assert refused.value.code == "session_revoked"


async def test_the_old_refresh_token_answers_as_after_a_refresh() -> None:
    stack = _Stack(grace=timedelta(seconds=10))
    principal = uuid4()
    issued = await stack.issue(AuthnIdentity(principal_id=principal, context=_LOGIN))
    reissued = await stack.reissue(_rechecked(await stack.bound(issued, principal), _T0))

    with pytest.raises(CoreException) as superseded:
        await stack.rotate(issued)

    assert superseded.value.code == "refresh_superseded"

    stack.clock.instant += timedelta(seconds=11)

    with pytest.raises(RefreshTokenReuseError):
        await stack.rotate(issued)

    # Reuse revoked the family: the reissued session is gone too.
    with pytest.raises(CoreException):
        await stack.rotate(reissued)


async def _revoked(stack: _Stack, issued: IssuedTokens, principal: UUID) -> AuthnIdentity:
    identity = await stack.bound(issued, principal)

    with bind_time_source(stack.clock):
        await stack.lifecycle.revoke_tokens(identity)

    return identity


async def _rotated(stack: _Stack, issued: IssuedTokens, principal: UUID) -> AuthnIdentity:
    identity = await stack.bound(issued, principal)
    await stack.rotate(issued)

    return identity


async def _expired(stack: _Stack, issued: IssuedTokens, principal: UUID) -> AuthnIdentity:
    identity = await stack.bound(issued, principal)
    stack.clock.instant += timedelta(days=60)

    return identity


async def _foreign(stack: _Stack, issued: IssuedTokens, principal: UUID) -> AuthnIdentity:
    return attrs.evolve(await stack.bound(issued, principal), principal_id=uuid4())


async def _missing(stack: _Stack, issued: IssuedTokens, principal: UUID) -> AuthnIdentity:
    identity = await stack.bound(issued, principal)

    return attrs.evolve(identity, context=AuthnContext(session_id=str(uuid4())))


async def _malformed(stack: _Stack, issued: IssuedTokens, principal: UUID) -> AuthnIdentity:
    identity = await stack.bound(issued, principal)

    return attrs.evolve(identity, context=AuthnContext(session_id="not-a-session"))


@pytest.mark.parametrize("spoil", [_revoked, _rotated, _expired, _foreign, _missing, _malformed])
async def test_reissue_refuses_a_session_it_cannot_rotate(spoil: Any) -> None:
    stack = _Stack()
    principal = uuid4()
    issued = await stack.issue(AuthnIdentity(principal_id=principal, context=_LOGIN))
    identity = await spoil(stack, issued, principal)

    with pytest.raises(CoreException) as refused:
        await stack.reissue(_rechecked(identity, stack.clock.instant))

    assert refused.value.code == "session_revoked"


async def test_reissue_refuses_a_delegated_identity() -> None:
    stack = _Stack()
    principal = uuid4()
    issued = await stack.issue(AuthnIdentity(principal_id=principal, context=_LOGIN))
    identity = attrs.evolve(
        await stack.bound(issued, principal), actor=AuthnIdentity(principal_id=uuid4())
    )

    with pytest.raises(CoreException) as refused:
        await stack.reissue(_rechecked(identity, _T0))

    assert refused.value.code == "delegate_denied"


@pytest.mark.parametrize(
    "context",
    [None, AuthnContext(amr=frozenset({"pwd"}), auth_time=_T0)],
    ids=["no-context", "no-session-id"],
)
async def test_reissue_without_a_session_id_is_unavailable(context: AuthnContext | None) -> None:
    stack = _Stack()

    with pytest.raises(CoreException) as refused:
        await stack.reissue(AuthnIdentity(principal_id=uuid4(), context=context))

    assert refused.value.code == "reauthentication_unavailable"


async def test_reissue_rechecks_the_callers_api_key_before_any_write() -> None:
    stack = _Stack()
    principal = uuid4()
    issued = await stack.issue(AuthnIdentity(principal_id=principal, context=_LOGIN))
    identity = _rechecked(await stack.bound(issued, principal), _T0)
    key_revocation = AsyncMock()
    key_revocation.recheck_caller.side_effect = exc.authentication(
        "API key revoked", code="api_key_revoked"
    )
    stack.lifecycle = attrs.evolve(stack.lifecycle, key_revocation=key_revocation)

    with pytest.raises(CoreException) as refused:
        await stack.reissue(identity)

    assert refused.value.code == "api_key_revoked"
    key_revocation.recheck_caller.assert_awaited_once_with()

    # Nothing was rotated: the old session is untouched and its access token still verifies.
    old = await stack.session(issued)
    assert old.rotated_at is None
    assert old.replaced_by is None
    await stack.bound(issued, principal)


def _stale_conflict() -> CoreException:
    return exc.precondition("Revision mismatch", code="revision_mismatch")


def _backend_conflict() -> CoreException:
    conflict = exc.concurrency("Deadlock detected")
    conflict.__cause__ = RuntimeError("deadlock detected")

    return conflict


@pytest.mark.parametrize(
    ("error", "stale"),
    [(_stale_conflict, True), (_backend_conflict, False)],
    ids=["stale", "backend-conflict"],
)
async def test_a_reissue_whose_rotation_write_conflicts(error: Any, stale: bool) -> None:
    # A refresh or a revocation wrote the old session between its read and its rotation.
    stack = _Stack()
    principal = uuid4()
    issued = await stack.issue(AuthnIdentity(principal_id=principal, context=_LOGIN))
    identity = _rechecked(await stack.bound(issued, principal), _T0)
    conflict = error()
    session_cmd = MagicMock(wraps=stack.sessions)
    session_cmd.spec = stack.sessions.spec
    session_cmd.update = AsyncMock(side_effect=conflict)
    stack.lifecycle = attrs.evolve(stack.lifecycle, session_cmd=session_cmd)

    with pytest.raises(CoreException) as refused:
        await stack.reissue(identity)

    session_cmd.update.assert_awaited_once()

    if stale:
        assert refused.value.code == "session_revoked"
        assert refused.value.__cause__ is conflict

    else:
        # The backend aborted the transaction with it: it propagates as it is.
        assert refused.value is conflict


# ....................... #
# Sessions minted before the context existed


async def test_a_token_carrying_sid_alone_reads_as_a_session_only_context() -> None:
    stack = _Stack()
    principal = uuid4()
    issued = await stack.issue(AuthnIdentity(principal_id=principal))

    identity = await stack.bound(issued, principal)

    assert identity.context == AuthnContext(session_id=_claims(issued)["sid"])

    # Such a session can rotate into one with a full context.
    reissued = await stack.reissue(_rechecked(identity, _T0))
    assert _claims(reissued)["amr"] == ["pwd"]


async def test_a_session_only_context_is_issued_as_none() -> None:
    stack = _Stack()
    issued = await stack.issue(
        AuthnIdentity(principal_id=uuid4(), context=AuthnContext(session_id=str(uuid4())))
    )

    assert "amr" not in _claims(issued)
    assert "auth_time" not in _claims(issued)
    assert "." not in _refresh(issued)
