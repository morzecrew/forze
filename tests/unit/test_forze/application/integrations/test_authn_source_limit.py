"""Per-source limit on failed credential checks: the reservation, its give-backs, and the
pair-keyed lockout it brings beside an account lockout."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from ipaddress import IPv4Address, IPv6Address, ip_address
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEvent,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    PasswordCredentials,
    VerifiedAssertion,
    WebAuthnAssertionCredentials,
    login_digest,
)
from forze.application.contracts.counter import CounterCapabilities, CounterPort
from forze.application.integrations.authn import (
    AuthnOrchestrator,
    LockoutConfig,
    LoginLockoutGuard,
    SourceLimitConfig,
    SourceLimiter,
    webauthn_lockout_key,
)
from forze.application.integrations.authn import source_limit as source_limit_module
from forze.application.integrations.authn.source_limit import (
    _InProcessCounter,  # pyright: ignore[reportPrivateUsage]
    backstop_lockout_key,
    is_familiar,
    mark_familiar,
    pair_lockout_key,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_mock.adapters.counter import MockCounterAdapter
from forze_mock.state import MockState

pytestmark = pytest.mark.unit

# ----------------------- #

T0 = datetime(2026, 6, 12, 12, 1, tzinfo=UTC)
PRINCIPAL = uuid4()
OWNER = ip_address("198.51.100.7")
STRANGER = ip_address("203.0.113.9")
GOOD = PasswordCredentials(login="alice", password="pw-1")
BAD = PasswordCredentials(login="alice", password="nope")
UNKNOWN = PasswordCredentials(login="nobody", password="nope")


class _Verifier:
    """Password verifier mirroring the uniform-failure contract, optionally held at a gate."""

    def __init__(
        self,
        *,
        gate: asyncio.Event | None = None,
        fail_with: CoreException | None = None,
    ) -> None:
        self.calls = 0
        self.gate = gate
        self.fail_with = fail_with

    async def verify_password(self, credentials: PasswordCredentials) -> VerifiedAssertion:
        self.calls += 1

        if self.gate is not None:
            await self.gate.wait()

        if self.fail_with is not None:
            raise self.fail_with

        if credentials.login != "alice" or credentials.password != "pw-1":
            raise exc.authentication("Invalid login or password", code="invalid_credentials")

        return VerifiedAssertion(issuer="test", subject=str(PRINCIPAL))


class _PasskeyVerifier:
    async def verify_webauthn(self, credentials: WebAuthnAssertionCredentials) -> VerifiedAssertion:
        if credentials.credential.get("signature") != "ok":
            raise exc.authentication("Invalid passkey", code="invalid_credentials")

        return VerifiedAssertion(
            issuer="test",
            subject=str(PRINCIPAL),
            context=AuthnContext(amr=frozenset({"hwk"})),
        )


class _Resolver:
    async def resolve(self, assertion: VerifiedAssertion) -> AuthnIdentity:
        return AuthnIdentity(principal_id=UUID(assertion.subject))


class _Eligibility:
    async def require_authentication_allowed(self, principal_id: UUID) -> None:
        _ = principal_id


class _Recording(CounterPort):
    """Delegates to a counter and records every call as ``(verb, amount, suffix)``."""

    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.calls: list[tuple[str, int, str | None]] = []
        self.fail_decr = False

    def capabilities(self) -> CounterCapabilities:
        return CounterCapabilities(expiry=True)

    async def incr(self, by: int = 1, *, suffix: str | None = None, **kw: Any) -> int:
        self.calls.append(("incr", by, suffix))
        return await self.inner.incr(by, suffix=suffix, **kw)

    async def incr_batch(self, size: int = 2, *, suffix: str | None = None, **kw: Any) -> list[int]:
        self.calls.append(("incr_batch", size, suffix))
        return await self.inner.incr_batch(size, suffix=suffix, **kw)

    async def decr(self, by: int = 1, *, suffix: str | None = None, **kw: Any) -> int:
        self.calls.append(("decr", by, suffix))

        if self.fail_decr:
            raise exc.infrastructure("counter store unavailable")

        return await self.inner.decr(by, suffix=suffix, **kw)

    async def reset(self, value: int = 1, *, suffix: str | None = None, **kw: Any) -> int:
        self.calls.append(("reset", value, suffix))
        return await self.inner.reset(value, suffix=suffix, **kw)


class _NoExpiry(_Recording):
    """A counter that cannot expire keys, as a Postgres table without ``expires_at``."""

    def capabilities(self) -> CounterCapabilities:
        return CounterCapabilities(expiry=False)


class _Sink:
    def __init__(self) -> None:
        self.events: list[AuthnEvent] = []

    async def record(self, event: AuthnEvent) -> None:
        self.events.append(event)


def _mock_counter() -> MockCounterAdapter:
    return MockCounterAdapter(state=MockState(), namespace="authn")


def _limiter(counter: CounterPort | None = None, **config: Any) -> SourceLimiter:
    return SourceLimiter(
        counter=counter if counter is not None else _InProcessCounter(max_entries=1024),
        config=SourceLimitConfig(**config),
    )


class _Address:
    """The client address a test binds, read per check as the identity plane's reader is."""

    def __init__(self, address: IPv4Address | IPv6Address | None = OWNER) -> None:
        self.current = address

    def __call__(self) -> IPv4Address | IPv6Address | None:
        return self.current


def _orchestrator(
    *,
    verifier: _Verifier | None = None,
    limiter: SourceLimiter | None = None,
    lockout: LoginLockoutGuard | None = None,
    address: Callable[[], IPv4Address | IPv6Address | None] | None = None,
    sink: _Sink | None = None,
    completes_login: bool = True,
) -> AuthnOrchestrator:
    return AuthnOrchestrator(
        resolver=_Resolver(),
        eligibility=_Eligibility(),
        enabled_methods=frozenset({"password", "webauthn"}),
        password_verifier=verifier or _Verifier(),
        webauthn_verifier=_PasskeyVerifier(),
        source_limit=limiter,
        lockout=lockout,
        client_address=address or _Address(),
        events=AuthnEventEmitter(sink=sink, route="main") if sink is not None else None,
        completes_login=completes_login,
    )


async def _count(limiter: SourceLimiter, address: IPv4Address | IPv6Address) -> int:
    bucket = int(T0.timestamp() // limiter.config.window.total_seconds())

    return await limiter.counter.incr(0, suffix=f"authn_source:{limiter.source(address)}:{bucket}")


async def _code(call: Any) -> str | None:
    try:
        await call
    except CoreException as error:
        return error.code

    return None


@pytest.fixture
def clock() -> FrozenTimeSource:
    return FrozenTimeSource(T0)


@pytest.fixture(autouse=True)
def _frozen(clock: FrozenTimeSource) -> Any:
    with bind_time_source(clock):
        yield


# ....................... #


class TestTheConcurrencyWitness:
    """No number of concurrent requests from one source gets more than ``threshold`` failed
    checks a window: the property the reservation exists for."""

    @pytest.mark.parametrize(
        "counter",
        [lambda: _InProcessCounter(max_entries=1024), _mock_counter],
        ids=["in_process", "mock_counter"],
    )
    async def test_fifty_concurrent_wrong_passwords_reach_the_verifier_five_times(
        self, counter: Callable[[], CounterPort]
    ) -> None:
        gate = asyncio.Event()
        verifier = _Verifier(gate=gate)
        limiter = _limiter(counter(), threshold=5)
        orchestrator = _orchestrator(verifier=verifier, limiter=limiter)

        tasks = [asyncio.ensure_future(orchestrator.authenticate_with_password(BAD)) for _ in range(50)]

        # Let every task reach the verifier's gate or its refusal.
        for _ in range(20):
            await asyncio.sleep(0)

        assert verifier.calls == 5
        gate.set()
        outcomes = await asyncio.gather(*tasks, return_exceptions=True)
        codes = sorted(str(getattr(o, "code", o)) for o in outcomes)

        assert codes.count("invalid_credentials") == 5
        assert codes.count("source_limited") == 45
        # A refusal keeps its unit too: nothing it reserved is left to return to a count an
        # operator has cleared since.
        assert await _count(limiter, OWNER) == 50, "the failures and the refusals are kept"


# ....................... #


class TestReservation:
    async def test_a_failure_keeps_its_unit_and_a_success_gives_it_back(self) -> None:
        limiter = _limiter()
        orchestrator = _orchestrator(limiter=limiter)

        assert await _code(orchestrator.authenticate_with_password(BAD)) == "invalid_credentials"
        assert await _count(limiter, OWNER) == 1

        await orchestrator.authenticate_with_password(GOOD)

        assert await _count(limiter, OWNER) == 1, "a success never resets a source"

    async def test_a_source_over_its_limit_is_refused_until_the_window_ends(
        self, clock: FrozenTimeSource
    ) -> None:
        limiter = _limiter(threshold=2)
        orchestrator = _orchestrator(limiter=limiter)

        for _ in range(2):
            await _code(orchestrator.authenticate_with_password(BAD))

        with pytest.raises(CoreException) as refused:
            await orchestrator.authenticate_with_password(GOOD)

        assert refused.value.kind is ExceptionKind.THROTTLED
        assert refused.value.code == "source_limited"
        assert refused.value.details == {"retry_at": datetime(2026, 6, 12, 12, 15, tzinfo=UTC)}
        assert await _count(limiter, OWNER) == 3, "the refusal keeps its unit"

        clock.instant = datetime(2026, 6, 12, 12, 15, tzinfo=UTC)
        await orchestrator.authenticate_with_password(GOOD)

    async def test_a_refusal_returning_nothing_cannot_undo_a_failure_after_a_reset(self) -> None:
        # On a shared counter a refusal's return could still be in flight when an operator
        # clears the source, and land on the new count. A refusal keeps its unit, so nothing
        # lands: the failure after the reset still counts.
        counter = _Recording(_mock_counter())
        limiter = _limiter(counter, threshold=1)

        async with limiter.attempt(OWNER) as first:
            first.fail()

        with pytest.raises(CoreException) as refused:
            async with limiter.attempt(OWNER):
                pass

        assert refused.value.code == "source_limited"
        assert [verb for verb, _, _ in counter.calls] == ["incr", "incr"], "the refusal returned nothing"

        await limiter.forget(OWNER)

        async with limiter.attempt(OWNER) as after:
            after.fail()

        with pytest.raises(CoreException) as again:
            async with limiter.attempt(OWNER):
                pass

        assert again.value.code == "source_limited"

    async def test_a_lockout_refusal_gives_the_unit_back(self) -> None:
        counter = _mock_counter()
        limiter = _limiter()
        lockout = LoginLockoutGuard(counter=counter, config=LockoutConfig(threshold=1))
        orchestrator = _orchestrator(limiter=limiter, lockout=lockout)

        await _code(orchestrator.authenticate_with_password(BAD))
        assert await _code(orchestrator.authenticate_with_password(GOOD)) == "login_locked"

        assert await _count(limiter, OWNER) == 1, "no credential was checked"

    async def test_an_infrastructure_error_gives_the_unit_back(self) -> None:
        limiter = _limiter()
        orchestrator = _orchestrator(
            limiter=limiter, verifier=_Verifier(fail_with=exc.infrastructure("store down"))
        )

        assert await _code(orchestrator.authenticate_with_password(BAD)) is not None
        assert await _count(limiter, OWNER) == 0

    async def test_a_cancelled_check_gives_the_unit_back(self) -> None:
        gate = asyncio.Event()
        limiter = _limiter()
        task = asyncio.ensure_future(
            _orchestrator(limiter=limiter, verifier=_Verifier(gate=gate)).authenticate_with_password(BAD)
        )

        for _ in range(5):
            await asyncio.sleep(0)

        assert await _count(limiter, OWNER) == 1
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert await _count(limiter, OWNER) == 0

    async def test_a_give_back_after_the_window_rolled_over_returns_the_old_bucket(
        self, clock: FrozenTimeSource
    ) -> None:
        gate = asyncio.Event()
        limiter = _limiter()
        task = asyncio.ensure_future(
            _orchestrator(limiter=limiter, verifier=_Verifier(gate=gate)).authenticate_with_password(GOOD)
        )

        for _ in range(5):
            await asyncio.sleep(0)

        clock.instant = T0 + timedelta(minutes=15)
        gate.set()
        await task

        clock.instant = T0
        assert await _count(limiter, OWNER) == 0, "the old bucket got its unit back"

        clock.instant = T0 + timedelta(minutes=15)
        bucket = int(clock.instant.timestamp() // limiter.config.window.total_seconds())
        new = await limiter.counter.incr(0, suffix=f"authn_source:{limiter.source(OWNER)}:{bucket}")

        assert new == 0, "the new bucket was not decremented into a free attempt"

    async def test_a_failing_give_back_is_logged_and_the_outcome_stands(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        warnings: list[str] = []
        monkeypatch.setattr(
            source_limit_module,
            "_logger",
            SimpleNamespace(warning=lambda event, **extras: warnings.append(event)),
        )
        counter = _Recording(_InProcessCounter(max_entries=16))
        counter.fail_decr = True
        orchestrator = _orchestrator(limiter=_limiter(counter))

        result = await orchestrator.authenticate_with_password(GOOD)

        assert result.identity.principal_id == PRINCIPAL
        assert len(warnings) == 1

    async def test_a_cancellation_during_the_give_back_propagates(self) -> None:
        held = asyncio.Event()

        class _SlowDecr(_Recording):
            async def decr(self, by: int = 1, *, suffix: str | None = None, **kw: Any) -> int:
                held.set()
                await asyncio.Event().wait()  # never set: only a cancellation ends it

                return 0

        orchestrator = _orchestrator(limiter=_limiter(_SlowDecr(_InProcessCounter(max_entries=16))))
        task = asyncio.ensure_future(orchestrator.authenticate_with_password(GOOD))

        async with asyncio.timeout(5):
            await held.wait()

        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            async with asyncio.timeout(5):
                await task

    async def test_without_an_address_nothing_is_reserved(self) -> None:
        counter = _Recording(_InProcessCounter(max_entries=16))
        orchestrator = _orchestrator(limiter=_limiter(counter, threshold=1), address=_Address(None))

        for _ in range(3):
            assert await _code(orchestrator.authenticate_with_password(BAD)) == "invalid_credentials"

        assert counter.calls == []

    async def test_forget_clears_the_current_window(self) -> None:
        limiter = _limiter(threshold=1)
        orchestrator = _orchestrator(limiter=limiter)

        await _code(orchestrator.authenticate_with_password(BAD))
        assert await _code(orchestrator.authenticate_with_password(GOOD)) == "source_limited"

        await limiter.forget(OWNER)

        await orchestrator.authenticate_with_password(GOOD)

    async def test_one_built_orchestrator_counts_each_bound_address_on_its_own_source(self) -> None:
        limiter = _limiter(threshold=1)
        address = _Address(OWNER)
        orchestrator = _orchestrator(limiter=limiter, address=address)

        await _code(orchestrator.authenticate_with_password(BAD))
        address.current = STRANGER

        await orchestrator.authenticate_with_password(GOOD)
        assert await _count(limiter, OWNER) == 1
        assert await _count(limiter, STRANGER) == 0


# ....................... #


class TestSources:
    async def test_given_back_attempts_hold_no_slot_in_the_in_process_store(self) -> None:
        # Attempts given back from fresh sources must not evict a source's failures.
        limiter = _limiter(_InProcessCounter(max_entries=2), threshold=1)
        attacker = ip_address("198.51.100.7")

        async with limiter.attempt(attacker) as attempt:
            attempt.fail()

        for n in range(4):
            async with limiter.attempt(ip_address(f"2001:db8:{n}::1")):
                pass

        async def again() -> None:
            async with limiter.attempt(attacker):
                pass

        assert await _code(again()) == "source_limited"

    def test_ipv6_groups_by_slash_64(self) -> None:
        limiter = _limiter()

        assert limiter.source(ip_address("2001:db8::1")) == limiter.source(
            ip_address("2001:db8::ffff:1")
        )
        assert limiter.source(ip_address("2001:db8::1")) != limiter.source(
            ip_address("2001:db8:0:1::1")
        )

    def test_ipv4_mapped_addresses_are_unmapped_first(self) -> None:
        limiter = _limiter()

        assert limiter.source(ip_address("::ffff:203.0.113.7")) == limiter.source(
            ip_address("203.0.113.7")
        )
        assert limiter.source(ip_address("::ffff:203.0.113.7")) != limiter.source(
            ip_address("::ffff:203.0.113.8")
        )

    def test_a_zone_id_is_dropped(self) -> None:
        limiter = _limiter(ipv6_prefix=128)

        assert limiter.source(ip_address("fe80::1%eth0")) == limiter.source(ip_address("fe80::1"))

    def test_a_wider_ipv4_prefix_groups_neighbours(self) -> None:
        limiter = _limiter(ipv4_prefix=24)

        assert limiter.source(ip_address("203.0.113.7")) == limiter.source(ip_address("203.0.113.200"))

    @pytest.mark.parametrize(
        "config",
        [
            {"threshold": 0},
            {"window": timedelta(0)},
            {"familiar_for": timedelta(days=-1)},
            {"ipv4_prefix": 7},
            {"ipv6_prefix": 129},
            {"max_sources": 0},
        ],
    )
    def test_a_config_out_of_range_is_refused(self, config: dict[str, Any]) -> None:
        with pytest.raises(CoreException) as refused:
            SourceLimitConfig(**config)

        assert refused.value.kind is ExceptionKind.CONFIGURATION


# ....................... #


class TestEvents:
    async def test_a_refusal_emits_source_limited_with_the_source_digest(self) -> None:
        sink = _Sink()
        limiter = _limiter(threshold=1)
        orchestrator = _orchestrator(limiter=limiter, sink=sink)

        await _code(orchestrator.authenticate_with_password(BAD))
        await _code(orchestrator.authenticate_with_password(BAD))
        await _code(orchestrator.authenticate_with_password(BAD))

        refused = [e for e in sink.events if e.kind is AuthnEventKind.SOURCE_LIMITED]

        assert len(refused) == 2, "re-emitted on every refused attempt"
        assert refused[0].details == {"source": limiter.source(OWNER)[:16]}
        assert refused[0].login_digest == login_digest("alice")
        assert str(OWNER) not in repr(refused[0])


# ....................... #


def _pair(key: str, address: IPv4Address | IPv6Address, limiter: SourceLimiter) -> str:
    return pair_lockout_key(key, limiter.source(address))


class TestPairKeys:
    """With a lockout and a source limit, a call with an address counts its lockout per
    (login, source), with a backstop on the login alone and a pass for familiar sources."""

    def _wired(
        self,
        address: _Address,
        *,
        backstop: int = 8,
        completes_login: bool = True,
    ) -> tuple[AuthnOrchestrator, MockCounterAdapter, SourceLimiter]:
        counter = _mock_counter()
        limiter = _limiter(threshold=100, login_backstop=LockoutConfig(threshold=backstop))
        lockout = LoginLockoutGuard(counter=counter, config=LockoutConfig(threshold=3))

        return (
            _orchestrator(
                limiter=limiter,
                lockout=lockout,
                address=address,
                completes_login=completes_login,
            ),
            counter,
            limiter,
        )

    async def test_a_strangers_failures_never_lock_the_owners_familiar_pair(self) -> None:
        address = _Address(OWNER)
        orchestrator, _, _ = self._wired(address, backstop=6)

        await orchestrator.authenticate_with_password(GOOD)  # the owner's source becomes familiar

        # Strangers on two sources fill their own pairs, and with them the backstop.
        for octet in (9, 10):
            address.current = ip_address(f"203.0.113.{octet}")

            for _ in range(3):
                assert await _code(orchestrator.authenticate_with_password(BAD)) == "invalid_credentials"

            assert await _code(orchestrator.authenticate_with_password(BAD)) == "login_locked"

        address.current = ip_address("203.0.113.11")
        assert await _code(orchestrator.authenticate_with_password(GOOD)) == "login_locked", (
            "the backstop locks an unfamiliar source"
        )

        address.current = OWNER
        await orchestrator.authenticate_with_password(GOOD)

    async def test_the_backstop_survives_a_completed_login(self) -> None:
        address = _Address(STRANGER)
        orchestrator, counter, limiter = self._wired(address, backstop=2)
        backstop = LoginLockoutGuard(counter=counter, config=LockoutConfig(threshold=2))
        key = backstop_lockout_key(login_digest("alice"))

        await _code(orchestrator.authenticate_with_password(BAD))
        address.current = OWNER
        await _code(orchestrator.authenticate_with_password(BAD))

        assert await backstop.is_locked(key)
        assert await _code(orchestrator.authenticate_with_password(GOOD)) == "login_locked"

        # Familiar now (marked by hand, as a login before the attack would have).
        pair = _pair(login_digest("alice"), OWNER, limiter)
        await mark_familiar(counter, pair, timedelta(days=30))
        await orchestrator.authenticate_with_password(GOOD)

        assert await backstop.is_locked(key), "a completed login does not reset the backstop"

    async def test_a_familiar_pairs_failures_still_count_toward_the_backstop(self) -> None:
        address = _Address(OWNER)
        orchestrator, _, _ = self._wired(address, backstop=2)

        await orchestrator.authenticate_with_password(GOOD)
        await _code(orchestrator.authenticate_with_password(BAD))
        await _code(orchestrator.authenticate_with_password(BAD))

        address.current = STRANGER
        assert await _code(orchestrator.authenticate_with_password(GOOD)) == "login_locked"

    async def test_a_completed_login_resets_its_pair_and_refreshes_familiarity(
        self, clock: FrozenTimeSource
    ) -> None:
        address = _Address(OWNER)
        orchestrator, counter, limiter = self._wired(address)
        pair = _pair(login_digest("alice"), OWNER, limiter)
        lockout = LoginLockoutGuard(counter=counter, config=LockoutConfig(threshold=3))

        await _code(orchestrator.authenticate_with_password(BAD))
        await _code(orchestrator.authenticate_with_password(BAD))
        await orchestrator.authenticate_with_password(GOOD)

        assert await counter.incr(0, suffix=lockout._suffix(pair)) == 0  # pyright: ignore[reportPrivateUsage]
        assert await is_familiar(counter, pair)

        clock.instant = T0 + timedelta(days=29)
        await orchestrator.authenticate_with_password(GOOD)
        clock.instant = T0 + timedelta(days=58)

        assert await is_familiar(counter, pair), "restarted at day 29"

        clock.instant = T0 + timedelta(days=60)
        assert not await is_familiar(counter, pair)

    async def test_familiarity_lapses_on_a_counter_that_cannot_expire_keys(
        self, clock: FrozenTimeSource
    ) -> None:
        counter = _NoExpiry(_mock_counter())
        await mark_familiar(counter, "pair", timedelta(days=30))

        assert await is_familiar(counter, "pair")

        clock.instant = T0 + timedelta(days=31)

        assert not await is_familiar(counter, "pair")

    async def test_real_and_unknown_logins_make_the_same_counter_calls(self) -> None:
        def shape(calls: list[tuple[str, int, str | None]]) -> list[tuple[str, int]]:
            return [(verb, amount) for verb, amount, _ in calls]

        recorded: list[list[tuple[str, int, str | None]]] = []

        for credentials in (BAD, UNKNOWN):
            counter = _Recording(_mock_counter())
            limiter = _limiter(counter, threshold=100)
            lockout = LoginLockoutGuard(counter=counter)
            orchestrator = _orchestrator(limiter=limiter, lockout=lockout)
            await _code(orchestrator.authenticate_with_password(credentials))
            recorded.append(counter.calls)

        assert shape(recorded[0]) == shape(recorded[1])

    async def test_without_an_address_the_counter_calls_are_todays(self) -> None:
        def run(limiter: SourceLimiter | None, counter: _Recording) -> Any:
            lockout = LoginLockoutGuard(counter=counter)
            orchestrator = _orchestrator(limiter=limiter, lockout=lockout, address=_Address(None))

            return orchestrator.authenticate_with_password(BAD)

        today = _Recording(_mock_counter())
        await _code(run(None, today))
        limited = _Recording(_mock_counter())
        await _code(run(_limiter(limited), limited))

        assert limited.calls == today.calls
        assert [suffix for _, _, suffix in today.calls] == [
            f"authn_lockout:{login_digest('alice')}:{int(T0.timestamp() // 900)}"
        ] * 2

    async def test_without_a_lockout_the_source_limit_pairs_nothing(self) -> None:
        counter = _Recording(_mock_counter())
        orchestrator = _orchestrator(limiter=_limiter(counter))

        await _code(orchestrator.authenticate_with_password(BAD))

        assert all(suffix and suffix.startswith("authn_source:") for _, _, suffix in counter.calls)

    async def test_a_passkey_login_counts_on_its_pair(self) -> None:
        address = _Address(OWNER)
        orchestrator, counter, limiter = self._wired(address)
        credentials = WebAuthnAssertionCredentials(
            ceremony_id="c", credential={"rawId": "cred-1", "signature": "bad"}
        )
        lockout = LoginLockoutGuard(counter=counter, config=LockoutConfig(threshold=3))

        await _code(orchestrator.authenticate_with_webauthn(credentials))

        pair = _pair(webauthn_lockout_key("cred-1"), OWNER, limiter)
        assert await counter.incr(0, suffix=lockout._suffix(pair)) == 1  # pyright: ignore[reportPrivateUsage]
        assert await counter.incr(0, suffix=lockout._suffix(webauthn_lockout_key("cred-1"))) == 0  # pyright: ignore[reportPrivateUsage]

    async def test_mfa_first_factor_marks_the_pair_familiar_and_leaves_the_bare_key(self) -> None:
        address = _Address(OWNER)
        orchestrator, counter, limiter = self._wired(address, completes_login=False)
        sink = _Sink()
        orchestrator = _orchestrator(
            limiter=orchestrator.source_limit,
            lockout=orchestrator.lockout,
            address=address,
            completes_login=False,
            sink=sink,
        )
        digest = login_digest("alice")
        pair = _pair(digest, OWNER, limiter)
        lockout = LoginLockoutGuard(counter=counter, config=LockoutConfig(threshold=3))
        await lockout.record_failure(digest)  # a second-factor failure on the ticket's bare key

        await _code(orchestrator.authenticate_with_password(BAD))
        await orchestrator.authenticate_with_password(GOOD)

        assert await counter.incr(0, suffix=lockout._suffix(pair)) == 0  # pyright: ignore[reportPrivateUsage]
        assert await is_familiar(counter, pair)
        assert await counter.incr(0, suffix=lockout._suffix(digest)) == 1, (  # pyright: ignore[reportPrivateUsage]
            "the bare key, which second factors count on, is not reset"
        )
        assert not [e for e in sink.events if e.kind is AuthnEventKind.LOGIN_SUCCEEDED]
