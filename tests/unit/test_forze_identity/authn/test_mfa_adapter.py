"""The multi-factor login adapter over the mock document store.

``begin`` decides what a passed password still needs; ``verify`` checks the second factor of a
ticket in a fixed order (live ticket, offered factor, attempts left, lockout, claim, check,
consume); ``challenge`` starts the TOTP enrolment of an enrolment ticket.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.authn import (
    AMR_MAX_METHODS,
    AuthnContext,
    AuthnEvent,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnEventSink,
    AuthnIdentity,
    AuthnResult,
    MfaPolicy,
    PasswordFactor,
    RecoveryCodeFactor,
    TotpFactor,
    login_digest,
    principal_digest,
)
from forze.application.contracts.authn.admission import current_authn_admission
from forze.application.execution import ExecutionContext
from forze.application.integrations.authn import LockoutConfig, LoginLockoutGuard
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import FrozenTimeSource, monotonic
from forze.testing import context_from_deps
from forze_identity.authn.adapters import PasswordAccountKnowledgeFactor
from forze_identity.authn.adapters.mfa import MfaAdapter
from forze_identity.authn.application.specs import password_account_spec
from forze_identity.authn.services import (
    AdmittedSession,
    FreshEpoch,
    PasswordConfig,
    PasswordService,
    RevocationStates,
    admitted_just_now,
    remember_admitted_session,
)
from forze_mock import MockDepsModule, MockState
from forze_mock.adapters.counter import MockCounterAdapter
from tests.support.knowledge_factor import AppKnowledge
from tests.support.second_factor_conformance import (
    challenge_store,
    code_for,
    enrol,
    first_factor,
    frozen_clock,
    mfa_adapter,
    recovery_adapter,
    run_mfa_ticket_concurrency_scenario,
    totp_adapter,
    wrong_code,
)

pytestmark = pytest.mark.unit

# ----------------------- #

_OPTIONAL = MfaPolicy(mode="optional", factors=frozenset({"totp", "recovery_code"}))
_REQUIRED = MfaPolicy(mode="required", factors=frozenset({"totp", "recovery_code"}))
_KEY = "login-key"
_HASHER = PasswordService(config=PasswordConfig(time_cost=1, memory_cost=8, parallelism=1))


class _Sink(AuthnEventSink):
    def __init__(self) -> None:
        self.events: list[AuthnEvent] = []

    async def record(self, event: AuthnEvent) -> None:
        self.events.append(event)

    def kinds(self) -> list[AuthnEventKind]:
        return [event.kind for event in self.events]


class _Env:
    """Mock documents, a lockout over the mock counter, an event sink and the adapter."""

    def __init__(
        self, *, policy: MfaPolicy = _OPTIONAL, threshold: int = 3, **kwargs: Any
    ) -> None:
        self.ctx: ExecutionContext = context_from_deps(MockDepsModule()())
        self.sink = _Sink()
        self.guard = LoginLockoutGuard(
            counter=MockCounterAdapter(state=MockState(), namespace="lockout"),
            config=LockoutConfig(threshold=threshold, window=timedelta(minutes=15)),
        )
        self.mfa = self.adapter(policy=policy, **kwargs)

    def adapter(self, **kwargs: Any) -> MfaAdapter:
        events = AuthnEventEmitter(sink=self.sink, route="main")
        kwargs.setdefault("recovery_codes", recovery_adapter(self.ctx, events=events))
        kwargs.setdefault("lockout", self.guard)

        return mfa_adapter(self.ctx, events=events, **kwargs)

    async def ticket(self, principal: UUID, clock: FrozenTimeSource) -> str:
        pending = await self.mfa.begin(first_factor(principal, clock.instant), lockout_key=_KEY)

        if pending is None:
            raise AssertionError("expected a ticket")

        return pending.ticket

    async def attempts(self, ticket: str) -> int:
        row = await challenge_store(self.ctx).find_live("mfa_ticket", ticket)

        if row is None:
            raise AssertionError("the ticket is not live")

        return row.attempts


async def _refused(call: Any, code: str) -> CoreException:
    with pytest.raises(CoreException) as caught:
        await call

    assert caught.value.code == code

    return caught.value


# ....................... #


async def test_a_ticket_is_used_once_and_never_exceeds_its_attempts() -> None:
    await run_mfa_ticket_concurrency_scenario(context_from_deps(MockDepsModule()()))


class TestBegin:
    async def test_optional_completes_a_login_with_nothing_to_ask(self) -> None:
        env = _Env()
        lone, coded = uuid4(), uuid4()
        await recovery_adapter(env.ctx).generate(AuthnIdentity(principal_id=coded))

        with frozen_clock() as clock:
            for principal in (lone, coded):
                assert await env.mfa.begin(first_factor(principal, clock.instant), lockout_key=_KEY) is None

        assert env.sink.kinds() == [AuthnEventKind.LOGIN_SUCCEEDED] * 2
        assert env.sink.events[0].login_digest == _KEY

    async def test_a_completed_begin_resets_the_first_factors_key(self) -> None:
        env = _Env(threshold=2)

        with frozen_clock() as clock:
            await env.guard.record_failure(_KEY)
            await env.mfa.begin(first_factor(uuid4(), clock.instant), lockout_key=_KEY)
            await env.guard.record_failure(_KEY)

            assert await env.guard.locked_until(_KEY) is None

    async def test_a_holder_of_totp_gets_a_ticket_listing_its_factors(self) -> None:
        env = _Env()
        principal = uuid4()

        with frozen_clock() as clock:
            await enrol(totp_adapter(env.ctx), principal, clock.instant)
            only_totp = await env.mfa.begin(first_factor(principal, clock.instant), lockout_key=_KEY)
            await recovery_adapter(env.ctx).generate(AuthnIdentity(principal_id=principal))
            both = await env.mfa.begin(first_factor(principal, clock.instant), lockout_key=_KEY)

        assert only_totp is not None and only_totp.factors == ("totp",)
        assert not only_totp.enrolment_required
        assert only_totp.expires_at == clock.instant + _OPTIONAL.ticket_ttl
        assert both is not None and both.factors == ("totp", "recovery_code")
        assert env.sink.kinds() == [AuthnEventKind.SECOND_FACTOR_REQUIRED] * 2
        assert env.sink.events[1].details == {"factors": "totp,recovery_code", "enrol": "false"}

    async def test_a_factor_the_policy_does_not_offer_is_never_asked(self) -> None:
        env = _Env(
            policy=MfaPolicy(mode="optional", factors=frozenset({"password"})),
            knowledge=PasswordAccountKnowledgeFactor(
                password_svc=_HASHER,
                pa_qry=context_from_deps(MockDepsModule()()).doc.query(password_account_spec),
            ),
        )
        principal = uuid4()

        with frozen_clock() as clock:
            await enrol(totp_adapter(env.ctx), principal, clock.instant)

            assert await env.mfa.begin(first_factor(principal, clock.instant), lockout_key=_KEY) is None

    @pytest.mark.parametrize("codes", [False, True], ids=["nothing", "recovery-codes-only"])
    async def test_required_hands_an_unenrolled_principal_an_enrolment_ticket(
        self, codes: bool
    ) -> None:
        env = _Env(policy=_REQUIRED)
        principal = uuid4()

        if codes:
            await recovery_adapter(env.ctx).generate(AuthnIdentity(principal_id=principal))

        with frozen_clock() as clock:
            pending = await env.mfa.begin(first_factor(principal, clock.instant), lockout_key=_KEY)

        assert pending is not None
        assert pending.enrolment_required
        assert pending.factors == ("totp",)
        assert AuthnEventKind.LOGIN_SUCCEEDED not in env.sink.kinds()


class TestVerify:
    async def test_totp_completes_the_login_with_both_factors(self) -> None:
        env = _Env()
        principal = uuid4()

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)
            first_at = clock.instant
            ticket = await env.ticket(principal, clock)
            clock.instant += timedelta(minutes=4)

            result = await env.mfa.verify(ticket, TotpFactor(code=code_for(enrolment, clock.instant)))

            await _refused(env.mfa.verify(ticket, TotpFactor(code="123456")), "mfa_ticket_invalid")

        context = result.identity.context
        assert result.identity.principal_id == principal
        assert context is not None
        assert context.amr == frozenset({"pwd", "otp", "mfa"})
        # The older of the two checks, so the password never looks fresher than it is.
        assert context.auth_time == first_at
        assert env.sink.kinds()[-1] is AuthnEventKind.LOGIN_SUCCEEDED
        assert env.sink.events[-1].details == {"amr": "mfa,otp,pwd"}

    async def test_a_completed_login_forgets_a_token_verified_before_it(self) -> None:
        env = _Env()
        principal = uuid4()

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)
            ticket = await env.ticket(principal, clock)
            session = AdmittedSession(
                principal_id=principal, session_id=uuid4(), family_id=None, epoch=1
            )
            states = RevocationStates(route="states", ttl=timedelta(minutes=1))
            remember_admitted_session(
                session,
                fresh=FreshEpoch(principal_id=principal, states=states, until=monotonic() + 60),
            )
            clock.instant += timedelta(seconds=30)

            await env.mfa.verify(ticket, TotpFactor(code=code_for(enrolment, clock.instant)))

        # The issue that follows reads the principal and re-checks this login, not the token.
        assert admitted_just_now(principal) is None
        assert current_authn_admission() is None

    async def test_the_first_correct_try_consumes_the_row_it_claimed(self) -> None:
        env = _Env()
        principal = uuid4()

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)
            ticket = await env.ticket(principal, clock)
            row = await challenge_store(env.ctx).find_live("mfa_ticket", ticket)
            clock.instant += timedelta(seconds=30)
            await env.mfa.verify(ticket, TotpFactor(code=code_for(enrolment, clock.instant)))
            used = await challenge_store(env.ctx).qry.get(row.id) if row is not None else None

        assert used is not None and used.attempts == 1 and used.used_at is not None

    async def test_a_recovery_code_completes_the_login_and_spends_the_code(self) -> None:
        env = _Env()
        principal = uuid4()

        with frozen_clock() as clock:
            await enrol(totp_adapter(env.ctx), principal, clock.instant)
            codes = await recovery_adapter(env.ctx).generate(AuthnIdentity(principal_id=principal))
            ticket = await env.ticket(principal, clock)

            result = await env.mfa.verify(ticket, RecoveryCodeFactor(code=codes[0]))

        assert result.identity.context is not None
        assert result.identity.context.amr == frozenset({"pwd", "recovery", "mfa"})
        assert env.sink.kinds()[-2:] == [
            AuthnEventKind.RECOVERY_CODE_USED,
            AuthnEventKind.LOGIN_SUCCEEDED,
        ]
        assert await recovery_adapter(env.ctx).remaining(AuthnIdentity(principal_id=principal)) == 9

    async def test_another_principals_recovery_code_fails_like_a_wrong_one(self) -> None:
        env = _Env()
        principal, other = uuid4(), uuid4()

        with frozen_clock() as clock:
            await enrol(totp_adapter(env.ctx), principal, clock.instant)
            await recovery_adapter(env.ctx).generate(AuthnIdentity(principal_id=principal))
            theirs = await recovery_adapter(env.ctx).generate(AuthnIdentity(principal_id=other))
            ticket = await env.ticket(principal, clock)

            await _refused(
                env.mfa.verify(ticket, RecoveryCodeFactor(code=theirs[0])), "invalid_credentials"
            )

        failed = env.sink.events[-1]
        assert failed.kind is AuthnEventKind.LOGIN_FAILED
        assert failed.details == {"stage": "second_factor", "factor": "recovery_code"}
        assert failed.login_digest == _KEY
        assert await recovery_adapter(env.ctx).remaining(AuthnIdentity(principal_id=other)) == 10

    async def test_an_expired_ticket_is_invalid(self) -> None:
        env = _Env()
        principal = uuid4()

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)
            ticket = await env.ticket(principal, clock)
            clock.instant += _OPTIONAL.ticket_ttl

            await _refused(
                env.mfa.verify(ticket, TotpFactor(code=code_for(enrolment, clock.instant))),
                "mfa_ticket_invalid",
            )

    async def test_a_ticket_whose_attempts_ran_out_is_invalid(self) -> None:
        env = _Env(threshold=10)
        principal = uuid4()

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)
            ticket = await env.ticket(principal, clock)

            for _ in range(_OPTIONAL.ticket_attempts):
                await _refused(env.mfa.verify(ticket, TotpFactor(code=wrong_code(enrolment.secret, clock.instant))), "invalid_credentials")

            clock.instant += timedelta(seconds=30)
            await _refused(
                env.mfa.verify(ticket, TotpFactor(code=code_for(enrolment, clock.instant))),
                "mfa_ticket_invalid",
            )

    @pytest.mark.parametrize("token", ["", "not base64 !", "A" * 43])
    async def test_an_unknown_ticket_is_invalid(self, token: str) -> None:
        await _refused(_Env().mfa.verify(token, TotpFactor(code="123456")), "mfa_ticket_invalid")

    async def test_an_unoffered_factor_claims_no_attempt(self) -> None:
        env = _Env(policy=MfaPolicy(mode="optional", factors=frozenset({"totp"})))
        principal = uuid4()

        with frozen_clock() as clock:
            await enrol(totp_adapter(env.ctx), principal, clock.instant)
            codes = await recovery_adapter(env.ctx).generate(AuthnIdentity(principal_id=principal))
            ticket = await env.ticket(principal, clock)

            refused = await _refused(
                env.mfa.verify(ticket, RecoveryCodeFactor(code=codes[0])), "factor_unavailable"
            )
            await _refused(env.mfa.verify(ticket, PasswordFactor(password="pw")), "factor_unavailable")

            assert await env.attempts(ticket) == 0

        assert refused.kind.value == "precondition"
        assert await recovery_adapter(env.ctx).remaining(AuthnIdentity(principal_id=principal)) == 10

    async def test_a_factor_the_policy_stopped_offering_is_unavailable(self) -> None:
        env = _Env()
        principal = uuid4()

        with frozen_clock() as clock:
            await enrol(totp_adapter(env.ctx), principal, clock.instant)
            codes = await recovery_adapter(env.ctx).generate(AuthnIdentity(principal_id=principal))
            ticket = await env.ticket(principal, clock)
            narrowed = env.adapter(policy=MfaPolicy(mode="optional", factors=frozenset({"totp"})))

            await _refused(narrowed.verify(ticket, RecoveryCodeFactor(code=codes[0])), "factor_unavailable")

    async def test_failures_count_on_the_tickets_key_and_lock_before_any_claim(self) -> None:
        env = _Env(threshold=2)
        principal = uuid4()

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)
            first = await env.ticket(principal, clock)
            await _refused(env.mfa.verify(first, TotpFactor(code=wrong_code(enrolment.secret, clock.instant))), "invalid_credentials")
            second = await env.ticket(principal, clock)
            await _refused(env.mfa.verify(second, TotpFactor(code=wrong_code(enrolment.secret, clock.instant))), "invalid_credentials")

            assert await env.guard.locked_until(_KEY) is not None

            third = await env.ticket(principal, clock)
            clock.instant += timedelta(seconds=30)
            await _refused(
                env.mfa.verify(third, TotpFactor(code=code_for(enrolment, clock.instant))),
                "login_locked",
            )

            assert await env.attempts(third) == 0

        assert env.sink.kinds()[-1] is AuthnEventKind.LOGIN_LOCKED
        assert env.sink.events[-1].details == {"stage": "second_factor"}


    async def test_failures_lock_the_principal_whichever_login_started_the_ticket(self) -> None:
        # A password account accepts its username and its email: alternating them must not buy
        # a fresh budget of guesses.
        env = _Env(threshold=2)
        principal = uuid4()

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)

            for login_key in ("username-key", "email-key"):
                pending = await env.mfa.begin(
                    first_factor(principal, clock.instant), lockout_key=login_key
                )
                assert pending is not None
                await _refused(
                    env.mfa.verify(pending.ticket, TotpFactor(code=wrong_code(enrolment.secret, clock.instant))),
                    "invalid_credentials",
                )

            assert await env.guard.locked_until(principal_digest(principal)) is not None

            third = await env.mfa.begin(first_factor(principal, clock.instant), lockout_key="x")
            assert third is not None
            clock.instant += timedelta(seconds=30)
            await _refused(
                env.mfa.verify(third.ticket, TotpFactor(code=code_for(enrolment, clock.instant))),
                "login_locked",
            )

    async def test_a_login_without_a_login_key_never_resets_the_principal_key(self) -> None:
        # The ticket's key is then the principal's, which a success must leave to expire.
        env = _Env(threshold=2)
        principal = uuid4()

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)
            await env.guard.record_failure(principal_digest(principal))
            pending = await env.mfa.begin(first_factor(principal, clock.instant), lockout_key=None)
            assert pending is not None
            clock.instant += timedelta(seconds=30)
            await env.mfa.verify(
                pending.ticket, TotpFactor(code=code_for(enrolment, clock.instant))
            )
            await env.guard.record_failure(principal_digest(principal))

            assert await env.guard.locked_until(principal_digest(principal)) is not None


class TestEnrolmentTicket:
    async def test_challenge_starts_an_enrolment_and_verify_confirms_it(self) -> None:
        env = _Env(policy=_REQUIRED)
        principal = uuid4()

        with frozen_clock() as clock:
            ticket = await env.ticket(principal, clock)
            enrolment = await env.mfa.challenge(ticket, "totp")
            code = code_for(enrolment, clock.instant)

            result = await env.mfa.verify(
                ticket, TotpFactor(code=code), enrolment_id=enrolment.enrolment_id
            )

            # Enrolled now, so the next login asks for the code instead.
            pending = await env.mfa.begin(first_factor(principal, clock.instant), lockout_key=_KEY)

        assert result.identity.context is not None
        assert result.identity.context.amr == frozenset({"pwd", "otp", "mfa"})
        assert pending is not None and not pending.enrolment_required

    async def test_another_principals_enrolment_fails_like_a_wrong_code(self) -> None:
        env = _Env(policy=_REQUIRED)
        principal, other = uuid4(), uuid4()

        with frozen_clock() as clock:
            ticket = await env.ticket(principal, clock)
            theirs = await totp_adapter(env.ctx).begin_enrolment(AuthnIdentity(principal_id=other))

            await _refused(
                env.mfa.verify(
                    ticket,
                    TotpFactor(code=code_for(theirs, clock.instant)),
                    enrolment_id=theirs.enrolment_id,
                ),
                "invalid_credentials",
            )

            assert await env.attempts(ticket) == 1

    @pytest.mark.parametrize("login_key", [_KEY, None], ids=["login-key", "principal-key"])
    @pytest.mark.parametrize("stale", [False, True], ids=["wrong-code", "unknown-enrolment"])
    @pytest.mark.parametrize("totp_guarded", [False, True], ids=["mfa-guard", "both-guards"])
    async def test_a_failure_counts_once_on_each_of_the_tickets_keys(
        self, login_key: str | None, stale: bool, totp_guarded: bool
    ) -> None:
        # The principal's key counts whether or not the TOTP adapter has a lockout, and once
        # when it is the ticket's key as well.
        env = _Env(policy=_REQUIRED, threshold=2)
        totp = totp_adapter(env.ctx, lockout=env.guard) if totp_guarded else totp_adapter(env.ctx)
        mfa = env.adapter(policy=_REQUIRED, totp=totp)
        principal = uuid4()

        with frozen_clock() as clock:
            pending = await mfa.begin(first_factor(principal, clock.instant), lockout_key=login_key)
            assert pending is not None
            enrolment = await mfa.challenge(pending.ticket, "totp")
            await _refused(
                mfa.verify(
                    pending.ticket,
                    TotpFactor(code=wrong_code(enrolment.secret, clock.instant)),
                    enrolment_id="unknown" if stale else enrolment.enrolment_id,
                ),
                "invalid_credentials",
            )

            # One failure on each key, under a threshold of two: the next one locks it.
            for key in {login_key or principal_digest(principal), principal_digest(principal)}:
                assert await env.guard.locked_until(key) is None
                await env.guard.record_failure(key)
                assert await env.guard.locked_until(key) is not None

    async def test_a_ticket_with_nothing_to_start_answers_factor_unavailable(self) -> None:
        env = _Env()
        principal = uuid4()

        with frozen_clock() as clock:
            await enrol(totp_adapter(env.ctx), principal, clock.instant)
            ticket = await env.ticket(principal, clock)

            await _refused(env.mfa.challenge(ticket, "totp"), "factor_unavailable")
            await _refused(env.mfa.challenge(ticket, "recovery_code"), "factor_unavailable")
            await _refused(env.mfa.challenge("nope", "totp"), "mfa_ticket_invalid")


class TestRoutes:
    async def test_another_routes_ticket_is_invalid_and_claims_nothing(self) -> None:
        # Every route's tickets share one table; another route's policy must not complete them.
        env = _Env()
        other = env.adapter(route="other", lockout=None, acknowledge_no_lockout=True)
        principal = uuid4()

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)
            ticket = await env.ticket(principal, clock)
            clock.instant += timedelta(seconds=30)
            code = TotpFactor(code=code_for(enrolment, clock.instant))

            await _refused(other.verify(ticket, code), "mfa_ticket_invalid")
            await _refused(other.challenge(ticket, "totp"), "mfa_ticket_invalid")

            assert await env.attempts(ticket) == 0

            await env.mfa.verify(ticket, code)


class TestFirstFactorContext:
    async def test_a_context_leaving_no_room_for_the_second_factor_issues_no_ticket(
        self,
    ) -> None:
        # Completing adds the factor and ``mfa``: refused before a ticket exists, never once a
        # code is spent on it.
        env = _Env()
        principal = uuid4()

        with frozen_clock() as clock:
            await enrol(totp_adapter(env.ctx), principal, clock.instant)
            crowded = AuthnContext(
                amr=frozenset(f"m{n}" for n in range(AMR_MAX_METHODS - 1)), auth_time=clock.instant
            )
            result = AuthnResult(identity=AuthnIdentity(principal_id=principal, context=crowded))

            with pytest.raises(CoreException):
                await env.mfa.begin(result, lockout_key=_KEY)

        assert AuthnEventKind.SECOND_FACTOR_REQUIRED not in env.sink.kinds()


def _passkey_first(principal: UUID, at: datetime) -> AuthnResult:
    """A passkey login that did not verify its user, checked at *at*."""

    context = AuthnContext(amr=frozenset({"hwk"}), auth_time=at)

    return AuthnResult(identity=AuthnIdentity(principal_id=principal, context=context))


_PASSWORD = MfaPolicy(mode="optional", factors=frozenset({"password"}))
_NAMES = ("Alice", "alice", "alice@example.com")
"""Logins the app's secret opens; the first two are one login up to case."""


class TestKnowledgeFactor:
    """The ``password`` factor answered by a knowledge factor of the app's own."""

    def _env(self, **kwargs: Any) -> tuple[_Env, MagicMock]:
        env = _Env()
        spy = MagicMock(wraps=env.guard)
        app = AppKnowledge(secret="right", names=_NAMES, **kwargs)
        env.mfa = env.adapter(policy=_PASSWORD, knowledge=app, lockout=spy)

        return env, spy

    @pytest.mark.parametrize("holds", [True, False])
    async def test_password_is_listed_only_for_a_principal_holding_a_secret(
        self, holds: bool
    ) -> None:
        env, _ = self._env(holds=holds)

        with frozen_clock() as clock:
            pending = await env.mfa.begin(_passkey_first(uuid4(), clock.instant), lockout_key=_KEY)

        if holds:
            assert pending is not None and pending.factors == ("password",)

        else:
            # Optional, with nothing the principal could answer: the passkey logs in alone.
            assert pending is None

    async def test_a_right_secret_completes_the_passkeys_login(self) -> None:
        env, spy = self._env()
        principal = uuid4()

        with frozen_clock() as clock:
            passkey_at = clock.instant
            pending = await env.mfa.begin(_passkey_first(principal, passkey_at), lockout_key=_KEY)
            assert pending is not None
            clock.instant += timedelta(minutes=2)

            result = await env.mfa.verify(pending.ticket, PasswordFactor(password="right"))

        context = result.identity.context
        assert context is not None
        assert context.amr == frozenset({"hwk", "pwd", "mfa"})
        assert context.auth_time == passkey_at
        # The ticket's key and the logins reset; the principal's only expires.
        resets = [call.args[0] for call in spy.record_success.call_args_list]
        assert resets == [_KEY, login_digest("alice"), login_digest("alice@example.com")]
        assert env.sink.kinds()[-1] is AuthnEventKind.LOGIN_SUCCEEDED

    @pytest.mark.parametrize(
        "error",
        [
            None,
            exc.authentication("The key file did not open", code="key_file_refused"),
            ValueError("MAC check failed"),
            exc.internal("Key file corrupt"),
        ],
        ids=["wrong", "authentication", "value-error", "internal"],
    )
    async def test_a_failed_check_counts_on_every_key_of_the_ticket(
        self, error: Exception | None
    ) -> None:
        env, spy = self._env(error=error)
        principal = uuid4()

        with frozen_clock() as clock:
            pending = await env.mfa.begin(_passkey_first(principal, clock.instant), lockout_key=_KEY)
            assert pending is not None

            with pytest.raises(Exception) as raised:
                await env.mfa.verify(pending.ticket, PasswordFactor(password="wrong"))

        counted = [call.args[0] for call in spy.record_failure.call_args_list]
        keys = [_KEY, principal_digest(principal), login_digest("alice")]
        assert counted == [*keys, login_digest("alice@example.com")]
        assert env.sink.kinds()[-1] is AuthnEventKind.LOGIN_FAILED
        assert env.sink.events[-1].details == {"stage": "second_factor", "factor": "password"}

        if error is None or (
            isinstance(error, CoreException) and error.kind.value == "authentication"
        ):
            assert isinstance(raised.value, CoreException)
            assert raised.value.code == "invalid_credentials"

        else:
            # Counted, then raised as it is.
            assert raised.value is error

    @pytest.mark.parametrize(
        "error",
        [exc.infrastructure("Key store unreachable"), exc.timeout("Deadline elapsed")],
        ids=["infrastructure", "timeout"],
    )
    async def test_an_outage_of_the_apps_store_counts_nothing(self, error: CoreException) -> None:
        env, spy = self._env(error=error)

        with frozen_clock() as clock:
            pending = await env.mfa.begin(_passkey_first(uuid4(), clock.instant), lockout_key=_KEY)
            assert pending is not None

            with pytest.raises(CoreException) as raised:
                await env.mfa.verify(pending.ticket, PasswordFactor(password="right"))

            # The attempt is spent all the same.
            assert await env.attempts(pending.ticket) == 1

        assert raised.value is error
        spy.record_failure.assert_not_called()
        assert AuthnEventKind.LOGIN_FAILED not in env.sink.kinds()


class TestConstruction:
    def test_it_refuses_to_run_without_a_lockout_unless_acknowledged(self) -> None:
        env = _Env()

        with pytest.raises(CoreException) as refused:
            env.adapter(lockout=None, acknowledge_no_lockout=False)

        assert refused.value.code == "mfa_lockout_missing"

        env.adapter(lockout=None, acknowledge_no_lockout=True)

    @pytest.mark.parametrize("missing", ["totp", "recovery_codes"])
    def test_it_refuses_a_factor_the_policy_offers_but_nothing_checks(self, missing: str) -> None:
        with pytest.raises(CoreException) as refused:
            _Env().adapter(**{missing: None})

        assert refused.value.code == "mfa_factor_unwired"

    def test_it_refuses_a_password_the_policy_offers_without_a_knowledge_factor(self) -> None:
        with pytest.raises(CoreException) as refused:
            _Env().adapter(policy=_PASSWORD)

        assert refused.value.code == "mfa_factor_unwired"
        assert "knowledge_factors" in refused.value.summary

    def test_it_refuses_passkeys_the_policy_offers_without_their_ceremonies(self) -> None:
        # A route that only enables the method passes the module's check and stops here.
        policy = MfaPolicy(mode="optional", factors=frozenset({"totp", "webauthn"}))

        with pytest.raises(CoreException) as refused:
            _Env().adapter(policy=policy, webauthn=None)

        assert refused.value.code == "mfa_factor_unwired"


def _failing_reset(monkeypatch: pytest.MonkeyPatch, error: CoreException) -> None:
    async def record_success(self: LoginLockoutGuard, key: str) -> None:
        raise error

    monkeypatch.setattr(LoginLockoutGuard, "record_success", record_success)


class TestCompletionOutage:
    """The completing step resets the ticket's keys after the factor is spent: an outage there
    leaves the login completed, since the ticket and the factor cannot be presented again."""

    @pytest.mark.parametrize("factor", ["totp", "recovery_code", "totp_enrolment"])
    async def test_an_outage_resetting_the_keys_still_completes_the_login(
        self, factor: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _Env(policy=_REQUIRED if factor == "totp_enrolment" else _OPTIONAL)
        principal = uuid4()
        enrolment_id: str | None = None

        with frozen_clock() as clock:
            if factor == "totp_enrolment":
                ticket = await env.ticket(principal, clock)
                enrolment = await env.mfa.challenge(ticket, "totp")
                enrolment_id = enrolment.enrolment_id
                credentials: Any = TotpFactor(code=code_for(enrolment, clock.instant))

            else:
                enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)
                codes = await recovery_adapter(env.ctx).generate(AuthnIdentity(principal_id=principal))
                ticket = await env.ticket(principal, clock)
                clock.instant += timedelta(seconds=30)
                credentials = (
                    TotpFactor(code=code_for(enrolment, clock.instant))
                    if factor == "totp"
                    else RecoveryCodeFactor(code=codes[0])
                )

            _failing_reset(monkeypatch, exc.infrastructure("counter down"))

            result = await env.mfa.verify(ticket, credentials, enrolment_id=enrolment_id)

        assert result.identity.principal_id == principal
        assert env.sink.kinds()[-1] is AuthnEventKind.LOGIN_SUCCEEDED

    async def test_any_other_error_resetting_the_keys_propagates(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _Env()
        principal = uuid4()
        error = exc.internal("a defect")

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(env.ctx), principal, clock.instant)
            ticket = await env.ticket(principal, clock)
            clock.instant += timedelta(seconds=30)
            _failing_reset(monkeypatch, error)

            await _refused(
                env.mfa.verify(ticket, TotpFactor(code=code_for(enrolment, clock.instant))),
                error.code,
            )
