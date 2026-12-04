"""Passkeys checked after a first factor: a login's second factor and a re-check.

An assertion ceremony lists the principal's active passkeys and is bound to what began it, a
ticket or a session, so neither answers the other; the multi-factor login refuses an answer of
the wrong kind for its ticket; and the re-check counts a failed passkey on the principal's key.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest

pytest.importorskip("fido2")
pytest.importorskip("argon2")

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEvent,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnEventSink,
    AuthnIdentity,
    AuthnResult,
    MfaPolicy,
    PasswordFactor,
    WebAuthnAssertionCredentials,
    WebAuthnRegistrationCredentials,
    login_digest,
    principal_digest,
)
from forze.application.contracts.authn.admission import current_authn_admission
from forze.application.execution import ExecutionContext
from forze.application.integrations.authn import LockoutConfig, LoginLockoutGuard
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import FrozenTimeSource, bind_time_source, monotonic, utcnow
from forze.testing import context_from_deps
from forze_identity.authn import AuthnDepsModule
from forze_identity.authn.adapters import PasswordAccountKnowledgeFactor
from forze_identity.authn.adapters.reauthentication import ReauthenticationAdapter
from forze_identity.authn.adapters.webauthn import WebAuthnAdapter
from forze_identity.authn.application.specs import password_account_spec
from forze_identity.authn.domain.models.account import (
    CreatePasswordAccountCmd,
    UpdatePasswordAccountCmd,
)
from forze_identity.authn.services import (
    AdmittedSession,
    FreshEpoch,
    PasswordConfig,
    PasswordService,
    RevocationStates,
    remember_admitted_session,
)
from forze_identity.authn.services.webauthn import b64url
from forze_mock import MockDepsModule, MockState
from forze_mock.adapters.counter import MockCounterAdapter
from forze_mock.adapters.identity import MockReauthenticationPort
from tests.support.authn_stacks import AUTHN_KERNEL, WEBAUTHN_CONFIG
from tests.support.second_factor_conformance import challenge_store, mfa_adapter
from tests.support.webauthn_conformance import (
    authenticator,
    lifecycle_adapter,
    register,
    webauthn_adapter,
)

pytestmark = pytest.mark.unit

# ----------------------- #

_HASHER = PasswordService(config=PasswordConfig(time_cost=1, memory_cost=8, parallelism=1))
_PASSKEYS = MfaPolicy(mode="optional", factors=frozenset({"webauthn"}))
_REQUIRED = MfaPolicy(mode="required", factors=frozenset({"webauthn"}))


_SLOW = timedelta(seconds=5)


class _Sink(AuthnEventSink):
    def __init__(self, *, on_record: Callable[[], None] | None = None) -> None:
        self.events: list[AuthnEvent] = []
        self._on_record = on_record

    async def record(self, event: AuthnEvent) -> None:
        self.events.append(event)

        if self._on_record is not None:
            self._on_record()


def _ctx() -> ExecutionContext:
    return context_from_deps(MockDepsModule()())


def _guard(threshold: int = 3) -> LoginLockoutGuard:
    return LoginLockoutGuard(
        counter=MockCounterAdapter(state=MockState(), namespace="lockout"),
        config=LockoutConfig(threshold=threshold, window=timedelta(minutes=15)),
    )


async def _invalid(call: Any) -> None:
    with pytest.raises(CoreException) as caught:
        await call

    assert caught.value.code == "invalid_credentials"


async def _enrolled(ctx: ExecutionContext) -> tuple[WebAuthnAdapter, Any, UUID]:
    adapter = webauthn_adapter(ctx)
    device = authenticator()
    principal = uuid4()
    await register(adapter, device, principal)

    return adapter, device, principal


async def _answer(
    adapter: WebAuthnAdapter, device: Any, principal: UUID, binding: str
) -> WebAuthnAssertionCredentials:
    ceremony = await adapter.begin_assertion(principal, binding=binding)

    return WebAuthnAssertionCredentials(
        ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
    )


def _password_first(principal: UUID) -> AuthnResult:
    context = AuthnContext(amr=frozenset({"pwd"}))

    return AuthnResult(identity=AuthnIdentity(principal_id=principal, context=context))


def _passkey_first(principal: UUID, *, verified: bool) -> AuthnResult:
    context = AuthnContext(amr=frozenset({"hwk", "mfa"} if verified else {"hwk"}))

    return AuthnResult(identity=AuthnIdentity(principal_id=principal, context=context))


# ....................... #


class TestAssertionCeremony:
    async def test_it_lists_only_the_principals_active_passkeys(self) -> None:
        ctx = _ctx()
        adapter, device, principal = await _enrolled(ctx)
        other = await register(adapter, authenticator(), principal)
        await register(adapter, authenticator(), uuid4())
        await lifecycle_adapter(ctx).revoke(AuthnIdentity(principal_id=principal), other.credential_id)

        ceremony = await adapter.begin_assertion(principal, binding="b")
        listed = ceremony.options["allowCredentials"]

        assert [item["id"] for item in listed] == [_only_id(device)]
        assert all("transports" in item for item in listed)
        assert await adapter.enrolled(principal)

    async def test_a_principal_without_an_active_passkey_has_nothing_to_begin(self) -> None:
        ctx = _ctx()
        adapter, device, principal = await _enrolled(ctx)
        await lifecycle_adapter(ctx).revoke(AuthnIdentity(principal_id=principal), _only_id(device))

        with pytest.raises(CoreException) as caught:
            await adapter.begin_assertion(principal, binding="b")

        assert caught.value.code == "factor_unavailable"
        assert not await adapter.enrolled(principal)
        assert not await adapter.enrolled(uuid4())

    async def test_it_answers_only_its_binding_and_only_once(self) -> None:
        adapter, device, principal = await _enrolled(_ctx())
        presented = await _answer(adapter, device, principal, "mfa:one")

        await _invalid(adapter.verify_assertion(principal, presented, binding="mfa:two"))
        # Consumed by the refused try: the right binding finds no live ceremony now.
        await _invalid(adapter.verify_assertion(principal, presented, binding="mfa:one"))

    async def test_another_principals_ceremony_is_refused(self) -> None:
        adapter, device, principal = await _enrolled(_ctx())
        presented = await _answer(adapter, device, principal, "b")

        await _invalid(adapter.verify_assertion(uuid4(), presented, binding="b"))

    async def test_a_login_ceremony_answers_no_bound_check(self) -> None:
        adapter, device, principal = await _enrolled(_ctx())
        ceremony = await adapter.begin_login(None)
        presented = WebAuthnAssertionCredentials(
            ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
        )

        await _invalid(adapter.verify_assertion(principal, presented, binding="b"))

    async def test_a_bound_check_reports_the_key_and_keeps_the_admitted_session(self) -> None:
        adapter, device, principal = await _enrolled(_ctx())
        session = AdmittedSession(principal_id=principal, session_id=uuid4(), family_id=None, epoch=1)
        states = RevocationStates(route="states", ttl=timedelta(minutes=1))
        remember_admitted_session(
            session, fresh=FreshEpoch(principal_id=principal, states=states, until=monotonic() + 60)
        )

        verified = await adapter.verify_assertion(
            principal, await _answer(adapter, device, principal, "b"), binding="b"
        )

        assert verified.context is not None
        assert verified.context.amr == frozenset({"hwk", "mfa"})
        # The caller decides what the check completes: a re-check keeps the request's session.
        assert current_authn_admission() is not None


def _only_id(device: Any) -> str:
    (credential_id,) = device.credentials

    return b64url(credential_id)


# ....................... #


class TestMfaPasskeys:
    def test_offered_factors_must_be_wired(self) -> None:
        ctx = _ctx()

        for factors in ({"webauthn"}, {"password", "totp"}):
            policy = MfaPolicy(mode="optional", factors=frozenset(factors))

            with pytest.raises(CoreException) as caught:
                mfa_adapter(ctx, policy=policy)

            assert caught.value.code == "mfa_factor_unwired"

    async def test_a_registration_completes_no_ordinary_ticket(self) -> None:
        ctx = _ctx()
        adapter, _, principal = await _enrolled(ctx)
        guard = _guard()
        mfa = mfa_adapter(ctx, policy=_PASSKEYS, webauthn=adapter, lockout=guard)
        pending = await mfa.begin(_password_first(principal), lockout_key="login")
        assert pending is not None and pending.factors == ("webauthn",)
        # A registration the principal could begin elsewhere proves no second factor.
        identity = AuthnIdentity(principal_id=principal)
        ceremony = await adapter.begin_registration(identity)
        registration = WebAuthnRegistrationCredentials(
            ceremony_id=ceremony.ceremony_id,
            credential=authenticator().create(ceremony.options),
        )

        await _invalid(mfa.verify(pending.ticket, registration))

        assert len(await lifecycle_adapter(ctx).list(identity)) == 1

    async def test_an_assertion_completes_no_enrolment_ticket(self) -> None:
        ctx = _ctx()
        adapter = webauthn_adapter(ctx)
        mfa = mfa_adapter(ctx, policy=_REQUIRED, webauthn=adapter)
        principal = uuid4()
        pending = await mfa.begin(_password_first(principal), lockout_key="login")
        assert pending is not None and pending.enrolment_required
        # A passkey registered meanwhile, asserted against a ceremony bound to the ticket.
        device = authenticator()
        await register(adapter, device, principal)
        row = await challenge_store(ctx).find_live("mfa_ticket", pending.ticket)
        assert row is not None

        await _invalid(
            mfa.verify(
                pending.ticket, await _answer(adapter, device, principal, f"mfa:{row.id}")
            )
        )

    async def test_a_registration_begun_elsewhere_completes_no_enrolment_ticket(self) -> None:
        ctx = _ctx()
        adapter = webauthn_adapter(ctx)
        mfa = mfa_adapter(ctx, policy=_REQUIRED, webauthn=adapter)
        principal = uuid4()
        identity = AuthnIdentity(principal_id=principal)
        pending = await mfa.begin(_password_first(principal), lockout_key="login")
        assert pending is not None and pending.enrolment_required

        async def created(ceremony: Any) -> WebAuthnRegistrationCredentials:
            return WebAuthnRegistrationCredentials(
                ceremony_id=ceremony.ceremony_id,
                credential=authenticator().create(ceremony.options),
            )

        # One begun by the self-service route is refused on the ticket...
        own = await created(await adapter.begin_registration(identity))
        await _invalid(mfa.verify(pending.ticket, own))

        # ...and the ticket's own is refused by the self-service route.
        ticket_own = await created(await mfa.challenge(pending.ticket, "webauthn"))

        with pytest.raises(CoreException) as caught:
            await adapter.finish_registration(identity, ticket_own)

        assert caught.value.code == "webauthn_registration_failed"
        assert await lifecycle_adapter(ctx).list(identity) == []

    def test_a_cached_password_account_spec_is_refused(self) -> None:
        pa_qry = MagicMock()
        pa_qry.spec.cache = object()
        pa_qry.spec.history_enabled = False

        with pytest.raises(CoreException) as caught:
            mfa_adapter(_ctx(), policy=_PASSKEYS, knowledge=_accounts(pa_qry))

        assert "caching is forbidden" in str(caught.value).lower()

    async def test_a_first_factor_naming_no_method_is_refused(self) -> None:
        ctx = _ctx()
        mfa = mfa_adapter(ctx, policy=_PASSKEYS, webauthn=webauthn_adapter(ctx))
        bare = AuthnResult(identity=AuthnIdentity(principal_id=uuid4()))

        with pytest.raises(CoreException) as caught:
            await mfa.begin(bare, lockout_key="k")

        assert caught.value.kind.value == "internal"

    async def test_a_wrong_passkey_counts_on_the_tickets_keys(self) -> None:
        ctx = _ctx()
        adapter, device, principal = await _enrolled(ctx)
        guard = _guard()
        mfa = mfa_adapter(ctx, policy=_PASSKEYS, webauthn=adapter, lockout=guard)
        pending = await mfa.begin(_password_first(principal), lockout_key="login")
        assert pending is not None
        ceremony = await mfa.challenge(pending.ticket, "webauthn")
        device.corrupt_signature = True

        await _invalid(
            mfa.verify(
                pending.ticket,
                WebAuthnAssertionCredentials(
                    ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
                ),
            )
        )

        for key in ("login", principal_digest(principal)):
            for _ in range(2):
                await guard.record_failure(key)

            assert await guard.locked_until(key) is not None, key

    async def test_a_ticket_without_passkeys_starts_no_assertion(self) -> None:
        ctx = _ctx()
        adapter = webauthn_adapter(ctx)
        mfa = mfa_adapter(
            ctx,
            policy=MfaPolicy(mode="required", factors=frozenset({"totp", "webauthn"})),
            webauthn=adapter,
        )
        pending = await mfa.begin(_password_first(uuid4()), lockout_key="login")
        assert pending is not None and pending.enrolment_required

        # An enrolment ticket starts a registration for webauthn, never an assertion.
        started = await mfa.challenge(pending.ticket, "webauthn")
        assert "pubKeyCredParams" in started.options  # type: ignore[union-attr]

    async def test_a_verified_passkey_completes_alone_and_resets_its_key(self) -> None:
        ctx = _ctx()
        guard = _guard()
        sink = _Sink()
        mfa = mfa_adapter(
            ctx,
            policy=_PASSKEYS,
            webauthn=webauthn_adapter(ctx),
            lockout=guard,
            events=AuthnEventEmitter(sink=sink, route="main"),
        )
        principal = uuid4()

        for _ in range(2):
            await guard.record_failure("passkey-key")

        assert await mfa.begin(_passkey_first(principal, verified=True), lockout_key="passkey-key") is None

        # Reset: one more failure does not reach the threshold of three.
        await guard.record_failure("passkey-key")
        assert await guard.locked_until("passkey-key") is None
        assert [e.kind for e in sink.events] == [AuthnEventKind.LOGIN_SUCCEEDED]
        assert sink.events[0].details == {"amr": "hwk,mfa"}

    async def test_a_password_after_a_passkey_counts_on_the_login_keys(self) -> None:
        ctx = _ctx()
        guard = _guard(threshold=2)
        principal = uuid4()
        await _seed_account(ctx, principal, "carol")
        mfa = mfa_adapter(
            ctx,
            policy=MfaPolicy(mode="optional", factors=frozenset({"password"})),
            knowledge=_accounts(ctx.doc.query(password_account_spec)),
            lockout=guard,
        )
        pending = await mfa.begin(_passkey_first(principal, verified=False), lockout_key="pk")
        assert pending is not None and pending.factors == ("password",)

        await _invalid(mfa.verify(pending.ticket, PasswordFactor(password="wrong")))

        assert await guard.locked_until(login_digest("carol")) is None
        await guard.record_failure(login_digest("carol"))
        assert await guard.locked_until(login_digest("carol")) is not None

    async def _password_ticket(
        self, threshold: int = 2
    ) -> tuple[ExecutionContext, Any, Any, UUID, str]:
        ctx = _ctx()
        guard = _guard(threshold=threshold)
        principal = uuid4()
        await _seed_account(ctx, principal, "carol")
        mfa = mfa_adapter(
            ctx,
            policy=MfaPolicy(mode="optional", factors=frozenset({"password"})),
            knowledge=_accounts(ctx.doc.query(password_account_spec)),
            lockout=guard,
        )
        pending = await mfa.begin(_passkey_first(principal, verified=False), lockout_key="pk")
        assert pending is not None

        return ctx, mfa, guard, principal, pending.ticket

    async def test_a_right_password_after_a_passkey_resets_the_login_keys(self) -> None:
        _, mfa, guard, _, ticket = await self._password_ticket()
        await guard.record_failure(login_digest("carol"))

        result = await mfa.verify(ticket, PasswordFactor(password="right"))

        assert result.identity.context is not None
        assert result.identity.context.amr == frozenset({"hwk", "pwd", "mfa"})
        await guard.record_failure(login_digest("carol"))
        assert await guard.locked_until(login_digest("carol")) is None

    async def test_a_locked_login_refuses_even_the_right_password(self) -> None:
        _, mfa, guard, _, ticket = await self._password_ticket()

        for _ in range(2):
            await guard.record_failure(login_digest("carol"))

        with pytest.raises(CoreException) as caught:
            await mfa.verify(ticket, PasswordFactor(password="right"))

        assert caught.value.code == "login_locked"

    async def test_an_account_deactivated_after_the_ticket_refuses_its_password(self) -> None:
        ctx, mfa, _, principal, ticket = await self._password_ticket(threshold=5)
        account = await ctx.doc.query(password_account_spec).find(
            filters={"$values": {"principal_id": principal}}
        )
        assert account is not None
        await ctx.doc.command(password_account_spec).update(
            account.id, account.rev, UpdatePasswordAccountCmd(is_active=False)
        )

        await _invalid(mfa.verify(ticket, PasswordFactor(password="right")))


def _accounts(pa_qry: Any) -> PasswordAccountKnowledgeFactor:
    return PasswordAccountKnowledgeFactor(password_svc=_HASHER, pa_qry=pa_qry)


async def _seed_account(ctx: ExecutionContext, principal: UUID, login: str) -> None:
    await ctx.doc.command(password_account_spec).create(
        CreatePasswordAccountCmd(
            principal_id=principal,
            username=login,
            password_hash=await _HASHER.hash_password("right"),
        )
    )


# ....................... #


class TestPasskeyRecheck:
    def _recheck(self, ctx: ExecutionContext, **kwargs: Any) -> ReauthenticationAdapter:
        kwargs.setdefault("lockout", _guard())

        return ReauthenticationAdapter(
            knowledge=_accounts(ctx.doc.query(password_account_spec)), **kwargs
        )

    async def test_without_passkeys_nothing_begins_and_every_answer_is_refused(self) -> None:
        ctx = _ctx()
        guard = _guard()
        recheck = self._recheck(ctx, lockout=guard)
        principal = uuid4()
        identity = AuthnIdentity(principal_id=principal, context=AuthnContext(session_id="s"))

        with pytest.raises(CoreException) as caught:
            await recheck.begin_reauthentication(identity)

        assert caught.value.code == "factor_unavailable"

        await _invalid(
            recheck.reauthenticate(
                identity, WebAuthnAssertionCredentials(ceremony_id="x", credential={})
            )
        )

        for _ in range(2):
            await guard.record_failure(principal_digest(principal))

        assert await guard.locked_until(principal_digest(principal)) is not None

    async def test_a_failed_passkey_counts_on_the_principal_key_and_locks_it(self) -> None:
        ctx = _ctx()
        adapter, device, principal = await _enrolled(ctx)
        sink = _Sink()
        recheck = self._recheck(
            ctx, webauthn=adapter, events=AuthnEventEmitter(sink=sink, route="main")
        )
        identity = AuthnIdentity(principal_id=principal, context=AuthnContext(session_id="s"))
        device.corrupt_signature = True

        for _ in range(3):
            ceremony = await recheck.begin_reauthentication(identity)
            await _invalid(
                recheck.reauthenticate(
                    identity,
                    WebAuthnAssertionCredentials(
                        ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
                    ),
                )
            )

        device.corrupt_signature = False
        ceremony = await recheck.begin_reauthentication(identity)

        with pytest.raises(CoreException) as caught:
            await recheck.reauthenticate(
                identity,
                WebAuthnAssertionCredentials(
                    ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
                ),
            )

        assert caught.value.code == "login_locked"
        failed = [e for e in sink.events if e.kind is AuthnEventKind.LOGIN_FAILED]
        assert len(failed) == 3
        assert failed[0].details == {"stage": "reauthenticate", "factor": "webauthn"}

    async def test_auth_time_is_when_the_passkey_matched(self) -> None:
        """Time the event takes does not move ``auth_time``."""

        ctx = _ctx()
        adapter, device, principal = await _enrolled(ctx)
        clock = FrozenTimeSource(utcnow())
        at = clock.instant
        sink = _Sink(on_record=lambda: setattr(clock, "instant", clock.instant + _SLOW))
        recheck = self._recheck(
            ctx, webauthn=adapter, events=AuthnEventEmitter(sink=sink, route="main")
        )
        identity = AuthnIdentity(principal_id=principal, context=AuthnContext(session_id="s"))

        with bind_time_source(clock):
            ceremony = await recheck.begin_reauthentication(identity)
            context = await recheck.reauthenticate(
                identity,
                WebAuthnAssertionCredentials(
                    ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
                ),
            )

        assert context.auth_time == at
        assert clock.instant == at + _SLOW

    async def test_an_identity_without_a_session_begins_no_check(self) -> None:
        ctx = _ctx()
        adapter, _, principal = await _enrolled(ctx)
        recheck = self._recheck(ctx, webauthn=adapter)

        for context in (None, AuthnContext()):
            with pytest.raises(CoreException) as caught:
                await recheck.begin_reauthentication(
                    AuthnIdentity(principal_id=principal, context=context)
                )

            assert caught.value.code == "reauthentication_unavailable"

    async def test_a_ceremony_of_another_session_is_refused(self) -> None:
        ctx = _ctx()
        adapter, device, principal = await _enrolled(ctx)
        recheck = self._recheck(ctx, webauthn=adapter)
        mine = AuthnIdentity(principal_id=principal, context=AuthnContext(session_id="mine"))
        theirs = AuthnIdentity(principal_id=principal, context=AuthnContext(session_id="theirs"))
        ceremony = await recheck.begin_reauthentication(theirs)

        await _invalid(
            recheck.reauthenticate(
                mine,
                WebAuthnAssertionCredentials(
                    ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
                ),
            )
        )


# ....................... #


class TestWiring:
    def test_an_mfa_route_with_passkeys_alone_builds(self) -> None:
        AuthnDepsModule(
            kernel=AUTHN_KERNEL,
            authn={"main": frozenset({"password", "webauthn"})},
            token_lifecycle={"main"},
            webauthn={"main"},
            webauthn_config=WEBAUTHN_CONFIG,
            mfa={"main"},
            lockout=LockoutConfig(),
        )

    def test_an_mfa_route_verifying_passkeys_builds_without_their_ceremonies(self) -> None:
        # Its passkey logins may be asked for the password alone.
        AuthnDepsModule(
            kernel=AUTHN_KERNEL,
            authn={"main": frozenset({"webauthn"})},
            token_lifecycle={"main"},
            webauthn_config=WEBAUTHN_CONFIG,
            mfa={"main"},
            lockout=LockoutConfig(),
        )

    def test_an_mfa_route_with_neither_totp_nor_passkeys_is_refused(self) -> None:
        with pytest.raises(CoreException) as caught:
            AuthnDepsModule(
                kernel=AUTHN_KERNEL,
                authn={"main": frozenset({"password"})},
                token_lifecycle={"main"},
                mfa={"main"},
                lockout=LockoutConfig(),
            )

        assert caught.value.code == "mfa_factor_unwired"


class TestMockRecheck:
    async def test_the_mock_checks_no_passkey(self) -> None:
        port = MockReauthenticationPort(state=MockState(), acknowledge_no_lockout=True)
        identity = AuthnIdentity(principal_id=uuid4(), context=AuthnContext(session_id="s"))

        with pytest.raises(CoreException) as caught:
            await port.begin_reauthentication(identity)

        assert caught.value.code == "factor_unavailable"

        await _invalid(
            port.reauthenticate(
                identity, WebAuthnAssertionCredentials(ceremony_id="x", credential={})
            )
        )


async def test_an_outage_resetting_the_keys_still_completes_a_passkey_enrolment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The passkey is stored and the ticket spent before the completing step resets its keys.
    ctx = _ctx()
    adapter = webauthn_adapter(ctx)
    mfa = mfa_adapter(ctx, policy=_REQUIRED, webauthn=adapter, lockout=_guard())
    principal = uuid4()
    pending = await mfa.begin(_password_first(principal), lockout_key="login")
    assert pending is not None and pending.enrolment_required
    ceremony = await mfa.challenge(pending.ticket, "webauthn")

    async def record_success(self: LoginLockoutGuard, key: str) -> None:
        raise exc.infrastructure("counter down")

    monkeypatch.setattr(LoginLockoutGuard, "record_success", record_success)

    result = await mfa.verify(
        pending.ticket,
        WebAuthnRegistrationCredentials(
            ceremony_id=ceremony.ceremony_id, credential=authenticator().create(ceremony.options)
        ),
    )

    assert result.identity.principal_id == principal
    assert len(await lifecycle_adapter(ctx).list(AuthnIdentity(principal_id=principal))) == 1
