"""The orchestrator's passkey path: the method gate, the wiring check, what counts as a failure,
and the context it copies. The full path over the identity plane is in
``tests/unit/test_forze_identity/authn/test_webauthn_wiring.py``."""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnEvent,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnEventSink,
    AuthnIdentity,
    AuthnSpec,
    VerifiedAssertion,
    WebAuthnAssertionCredentials,
    login_digest,
)
from forze.application.contracts.counter import CounterSpec
from forze.application.integrations.authn import (
    AuthnOrchestrator,
    LockoutConfig,
    LoginLockoutGuard,
)
from forze.application.integrations.authn.orchestrator import webauthn_lockout_key
from forze.base.exceptions import CoreException, exc
from forze.testing import context_from_deps
from forze_mock import MockDepsModule
from forze_mock.adapters.identity import MockAuthnPort

pytestmark = pytest.mark.unit

# ----------------------- #

PRINCIPAL = uuid4()
CONTEXT = AuthnContext(amr=frozenset({"swk"}))


class _Sink(AuthnEventSink):
    def __init__(self) -> None:
        self.events: list[AuthnEvent] = []

    async def record(self, event: AuthnEvent) -> None:
        self.events.append(event)


class _Verifier:
    def __init__(self, *, fail_with: CoreException | None = None, context: Any = CONTEXT) -> None:
        self.calls = 0
        self.fail_with = fail_with
        self.context = context

    async def verify_webauthn(self, credentials: WebAuthnAssertionCredentials) -> VerifiedAssertion:
        self.calls += 1

        if self.fail_with is not None:
            raise self.fail_with

        return VerifiedAssertion(issuer="t", subject=str(PRINCIPAL), context=self.context)


class _Resolver:
    async def resolve(self, assertion: VerifiedAssertion) -> AuthnIdentity:
        return AuthnIdentity(principal_id=UUID(assertion.subject))


class _Eligibility:
    async def require_authentication_allowed(self, principal_id: UUID) -> None:
        _ = principal_id


def _orchestrator(verifier: _Verifier, **kwargs: Any) -> AuthnOrchestrator:
    return AuthnOrchestrator(
        resolver=_Resolver(),
        eligibility=_Eligibility(),
        enabled_methods=frozenset({"webauthn"}),
        webauthn_verifier=verifier,
        **kwargs,
    )


def _credentials(raw_id: object = "AAAA") -> WebAuthnAssertionCredentials:
    return WebAuthnAssertionCredentials(ceremony_id="c", credential={"rawId": raw_id})


def _guard(threshold: int = 1) -> LoginLockoutGuard:
    ctx = context_from_deps(MockDepsModule()())

    return LoginLockoutGuard(
        counter=ctx.counter(CounterSpec(name="lockout")),
        config=LockoutConfig(threshold=threshold, window=timedelta(minutes=15)),
    )


# ....................... #


async def test_a_disabled_method_is_refused_before_the_verifier() -> None:
    verifier = _Verifier()
    orchestrator = AuthnOrchestrator(
        resolver=_Resolver(),
        eligibility=_Eligibility(),
        enabled_methods=frozenset({"password"}),
        password_verifier=object(),  # type: ignore[arg-type]
        webauthn_verifier=verifier,
    )

    with pytest.raises(CoreException) as caught:
        await orchestrator.authenticate_with_webauthn(_credentials())

    assert caught.value.code == "method_disabled" and verifier.calls == 0


def test_an_enabled_method_without_a_verifier_is_a_wiring_error() -> None:
    with pytest.raises(CoreException) as caught:
        AuthnOrchestrator(
            resolver=_Resolver(),
            eligibility=_Eligibility(),
            enabled_methods=frozenset({"webauthn"}),
        )

    assert "WebAuthnVerifierPort" in caught.value.summary


async def test_the_identity_carries_the_verifiers_context() -> None:
    result = await _orchestrator(_Verifier()).authenticate_with_webauthn(_credentials())
    assert result.identity.context == CONTEXT

    result = await _orchestrator(_Verifier(context=None)).authenticate_with_webauthn(_credentials())
    assert result.identity.context is None


async def test_an_outage_counts_for_nothing() -> None:
    sink, guard = _Sink(), _guard()
    orchestrator = _orchestrator(
        _Verifier(fail_with=exc.infrastructure("store down")),
        lockout=guard,
        events=AuthnEventEmitter(sink=sink, route="main"),
    )

    with pytest.raises(CoreException):
        await orchestrator.authenticate_with_webauthn(_credentials())

    assert sink.events == []
    assert await guard.locked_until(webauthn_lockout_key("AAAA")) is None


async def test_a_failure_locks_the_credential_id_and_not_the_login_spelled_like_it() -> None:
    sink, guard = _Sink(), _guard()
    orchestrator = _orchestrator(
        _Verifier(fail_with=exc.authentication("Invalid credentials", code="invalid_credentials")),
        lockout=guard,
        events=AuthnEventEmitter(sink=sink, route="main"),
    )

    with pytest.raises(CoreException):
        await orchestrator.authenticate_with_webauthn(_credentials())

    assert await guard.locked_until(webauthn_lockout_key("AAAA")) is not None
    assert await guard.locked_until(login_digest("webauthn:AAAA")) is None
    assert [event.kind for event in sink.events] == [AuthnEventKind.LOGIN_FAILED]


async def test_a_response_without_a_string_id_is_keyed_alike() -> None:
    guard = _guard()
    failing = _Verifier(fail_with=exc.authentication("Invalid credentials"))
    orchestrator = _orchestrator(failing, lockout=guard)

    with pytest.raises(CoreException):
        await orchestrator.authenticate_with_webauthn(_credentials(raw_id=["x"]))

    assert await guard.locked_until(webauthn_lockout_key("")) is not None


async def test_a_passkey_first_factor_of_a_multi_factor_login_neither_resets_nor_emits() -> None:
    # Under a multi-factor policy the step completing the login resets and emits, never this.
    sink, guard = _Sink(), _guard(threshold=2)
    common: dict[str, Any] = {
        "lockout": guard,
        "events": AuthnEventEmitter(sink=sink, route="main"),
        "completes_login": False,
    }
    wrong = _orchestrator(
        _Verifier(fail_with=exc.authentication("Invalid credentials", code="invalid_credentials")),
        **common,
    )
    right = _orchestrator(_Verifier(), **common)

    with pytest.raises(CoreException):
        await wrong.authenticate_with_webauthn(_credentials())

    result = await right.authenticate_with_webauthn(_credentials())

    # The failure before the success still counts: one more locks the credential id.
    with pytest.raises(CoreException):
        await wrong.authenticate_with_webauthn(_credentials())

    with pytest.raises(CoreException) as locked:
        await right.authenticate_with_webauthn(_credentials())

    assert result.identity.context == CONTEXT
    assert locked.value.code == "login_locked"
    assert AuthnEventKind.LOGIN_SUCCEEDED not in {event.kind for event in sink.events}


# ....................... #


async def test_the_mock_refuses_passkeys() -> None:
    with pytest.raises(CoreException) as caught:
        await MockAuthnPort(spec=AuthnSpec(name="main")).authenticate_with_webauthn(_credentials())

    assert "not configured" in caught.value.summary

    ctx = context_from_deps(MockDepsModule()())

    with pytest.raises(CoreException) as caught:
        ctx.authn.authn(AuthnSpec(name="main", enabled_methods=frozenset({"webauthn"})))

    assert "WebAuthnVerifierPort" in caught.value.summary
