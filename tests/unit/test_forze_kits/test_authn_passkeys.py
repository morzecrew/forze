"""Passkeys through the authn kit, on the identity plane over mock documents.

A software authenticator plays the browser. A principal registers passkeys, logs in with them,
lists, renames and revokes them; a passkey completes a multi-factor login as the second factor,
or alone when it verified its user; a principal enrols one at login; and a passkey re-check
satisfies a step-up guard.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnContext,
    AuthnEvent,
    AuthnEventKind,
    AuthnEventSink,
    AuthnIdentity,
    AuthnSpec,
    MfaPolicy,
    PasswordCredentials,
)
from forze.application.execution import ExecutionContext, InvocationMetadata
from forze.application.execution.operations import FrozenOperationRegistry, run_operation
from forze.application.hooks.authn import RecentAuthRequired
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, bind_time_source, utcnow
from forze_identity.authn.adapters import ApiKeyLifecycleAdapter
from forze_identity.authn.adapters.webauthn import WebAuthnAdapter
from forze_identity.authn.services.webauthn import b64url_decode
from forze_identity.authn.testing import SoftwareAuthenticator
from forze_kits.aggregates.authn import (
    AuthnIssueApiKeyRequestDTO,
    AuthnKernelOp,
    AuthnLoginRequestDTO,
    AuthnLoginResponseDTO,
    AuthnMfaChallengeDTO,
    AuthnMfaChallengeRequestDTO,
    AuthnMfaVerifyRequestDTO,
    AuthnReauthenticateRequestDTO,
    AuthnRenameWebAuthnCredentialDTO,
    AuthnTokenResponseDTO,
    AuthnWebAuthnCredentialRefDTO,
    AuthnWebAuthnLoginRequestDTO,
    AuthnWebAuthnRegistrationRequestDTO,
    AuthnWebAuthnResponseDTO,
    build_authn_registry,
)
from tests.support.authn_stacks import (
    AUTHN_ROUTE,
    WEBAUTHN_CONFIG,
    identity_authn_context,
    stack_principal,
)
from tests.support.knowledge_factor import AppKnowledge

pytest.importorskip("jwt")
pytest.importorskip("argon2")
pytest.importorskip("fido2")

pytestmark = pytest.mark.unit

# ----------------------- #

_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_ORIGIN = next(iter(WEBAUTHN_CONFIG.origins))
_METHODS = frozenset({"token", "password", "webauthn"})
_FACTORS = frozenset({"totp", "webauthn", "password", "recovery_code"})

OFF = AuthnSpec(
    name=AUTHN_ROUTE,
    enabled_methods=_METHODS,
    mfa=MfaPolicy(reauthentication=True, factors=_FACTORS),
)
REQUIRED = AuthnSpec(
    name=AUTHN_ROUTE,
    enabled_methods=_METHODS,
    mfa=MfaPolicy(mode="required", reauthentication=True, factors=_FACTORS),
)


class _Sink(AuthnEventSink):
    def __init__(self) -> None:
        self.events: list[AuthnEvent] = []

    async def record(self, event: AuthnEvent) -> None:
        self.events.append(event)

    def kinds(self) -> list[AuthnEventKind]:
        return [event.kind for event in self.events]


def _context(sink: _Sink | None = None, **module: Any) -> ExecutionContext:
    if sink is not None:
        module["events"] = lambda ctx, spec: sink

    return identity_authn_context(
        second_factors=True,
        passkeys=True,
        mfa={AUTHN_ROUTE},
        reauthentication={AUTHN_ROUTE},
        **module,
    )


def _registry(spec: AuthnSpec) -> FrozenOperationRegistry:
    return build_authn_registry(spec).freeze()


def _device(**kwargs: Any) -> SoftwareAuthenticator:
    return SoftwareAuthenticator(origin=_ORIGIN, **kwargs)


async def _run(
    ctx: ExecutionContext,
    spec: AuthnSpec,
    op: str,
    args: Any = None,
    *,
    as_: AuthnIdentity | None = None,
) -> Any:
    key = spec.default_namespace.key(op)

    if as_ is None:
        return await run_operation(_registry(spec), key, args, ctx)

    metadata = InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4())

    with ctx.inv_ctx.bind(metadata=metadata, authn=as_):
        return await run_operation(_registry(spec), key, args, ctx)


async def _account(ctx: ExecutionContext, login: str = "alice") -> UUID:
    principal = await stack_principal(ctx)
    await ctx.authn.password_account_provisioning(OFF).register_with_password(
        principal, PasswordCredentials(login=login, password="pw-1")
    )

    return principal


async def _bound(ctx: ExecutionContext, tokens: Any) -> AuthnIdentity:
    assert tokens.access_token is not None
    result = await ctx.authn.authn(OFF).authenticate_with_token(
        AccessTokenCredentials(token=tokens.access_token)
    )

    return result.identity


async def _password_login(ctx: ExecutionContext, spec: AuthnSpec, login: str = "alice") -> Any:
    return await _run(
        ctx, spec, AuthnKernelOp.PASSWORD_LOGIN, AuthnLoginRequestDTO(login=login, password="pw-1")
    )


async def _signed_in(ctx: ExecutionContext, login: str = "alice") -> AuthnIdentity:
    return await _bound(ctx, await _password_login(ctx, OFF, login))


async def _register(
    ctx: ExecutionContext,
    identity: AuthnIdentity,
    device: SoftwareAuthenticator,
    spec: AuthnSpec = OFF,
    label: str | None = None,
) -> Any:
    ceremony = await _run(
        ctx,
        spec,
        AuthnKernelOp.WEBAUTHN_REGISTER_BEGIN,
        AuthnWebAuthnRegistrationRequestDTO(label=label),
        as_=identity,
    )

    return await _run(
        ctx,
        spec,
        AuthnKernelOp.WEBAUTHN_REGISTER_FINISH,
        AuthnWebAuthnResponseDTO(
            ceremony_id=ceremony.ceremony_id, credential=device.create(ceremony.options)
        ),
        as_=identity,
    )


async def _begin_login(ctx: ExecutionContext, spec: AuthnSpec, hint: str | None = None) -> Any:
    return await _run(
        ctx, spec, AuthnKernelOp.WEBAUTHN_LOGIN_BEGIN, AuthnWebAuthnLoginRequestDTO(login_hint=hint)
    )


async def _passkey_login(
    ctx: ExecutionContext,
    spec: AuthnSpec,
    device: SoftwareAuthenticator,
    hint: str | None = None,
) -> Any:
    ceremony = await _begin_login(ctx, spec, hint)

    return await _run(
        ctx,
        spec,
        AuthnKernelOp.WEBAUTHN_LOGIN_FINISH,
        AuthnWebAuthnResponseDTO(
            ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
        ),
    )


async def _list(ctx: ExecutionContext, identity: AuthnIdentity) -> Any:
    return await _run(ctx, OFF, AuthnKernelOp.LIST_WEBAUTHN_CREDENTIALS, as_=identity)


async def _refused(call: Any, code: str) -> CoreException:
    with pytest.raises(CoreException) as caught:
        await call

    assert caught.value.code == code

    return caught.value


# ....................... #


class TestRegistration:
    def _ops(self, spec: AuthnSpec, **kwargs: Any) -> set[str]:
        registry = build_authn_registry(spec, **kwargs).freeze()

        return {str(key).partition(".")[2] for key in registry.handlers}

    def test_the_login_registers_only_where_passkeys_log_in(self) -> None:
        offered = AuthnSpec(
            name=AUTHN_ROUTE,
            enabled_methods=frozenset({"token", "password"}),
            mfa=MfaPolicy(factors=frozenset({"webauthn"})),
        )
        ops = self._ops(offered)

        assert AuthnKernelOp.WEBAUTHN_REGISTER_BEGIN in ops
        assert AuthnKernelOp.LIST_WEBAUTHN_CREDENTIALS in ops
        assert AuthnKernelOp.WEBAUTHN_LOGIN_BEGIN not in ops
        assert AuthnKernelOp.WEBAUTHN_LOGIN_FINISH not in ops
        assert AuthnKernelOp.REAUTHENTICATE_BEGIN not in ops

    def test_nothing_registers_without_passkeys(self) -> None:
        plain = AuthnSpec(name=AUTHN_ROUTE, enabled_methods=frozenset({"token", "password"}))

        assert not {op for op in self._ops(plain) if "webauthn" in op or op.endswith("_begin")}

    def test_the_admin_ops_register_only_behind_guards(self) -> None:
        admin = {
            AuthnKernelOp.LIST_PRINCIPAL_WEBAUTHN_CREDENTIALS,
            AuthnKernelOp.REVOKE_PRINCIPAL_WEBAUTHN_CREDENTIAL,
        }

        assert not admin & self._ops(OFF)

    def test_the_login_is_anonymous_and_the_management_is_not(self) -> None:
        catalog = _registry(OFF).catalog()
        ns = OFF.default_namespace

        for op in (AuthnKernelOp.WEBAUTHN_LOGIN_BEGIN, AuthnKernelOp.WEBAUTHN_LOGIN_FINISH):
            assert not catalog[ns.key(op)].requires_authn

        for op in (
            AuthnKernelOp.WEBAUTHN_REGISTER_BEGIN,
            AuthnKernelOp.WEBAUTHN_REGISTER_FINISH,
            AuthnKernelOp.LIST_WEBAUTHN_CREDENTIALS,
            AuthnKernelOp.RENAME_WEBAUTHN_CREDENTIAL,
            AuthnKernelOp.REVOKE_WEBAUTHN_CREDENTIAL,
            AuthnKernelOp.REAUTHENTICATE_BEGIN,
        ):
            assert catalog[ns.key(op)].requires_authn, op

    def test_the_challenge_keeps_the_totp_body_unless_passkeys_are_offered(self) -> None:
        totp_only = AuthnSpec(
            name=AUTHN_ROUTE,
            enabled_methods=frozenset({"token", "password"}),
            mfa=MfaPolicy(mode="optional", factors=frozenset({"totp"})),
        )

        for spec, name in ((totp_only, "AuthnTotpEnrolmentDTO"), (REQUIRED, "AuthnMfaChallengeDTO")):
            entry = _registry(spec).catalog()[spec.default_namespace.key(AuthnKernelOp.MFA_CHALLENGE)]

            assert entry.descriptor is not None
            assert entry.descriptor.output_type is not None
            assert entry.descriptor.output_type.__name__ == name


# ....................... #


async def test_two_passkeys_each_log_in_and_a_revoked_one_is_refused() -> None:
    sink = _Sink()
    ctx = _context(sink)
    phone, laptop = _device(), _device()

    await _account(ctx)
    identity = await _signed_in(ctx)
    first = await _register(ctx, identity, phone, label="Phone")
    second = await _register(ctx, identity, laptop)

    for device in (phone, laptop):
        tokens = await _passkey_login(ctx, OFF, device)
        assert type(tokens) is AuthnTokenResponseDTO
        assert (await _bound(ctx, tokens)).principal_id == identity.principal_id

    listed = await _list(ctx, identity)
    assert [c.credential_id for c in listed.credentials] == [
        first.credential_id,
        second.credential_id,
    ]
    assert listed.credentials[0].label == "Phone"

    await _run(
        ctx,
        OFF,
        AuthnKernelOp.RENAME_WEBAUTHN_CREDENTIAL,
        AuthnRenameWebAuthnCredentialDTO(id=second.credential_id, label="Laptop"),
        as_=identity,
    )
    await _run(
        ctx,
        OFF,
        AuthnKernelOp.REVOKE_WEBAUTHN_CREDENTIAL,
        AuthnWebAuthnCredentialRefDTO(id=first.credential_id),
        as_=identity,
    )

    await _refused(_passkey_login(ctx, OFF, phone), "invalid_credentials")
    assert (await _passkey_login(ctx, OFF, laptop)).access_token

    after = {c.credential_id: c for c in (await _list(ctx, identity)).credentials}
    assert after[first.credential_id].is_active is False
    assert after[second.credential_id].label == "Laptop"
    assert sink.kinds().count(AuthnEventKind.FACTOR_ENROLLED) == 2
    assert sink.kinds().count(AuthnEventKind.FACTOR_REMOVED) == 1


async def test_a_passkey_registration_and_an_api_key_issue_write_inside_a_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Each locks the principal's row before it writes, and only a transaction holds the lock
    # until the write commits, so a deactivation or a second registration waits for it.
    ctx = _context(api_key_lifecycle={AUTHN_ROUTE})
    depths: list[int] = []

    for owner, name in (
        (WebAuthnAdapter, "finish_registration"),
        (ApiKeyLifecycleAdapter, "issue_api_key"),
    ):
        original = getattr(owner, name)

        async def spy(self: Any, *args: Any, _original: Any = original, **kwargs: Any) -> Any:
            depths.append(ctx.tx_ctx.depth())
            return await _original(self, *args, **kwargs)

        monkeypatch.setattr(owner, name, spy)

    await _account(ctx)
    identity = await _signed_in(ctx)
    await _register(ctx, identity, _device())
    await _run(ctx, OFF, AuthnKernelOp.ISSUE_API_KEY, AuthnIssueApiKeyRequestDTO(), as_=identity)

    assert depths == [1, 1]


async def test_registering_a_passkey_needs_a_recent_check() -> None:
    ctx = _context()
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        await _account(ctx)
        identity = await _signed_in(ctx)
        clock.instant += OFF.mfa.recheck_window + timedelta(seconds=1)

        await _refused(
            _register(ctx, identity, _device()), "insufficient_user_authentication"
        )


async def test_a_registration_begun_in_time_is_not_stored_once_the_check_lapses() -> None:
    ctx = _context()
    clock = FrozenTimeSource(_T0)
    device = _device()

    with bind_time_source(clock):
        await _account(ctx)
        identity = await _signed_in(ctx)
        clock.instant += OFF.mfa.recheck_window - timedelta(seconds=30)
        ceremony = await _run(
            ctx,
            OFF,
            AuthnKernelOp.WEBAUTHN_REGISTER_BEGIN,
            AuthnWebAuthnRegistrationRequestDTO(),
            as_=identity,
        )
        clock.instant += timedelta(seconds=31)

        await _refused(
            _run(
                ctx,
                OFF,
                AuthnKernelOp.WEBAUTHN_REGISTER_FINISH,
                AuthnWebAuthnResponseDTO(
                    ceremony_id=ceremony.ceremony_id, credential=device.create(ceremony.options)
                ),
                as_=identity,
            ),
            "insufficient_user_authentication",
        )


async def test_revoking_a_passkey_needs_a_recent_check() -> None:
    ctx = _context()
    clock = FrozenTimeSource(_T0)

    with bind_time_source(clock):
        await _account(ctx)
        identity = await _signed_in(ctx)
        registered = await _register(ctx, identity, _device())
        clock.instant += OFF.mfa.recheck_window + timedelta(seconds=1)

        await _refused(
            _run(
                ctx,
                OFF,
                AuthnKernelOp.REVOKE_WEBAUTHN_CREDENTIAL,
                AuthnWebAuthnCredentialRefDTO(id=registered.credential_id),
                as_=identity,
            ),
            "insufficient_user_authentication",
        )


async def test_with_hints_off_a_hinted_login_is_refused_alike() -> None:
    ctx = _context()
    await _account(ctx)

    known = await _refused(_begin_login(ctx, OFF, "alice"), "webauthn_login_hint_disabled")
    unknown = await _refused(_begin_login(ctx, OFF, "nobody"), "webauthn_login_hint_disabled")

    assert (known.kind, str(known), known.details) == (unknown.kind, str(unknown), unknown.details)


async def test_a_hinted_login_logs_in_with_a_non_discoverable_passkey() -> None:
    config = attrs.evolve(WEBAUTHN_CONFIG, login_hints=True, max_credentials=4)
    ctx = _context(webauthn_config=config)
    await _account(ctx)
    await _account(ctx, "bob")
    identity = await _signed_in(ctx)
    device = _device(discoverable=False)
    spare = _device()
    await _register(ctx, identity, device)
    await _register(ctx, identity, spare)

    # Nothing discoverable to answer a usernameless login with.
    with pytest.raises(LookupError):
        await _passkey_login(ctx, OFF, device)

    assert (await _passkey_login(ctx, OFF, device, hint="alice")).access_token

    # An unknown login, one without passkeys and one with two each list exactly
    # max_credentials ids, of the lengths decoys take, the same ones on every call.
    for hint in ("nobody", "bob", "alice"):
        first = (await _begin_login(ctx, OFF, hint)).options["allowCredentials"]
        again = (await _begin_login(ctx, OFF, hint)).options["allowCredentials"]

        assert len(first) == config.max_credentials, hint
        assert {len(b64url_decode(c["id"])) for c in first} <= set(config.decoy_id_lengths)
        assert first == again


async def test_password_then_a_passkey_completes_a_required_login() -> None:
    sink = _Sink()
    ctx = _context(sink)
    clock = FrozenTimeSource(_T0)
    device = _device()

    with bind_time_source(clock):
        await _account(ctx)
        identity = await _signed_in(ctx)
        await _register(ctx, identity, device)
        clock.instant += timedelta(minutes=10)
        password_at = clock.instant
        pending = await _password_login(ctx, REQUIRED)

        assert isinstance(pending, AuthnLoginResponseDTO)
        assert pending.factors == ["webauthn"]
        assert pending.enrolment_required is False

        clock.instant += timedelta(minutes=1)
        ceremony = await _run(
            ctx,
            REQUIRED,
            AuthnKernelOp.MFA_CHALLENGE,
            AuthnMfaChallengeRequestDTO(ticket=pending.ticket, factor="webauthn"),
        )
        assert isinstance(ceremony, AuthnMfaChallengeDTO)
        assert ceremony.options is not None and ceremony.secret is None
        assert [c["id"] for c in ceremony.options["allowCredentials"]] == [
            c.credential_id for c in (await _list(ctx, identity)).credentials
        ]

        tokens = await _run(
            ctx,
            REQUIRED,
            AuthnKernelOp.MFA_VERIFY,
            AuthnMfaVerifyRequestDTO(
                ticket=pending.ticket,
                ceremony_id=ceremony.ceremony_id,
                credential=device.get(ceremony.options),
            ),
        )
        completed = await _bound(ctx, tokens)

    assert completed.context is not None
    assert completed.context.amr == frozenset({"pwd", "hwk", "mfa"})
    assert completed.context.auth_time == password_at
    assert sink.kinds()[-2:] == [
        AuthnEventKind.SECOND_FACTOR_REQUIRED,
        AuthnEventKind.LOGIN_SUCCEEDED,
    ]


async def test_a_ceremony_answers_only_the_ticket_it_was_begun_for() -> None:
    ctx = _context()
    device = _device()

    await _account(ctx)
    await _register(ctx, await _signed_in(ctx), device)
    first = await _password_login(ctx, REQUIRED)
    second = await _password_login(ctx, REQUIRED)
    ceremony = await _run(
        ctx,
        REQUIRED,
        AuthnKernelOp.MFA_CHALLENGE,
        AuthnMfaChallengeRequestDTO(ticket=first.ticket, factor="webauthn"),
    )

    await _refused(
        _run(
            ctx,
            REQUIRED,
            AuthnKernelOp.MFA_VERIFY,
            AuthnMfaVerifyRequestDTO(
                ticket=second.ticket,
                ceremony_id=ceremony.ceremony_id,
                credential=device.get(ceremony.options),
            ),
        ),
        "invalid_credentials",
    )


@pytest.mark.parametrize("uv_satisfies", [True, False], ids=["uv-satisfies", "uv-does-not"])
async def test_a_passkey_that_verified_its_user_completes_a_required_login_alone(
    uv_satisfies: bool,
) -> None:
    spec = attrs.evolve(
        REQUIRED, mfa=attrs.evolve(REQUIRED.mfa, passkey_uv_satisfies_mfa=uv_satisfies)
    )
    ctx = _context()
    device = _device()

    await _account(ctx)
    await _register(ctx, await _signed_in(ctx), device)
    answer = await _passkey_login(ctx, spec, device)

    if uv_satisfies:
        assert isinstance(answer, AuthnLoginResponseDTO) and answer.access_token
        identity = await _bound(ctx, answer)
        assert identity.context is not None
        assert identity.context.amr == frozenset({"hwk", "mfa"})

        return

    # The passkey's own family is never asked again: the password is.
    assert answer.mfa_required is True
    assert answer.factors == ["password"]

    tokens = await _run(
        ctx,
        spec,
        AuthnKernelOp.MFA_VERIFY,
        AuthnMfaVerifyRequestDTO(ticket=answer.ticket, password="pw-1"),
    )
    identity = await _bound(ctx, tokens)

    assert identity.context is not None
    assert identity.context.amr == frozenset({"hwk", "pwd", "mfa"})


async def test_the_apps_own_secret_completes_a_passkey_login_without_a_password_account() -> None:
    spec = attrs.evolve(
        REQUIRED, mfa=attrs.evolve(REQUIRED.mfa, passkey_uv_satisfies_mfa=False)
    )
    knowledge = AppKnowledge(secret="passphrase")
    ctx = _context(knowledge_factors={AUTHN_ROUTE: lambda ctx, spec: knowledge})
    device = _device()
    principal = await stack_principal(ctx)
    recent = AuthnContext(amr=frozenset({"otp"}), auth_time=utcnow())
    await _register(ctx, AuthnIdentity(principal_id=principal, context=recent), device)

    answer = await _passkey_login(ctx, spec, device)

    # Asked for the secret the app checks, though no password account exists.
    assert answer.mfa_required is True
    assert answer.factors == ["password"]

    tokens = await _run(
        ctx,
        spec,
        AuthnKernelOp.MFA_VERIFY,
        AuthnMfaVerifyRequestDTO(ticket=answer.ticket, password="passphrase"),
    )
    identity = await _bound(ctx, tokens)

    assert knowledge.checked == [principal]
    assert identity.context is not None
    assert identity.context.amr == frozenset({"hwk", "pwd", "mfa"})


async def test_a_passkey_completing_a_login_resets_its_own_key() -> None:
    # The stack locks at three failures: two failed passkey logins, then a completed one.
    ctx = _context()
    device = _device()

    await _account(ctx)
    await _register(ctx, await _signed_in(ctx), device)

    device.corrupt_signature = True
    for _ in range(2):
        await _refused(_passkey_login(ctx, REQUIRED, device), "invalid_credentials")

    device.corrupt_signature = False
    assert (await _passkey_login(ctx, REQUIRED, device)).access_token

    device.corrupt_signature = True
    await _refused(_passkey_login(ctx, REQUIRED, device), "invalid_credentials")
    device.corrupt_signature = False
    assert (await _passkey_login(ctx, REQUIRED, device)).access_token


async def test_wrong_passwords_after_a_passkey_lock_the_password_login() -> None:
    # The stack locks at three failures: two on the ticket and one at the login.
    spec = attrs.evolve(
        REQUIRED, mfa=attrs.evolve(REQUIRED.mfa, passkey_uv_satisfies_mfa=False)
    )
    ctx = _context()
    device = _device()

    await _account(ctx)
    await _register(ctx, await _signed_in(ctx), device)
    pending = await _passkey_login(ctx, spec, device)

    for _ in range(2):
        await _refused(
            _run(
                ctx,
                spec,
                AuthnKernelOp.MFA_VERIFY,
                AuthnMfaVerifyRequestDTO(ticket=pending.ticket, password="wrong"),
            ),
            "invalid_credentials",
        )

    await _refused(
        _run(
            ctx, OFF, AuthnKernelOp.PASSWORD_LOGIN, AuthnLoginRequestDTO(login="alice", password="x")
        ),
        "invalid_credentials",
    )
    await _refused(_password_login(ctx, OFF), "login_locked")


async def test_required_enrols_a_passkey_at_login() -> None:
    spec = AuthnSpec(
        name=AUTHN_ROUTE,
        enabled_methods=_METHODS,
        mfa=MfaPolicy(mode="required", factors=frozenset({"webauthn"})),
    )
    sink = _Sink()
    ctx = _context(sink)
    device = _device()

    await _account(ctx)
    pending = await _password_login(ctx, spec)

    assert pending.enrolment_required is True
    assert pending.factors == ["webauthn"]

    creation = await _run(
        ctx,
        spec,
        AuthnKernelOp.MFA_CHALLENGE,
        AuthnMfaChallengeRequestDTO(ticket=pending.ticket, factor="webauthn"),
    )
    assert creation.options is not None and "pubKeyCredParams" in creation.options

    tokens = await _run(
        ctx,
        spec,
        AuthnKernelOp.MFA_VERIFY,
        AuthnMfaVerifyRequestDTO(
            ticket=pending.ticket,
            ceremony_id=creation.ceremony_id,
            credential=device.create(creation.options),
        ),
    )
    identity = await _bound(ctx, tokens)

    assert identity.context is not None
    assert identity.context.amr == frozenset({"pwd", "hwk", "mfa"})
    assert len((await _list(ctx, identity)).credentials) == 1
    assert AuthnEventKind.FACTOR_ENROLLED in sink.kinds()

    # Enrolled now: the next login asks for the passkey instead.
    again = await _password_login(ctx, spec)
    assert again.enrolment_required is False and again.factors == ["webauthn"]


async def test_a_passkey_enrolled_at_login_is_checked_and_stored_inside_a_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # As on /webauthn/register: the principal's row lock lasts until the passkey commits, and a
    # refused registration rolls back its ceremony's consumption.
    spec = AuthnSpec(
        name=AUTHN_ROUTE,
        enabled_methods=_METHODS,
        mfa=MfaPolicy(mode="required", factors=frozenset({"webauthn"})),
    )
    ctx = _context()
    depths: list[int] = []
    original = WebAuthnAdapter.finish_registration

    async def spy(self: Any, *args: Any, **kwargs: Any) -> Any:
        depths.append(ctx.tx_ctx.depth())
        return await original(self, *args, **kwargs)

    monkeypatch.setattr(WebAuthnAdapter, "finish_registration", spy)
    await _account(ctx)
    pending = await _password_login(ctx, spec)
    creation = await _run(
        ctx,
        spec,
        AuthnKernelOp.MFA_CHALLENGE,
        AuthnMfaChallengeRequestDTO(ticket=pending.ticket, factor="webauthn"),
    )
    await _run(
        ctx,
        spec,
        AuthnKernelOp.MFA_VERIFY,
        AuthnMfaVerifyRequestDTO(
            ticket=pending.ticket,
            ceremony_id=creation.ceremony_id,
            credential=_device().create(creation.options),
        ),
    )

    assert depths == [1]


async def test_a_route_offering_passkeys_answers_a_totp_enrolment_in_the_shared_body() -> None:
    ctx = _context()

    await _account(ctx)
    pending = await _password_login(ctx, REQUIRED)

    assert pending.enrolment_required is True
    assert pending.factors == ["totp", "webauthn"]

    enrolment = await _run(
        ctx,
        REQUIRED,
        AuthnKernelOp.MFA_CHALLENGE,
        AuthnMfaChallengeRequestDTO(ticket=pending.ticket, factor="totp"),
    )

    assert isinstance(enrolment, AuthnMfaChallengeDTO)
    assert enrolment.secret and enrolment.enrolment_id
    assert enrolment.ceremony_id is None and enrolment.options is None


async def test_a_passkey_without_user_verification_and_nothing_to_enrol_is_refused() -> None:
    config = attrs.evolve(WEBAUTHN_CONFIG, user_verification="preferred")
    spec = AuthnSpec(
        name=AUTHN_ROUTE,
        enabled_methods=_METHODS,
        mfa=MfaPolicy(mode="required", factors=frozenset({"webauthn", "recovery_code"})),
    )
    ctx = _context(webauthn_config=config)
    device = _device()

    await _account(ctx)
    await _register(ctx, await _signed_in(ctx), device)
    device.user_verified = False

    await _refused(_passkey_login(ctx, spec, device), "mfa_factor_unavailable")


async def test_a_passkey_recheck_satisfies_a_step_up_guard() -> None:
    sink = _Sink()
    ctx = _context(sink)
    clock = FrozenTimeSource(_T0)
    device = _device()
    guard = RecentAuthRequired(max_age=timedelta(minutes=1), amr=frozenset({"hwk", "swk"}))
    metadata = InvocationMetadata(execution_id=uuid4(), correlation_id=uuid4())

    with bind_time_source(clock):
        await _account(ctx)
        identity = await _signed_in(ctx)
        await _register(ctx, identity, device)
        clock.instant += timedelta(hours=1)

        with ctx.inv_ctx.bind(metadata=metadata, authn=identity):
            await _refused(guard.to_step().factory(ctx)(None), "insufficient_user_authentication")

        ceremony = await _run(ctx, OFF, AuthnKernelOp.REAUTHENTICATE_BEGIN, as_=identity)
        tokens = await _run(
            ctx,
            OFF,
            AuthnKernelOp.REAUTHENTICATE,
            AuthnReauthenticateRequestDTO(
                ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
            ),
            as_=identity,
        )
        stepped = await _bound(ctx, tokens)

        with ctx.inv_ctx.bind(metadata=metadata, authn=stepped):
            await guard.to_step().factory(ctx)(None)

    assert stepped.context is not None
    assert stepped.context.amr == frozenset({"hwk", "mfa"})
    assert AuthnEventKind.REAUTHENTICATED in sink.kinds()


async def test_a_login_ceremony_does_not_answer_a_recheck() -> None:
    ctx = _context()
    device = _device()

    await _account(ctx)
    identity = await _signed_in(ctx)
    await _register(ctx, identity, device)
    login = await _begin_login(ctx, OFF)

    await _refused(
        _run(
            ctx,
            OFF,
            AuthnKernelOp.REAUTHENTICATE,
            AuthnReauthenticateRequestDTO(
                ceremony_id=login.ceremony_id, credential=device.get(login.options)
            ),
            as_=identity,
        ),
        "invalid_credentials",
    )
