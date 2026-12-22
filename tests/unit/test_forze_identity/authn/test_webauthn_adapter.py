"""The passkey adapter over mock documents, driven by the software authenticator.

Every refusal of an assertion is the one ``invalid_credentials`` error, and of a registration the
one ``webauthn_registration_failed``; the log names the step that refused, which is how the
check order is pinned.
"""

from __future__ import annotations

import base64
import json
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import attrs
import pytest
import structlog

pytest.importorskip("fido2")

from fido2 import cbor
from fido2.cose import CoseKey

from forze.application.contracts.authn import (
    AuthnEvent,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnEventSink,
    AuthnIdentity,
    WebAuthnAssertionCredentials,
    WebAuthnRegistrationCredentials,
    credential_digest,
)
from forze.application.contracts.authn.admission import current_authn_admission
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import monotonic
from forze.testing import context_from_deps
from forze_identity.authn.adapters._utils import STALE_RETRIES
from forze_identity.authn.adapters.challenge_store import AuthnChallengeStore
from forze_identity.authn.adapters.credential_deactivation import (
    AuthnCredentialDeactivationHelper,
)
from forze_identity.authn.adapters.webauthn import WebAuthnAdapter
from forze_identity.authn.adapters.webauthn_credentials import principal_credentials
from forze_identity.authn.application.specs import (
    challenge_spec,
    password_account_spec,
    webauthn_credential_spec,
)
from forze_identity.authn.domain.models.account import CreatePasswordAccountCmd
from forze_identity.authn.domain.models.webauthn import (
    CreateWebAuthnCredentialCmd,
    UpdateWebAuthnCredentialCmd,
)
from forze_identity.authn.services import (
    MAX_PUBLIC_KEY_BYTES,
    AdmittedSession,
    ChallengeTokenService,
    FreshEpoch,
    RevocationStates,
    WebAuthnConfig,
    admitted_just_now,
    remember_admitted_session,
)
from forze_identity.authn.testing import SoftwareAuthenticator, cbor_encode
from forze_mock import MockDepsModule
from tests.support.second_factor_conformance import frozen_clock
from tests.support.webauthn_conformance import (
    CONFIG,
    ORIGIN,
    assertion,
    authenticator,
    lifecycle_adapter,
    login,
    outcome,
    register,
    webauthn_adapter,
)

pytestmark = pytest.mark.unit

# ----------------------- #


class _Sink(AuthnEventSink):
    def __init__(self) -> None:
        self.events: list[AuthnEvent] = []

    async def record(self, event: AuthnEvent) -> None:
        self.events.append(event)

    def kinds(self) -> list[AuthnEventKind]:
        return [event.kind for event in self.events]


def _context() -> ExecutionContext:
    return context_from_deps(MockDepsModule()())


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _stale() -> CoreException:
    return exc.concurrency("Stale revision", code="revision_mismatch")


async def _enrolled(
    ctx: ExecutionContext | None = None,
    **knobs: Any,
) -> tuple[WebAuthnAdapter, SoftwareAuthenticator, UUID, _Sink]:
    """An adapter, a device holding a passkey of a fresh principal, and the event sink."""

    sink = _Sink()
    adapter = webauthn_adapter(ctx or _context(), events=AuthnEventEmitter(sink=sink, route="main"))
    device = authenticator(**knobs)
    principal = uuid4()
    await register(adapter, device, principal)

    return adapter, device, principal, sink


async def _refused_at(call: Any, code: str = "invalid_credentials") -> str:
    """Await *call*, expecting the uniform refusal, and return the step the log names."""

    with structlog.testing.capture_logs() as logs, pytest.raises(CoreException) as caught:
        await call

    assert caught.value.code == code
    steps = [entry["step"] for entry in logs if entry["event"].startswith("webauthn.")]
    assert len(steps) == 1

    return steps[0]


def _with_response(credentials: WebAuthnAssertionCredentials, **fields: Any) -> Any:
    credential = dict(credentials.credential)
    credential["response"] = {**credential["response"], **fields}

    return WebAuthnAssertionCredentials(ceremony_id=credentials.ceremony_id, credential=credential)


# ....................... #


class TestAssertion:
    async def test_a_passkey_logs_in_with_the_context_of_its_check(self) -> None:
        adapter, device, principal, _ = await _enrolled()

        with frozen_clock() as clock:
            verified = await login(adapter, device)

        assert verified.issuer == "forze:webauthn"
        assert verified.subject == str(principal)
        assert verified.context is not None
        assert verified.context.amr == frozenset({"hwk", "mfa"})
        assert verified.context.auth_time == clock.instant

    async def test_a_backup_eligible_key_without_verification_is_swk_alone(self) -> None:
        config = WebAuthnConfig(
            rp_id="example.com",
            rp_name="Example",
            origins={ORIGIN},
            user_verification="preferred",
        )
        adapter = webauthn_adapter(_context(), config=config)
        device = authenticator(backup_eligible=True, user_verified=False)
        await register(adapter, device, uuid4())

        verified = await login(adapter, device)

        assert verified.context is not None
        assert verified.context.amr == frozenset({"swk"})

    async def test_a_login_writes_the_counter_the_backup_state_and_the_time(self) -> None:
        ctx = _context()
        adapter, device, principal, _ = await _enrolled(ctx, backup_eligible=True)
        device.backup_state = True

        with frozen_clock() as clock:
            await login(adapter, device)

        row = await ctx.doc.query(webauthn_credential_spec).find(
            filters={"$values": {"principal_id": principal}}
        )
        assert row is not None
        assert (row.sign_count, row.backup_state, row.last_used_at) == (1, True, clock.instant)

    async def test_a_replayed_ceremony_is_refused(self) -> None:
        adapter, device, _, _ = await _enrolled()
        presented = await assertion(adapter, device)
        await adapter.verify_webauthn(presented)

        assert await _refused_at(adapter.verify_webauthn(presented)) == "ceremony"

    async def test_an_expired_ceremony_is_refused(self) -> None:
        adapter, device, _, _ = await _enrolled()

        with frozen_clock() as clock:
            presented = await assertion(adapter, device)
            clock.instant += CONFIG.challenge_ttl

            assert await _refused_at(adapter.verify_webauthn(presented)) == "ceremony"

    async def test_a_registration_ceremony_does_not_answer_a_login(self) -> None:
        adapter, device, principal, _ = await _enrolled()
        ceremony = await adapter.begin_registration(AuthnIdentity(principal_id=principal))
        options = {"challenge": ceremony.options["challenge"], "rpId": CONFIG.rp_id}
        presented = WebAuthnAssertionCredentials(
            ceremony_id=ceremony.ceremony_id, credential=device.get(options)
        )

        assert await _refused_at(adapter.verify_webauthn(presented)) == "ceremony"

    @pytest.mark.parametrize(
        ("client_data", "step"),
        [
            ({"type": "webauthn.create"}, "type"),
            ({"challenge": _b64(b"\x01" * 32)}, "challenge"),
            ({"origin": "https://evil.example.org"}, "origin"),
            ({"origin": "https://app.example.co"}, "origin"),
            ({"origin": "https://app.example.com.evil.org"}, "origin"),
            ({"origin": "https://APP.example.com"}, "origin"),
            ({"origin": "https://app.example.com/"}, "origin"),
            ({"crossOrigin": True}, "origin"),
            ({"topOrigin": ORIGIN}, "origin"),
            ({"crossOrigin": False, "topOrigin": "https://evil.org"}, "origin"),
        ],
    )
    async def test_signed_client_data_that_does_not_match_is_refused(
        self, client_data: dict[str, Any], step: str
    ) -> None:
        adapter, device, _, _ = await _enrolled()
        device.client_data = client_data

        assert await _refused_at(login(adapter, device)) == step

    @pytest.mark.parametrize(
        ("knobs", "step"),
        [
            ({"rp_id": "evil.org"}, "rp_id_hash"),
            ({"user_present": False}, "user_present"),
            ({"user_verified": False}, "user_verified"),
            ({"backup_state": True}, "backup_state"),
            ({"backup_eligible": True}, "backup_eligible"),
            ({"corrupt_signature": True}, "signature"),
        ],
    )
    async def test_an_assertion_failing_a_check_is_refused(
        self, knobs: dict[str, Any], step: str
    ) -> None:
        adapter, device, _, _ = await _enrolled()

        for name, value in knobs.items():
            setattr(device, name, value)

        assert await _refused_at(login(adapter, device)) == step

    async def test_a_challenge_that_is_not_ascii_is_refused(self) -> None:
        adapter, device, _, _ = await _enrolled()
        device.client_data = {"challenge": "\ud800"}

        assert await _refused_at(login(adapter, device)) == "challenge"

    async def test_a_padded_spelling_of_the_challenge_is_refused(self) -> None:
        adapter, device, _, _ = await _enrolled()
        ceremony = await adapter.begin_login(None)
        # The same bytes, spelled otherwise than issued.
        device.client_data = {"challenge": ceremony.options["challenge"] + "="}
        presented = WebAuthnAssertionCredentials(
            ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
        )

        assert await _refused_at(adapter.verify_webauthn(presented)) == "challenge"

    async def test_a_passkey_login_forgets_a_token_verified_before_it(self) -> None:
        adapter, device, principal, _ = await _enrolled()
        session = AdmittedSession(principal_id=principal, session_id=uuid4(), family_id=None, epoch=1)
        states = RevocationStates(route="states", ttl=timedelta(minutes=1))
        remember_admitted_session(
            session, fresh=FreshEpoch(principal_id=principal, states=states, until=monotonic() + 60)
        )

        await login(adapter, device)

        # The eligibility check after a passkey reads the principal, and an issue re-checks
        # the passkey's login, not the token's session.
        assert admitted_just_now(principal) is None
        assert current_authn_admission() is None

    async def test_a_ceremony_consumed_by_a_concurrent_answer_is_refused(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter, device, _, _ = await _enrolled()
        presented = await assertion(adapter, device)

        async def lost(self: Any, row: Any) -> None:
            return None

        monkeypatch.setattr(AuthnChallengeStore, "consume", lost)

        assert await _refused_at(adapter.verify_webauthn(presented)) == "ceremony"

    async def test_a_login_racing_another_twice_is_refused(self) -> None:
        ctx = _context()
        _, device, _, _ = await _enrolled(ctx)
        cmd = _Scripted(ctx.doc.command(webauthn_credential_spec), "update", _stale(), _stale())
        adapter = webauthn_adapter(ctx, cmd=cmd)

        assert await _refused_at(login(adapter, device)) == "concurrent_use"

    async def test_a_login_whose_passkey_went_away_during_its_write_is_refused(self) -> None:
        ctx = _context()
        _, device, principal, _ = await _enrolled(ctx)
        inner = ctx.doc.command(webauthn_credential_spec)
        row = await ctx.doc.query(webauthn_credential_spec).find(
            filters={"$values": {"principal_id": principal}}
        )
        assert row is not None

        async def removed() -> CoreException:
            await inner.kill(row.id)
            return exc.not_found("Gone")

        adapter = webauthn_adapter(ctx, cmd=_Scripted(inner, "update", removed))

        assert await _refused_at(login(adapter, device)) == "credential"

    async def test_a_retried_write_keeps_the_later_use_time(self) -> None:
        ctx = _context()
        _, device, principal, _ = await _enrolled(ctx)
        qry, inner = ctx.doc.query(webauthn_credential_spec), ctx.doc.command(webauthn_credential_spec)

        with frozen_clock() as clock:
            later = clock.instant + timedelta(minutes=5)

            async def another_login() -> CoreException:
                row = await qry.find(filters={"$values": {"principal_id": principal}})
                assert row is not None
                await inner.update(
                    row.id,
                    row.rev,
                    UpdateWebAuthnCredentialCmd(last_used_at=later),
                    return_new=False,
                    merge=False,
                )
                return _stale()

            await login(webauthn_adapter(ctx, cmd=_Scripted(inner, "update", another_login)), device)

        stored = await qry.find(filters={"$values": {"principal_id": principal}})
        assert stored is not None and stored.last_used_at == later
        assert stored.sign_count == 1

    @pytest.mark.parametrize("before", [(), (_stale(),)])
    async def test_a_write_failing_otherwise_propagates(self, before: tuple[Any, ...]) -> None:
        ctx = _context()
        _, device, _, _ = await _enrolled(ctx)
        cmd = _Scripted(
            ctx.doc.command(webauthn_credential_spec), "update", *before, exc.internal("Down")
        )

        with pytest.raises(CoreException) as caught:
            await login(webauthn_adapter(ctx, cmd=cmd), device)

        assert caught.value.code == "core.internal"

    async def test_authenticator_data_changed_after_signing_is_refused(self) -> None:
        adapter, device, _, _ = await _enrolled()
        presented = await assertion(adapter, device)
        data = bytearray(
            base64.urlsafe_b64decode(presented.credential["response"]["authenticatorData"] + "==")
        )
        data[36] ^= 0x01  # the counter's last byte

        tampered = _with_response(presented, authenticatorData=_b64(bytes(data)))

        assert await _refused_at(adapter.verify_webauthn(tampered)) == "signature"

    async def test_a_key_stored_with_another_algorithm_is_refused(self) -> None:
        ctx = _context()
        adapter, device, principal, _ = await _enrolled(ctx)
        row = await ctx.doc.query(webauthn_credential_spec).find(
            filters={"$values": {"principal_id": principal}}
        )
        assert row is not None
        # The row as a store edited behind forze's back would hold it.
        await ctx.doc.command(webauthn_credential_spec).kill(row.id)
        await ctx.doc.command(webauthn_credential_spec).create(
            CreateWebAuthnCredentialCmd(
                **row.model_dump(include=set(CreateWebAuthnCredentialCmd.model_fields))
                | {"alg": -8}
            )
        )

        assert await _refused_at(login(adapter, device)) == "signature"

    async def test_a_passkey_whose_algorithm_was_removed_from_config_still_logs_in(self) -> None:
        ctx = _context()
        _, device, principal, _ = await _enrolled(ctx)
        assert device.algorithm == -7
        removed = webauthn_adapter(ctx, config=attrs.evolve(CONFIG, algorithms=(-8,)))

        verified = await login(removed, device)

        assert verified.subject == str(principal)

    async def test_an_unknown_credential_is_refused(self) -> None:
        adapter, _, _, _ = await _enrolled()
        stranger = authenticator()
        stranger.create(
            {
                "rp": {"id": CONFIG.rp_id},
                "user": {"id": _b64(b"u")},
                "challenge": _b64(b"c"),
                "authenticatorSelection": {"residentKey": "required"},
            }
        )

        assert await _refused_at(login(adapter, stranger)) == "credential"

    @pytest.mark.parametrize(
        "change",
        [
            {"type": "public-key-ish"},
            {"id": "AAAA"},
            {"rawId": "AAAA="},
            {"rawId": 7},
            {"id": "AAF", "rawId": "AAF"},
            {"response": "nope"},
            {"response": {}},
        ],
    )
    async def test_a_response_of_another_shape_is_refused(self, change: dict[str, Any]) -> None:
        adapter, device, _, _ = await _enrolled()
        presented = await assertion(adapter, device)
        credential = {**presented.credential, **change}

        assert (
            await _refused_at(
                adapter.verify_webauthn(
                    WebAuthnAssertionCredentials(
                        ceremony_id=presented.ceremony_id, credential=credential
                    )
                )
            )
            == "response"
        )

    @pytest.mark.parametrize(
        ("field", "value", "step"),
        [
            ("clientDataJSON", _b64(b"not json"), "client_data"),
            ("clientDataJSON", _b64(json.dumps([1]).encode()), "client_data"),
            ("authenticatorData", _b64(b"\x00" * 10), "authenticator_data"),
            ("signature", "+/==", "response"),
        ],
    )
    async def test_garbage_parts_are_refused(self, field: str, value: str, step: str) -> None:
        adapter, device, _, _ = await _enrolled()
        presented = _with_response(await assertion(adapter, device), **{field: value})

        assert await _refused_at(adapter.verify_webauthn(presented)) == step

    async def test_every_refusal_is_the_same_error(self) -> None:
        adapter, device, _, _ = await _enrolled()
        errors = []

        for knob in ("corrupt_signature", "user_present", "rp_id"):
            setattr(device, knob, "evil.org" if knob == "rp_id" else not getattr(device, knob))

            with pytest.raises(CoreException) as caught:
                await login(adapter, device)

            errors.append(caught.value)
            setattr(device, knob, None if knob == "rp_id" else not getattr(device, knob))

        with pytest.raises(CoreException) as caught:
            await adapter.verify_webauthn(
                WebAuthnAssertionCredentials(ceremony_id="unknown", credential={})
            )

        errors.append(caught.value)
        shapes = {(e.kind, e.code, str(e), repr(e.details)) for e in errors}
        assert len(errors) == 4 and len(shapes) == 1
        assert errors[0].code == "invalid_credentials"


# ....................... #


class TestUserHandle:
    async def test_a_usernameless_login_needs_the_user_handle(self) -> None:
        adapter, device, _, _ = await _enrolled()

        for handle in (None, ""):
            presented = _with_response(await assertion(adapter, device), userHandle=handle)
            assert await _refused_at(adapter.verify_webauthn(presented)) == "user_handle"

    @pytest.mark.parametrize("handle", [_b64(b"\x00" * 32), "not base64url!"])
    async def test_a_usernameless_login_refuses_another_user_handle(self, handle: str) -> None:
        adapter, device, _, _ = await _enrolled()
        presented = _with_response(await assertion(adapter, device), userHandle=handle)

        assert await _refused_at(adapter.verify_webauthn(presented)) == "user_handle"

    async def test_the_handle_is_random_and_shared_by_a_principals_passkeys(self) -> None:
        ctx = _context()
        adapter, device, principal, _ = await _enrolled(ctx)
        await register(adapter, authenticator(), principal)
        rows = (
            await ctx.doc.query(webauthn_credential_spec).find_many(
                filters={"$values": {"principal_id": principal}}
            )
        ).hits

        assert len({row.user_handle for row in rows}) == 1
        handle = base64.urlsafe_b64decode(rows[0].user_handle + "==")
        assert len(handle) == 32 and principal.bytes not in handle
        assert next(iter(device.credentials.values())).user_handle == handle

    async def test_the_handle_holds_across_racing_ceremonies_and_a_revocation(self) -> None:
        ctx = _context()
        adapter = webauthn_adapter(ctx)
        me = AuthnIdentity(principal_id=uuid4())
        # Two ceremonies begun before any passkey exists.
        handles = {(await adapter.begin_registration(me)).options["user"]["id"] for _ in range(2)}
        info = await register(adapter, authenticator(), me.principal_id)
        await lifecycle_adapter(ctx).revoke(me, info.credential_id)
        handles.add((await adapter.begin_registration(me)).options["user"]["id"])

        assert len(handles) == 1
        other = await adapter.begin_registration(AuthnIdentity(principal_id=uuid4()))
        assert other.options["user"]["id"] not in handles

    async def test_the_handle_holds_across_a_pepper_rotation_and_a_revocation(self) -> None:
        ctx = _context()
        lifecycle = lifecycle_adapter(ctx)
        me = AuthnIdentity(principal_id=uuid4())
        info = await register(webauthn_adapter(ctx), authenticator(), me.principal_id)
        before = (await webauthn_adapter(ctx).begin_registration(me)).options["user"]["id"]
        await lifecycle.revoke(me, info.credential_id)
        rotated = AuthnChallengeStore(
            token_svc=ChallengeTokenService(pepper=b"r" * 32),
            qry=ctx.doc.query(challenge_spec),
            cmd=ctx.doc.command(challenge_spec),
        )

        after = await webauthn_adapter(ctx, challenges=rotated).begin_registration(me)

        # The revoked passkey may still sit on the authenticator: the new one replaces it.
        assert after.options["user"]["id"] == before

    @pytest.mark.parametrize("revoked", [False, True])
    async def test_a_ceremony_begun_under_another_handle_key_does_not_store_a_second_handle(
        self, revoked: bool
    ) -> None:
        ctx = _context()
        me = AuthnIdentity(principal_id=uuid4())
        stale = webauthn_adapter(ctx)
        ceremony = await stale.begin_registration(me)  # no passkey yet: a handle from the old key
        fresh = webauthn_adapter(ctx, handle_key=b"h" * 32)
        info = await register(fresh, authenticator(), me.principal_id)

        if revoked:
            await lifecycle_adapter(ctx).revoke(me, info.credential_id)

        finish = stale.finish_registration(
            me,
            WebAuthnRegistrationCredentials(
                ceremony_id=ceremony.ceremony_id,
                credential=authenticator().create(ceremony.options),
            ),
        )

        assert await _refused_at(finish, code="webauthn_registration_failed") == "user_handle"
        rows = await principal_credentials(ctx.doc.query(webauthn_credential_spec), me.principal_id)
        assert len({row.user_handle for row in rows}) == 1

    @pytest.mark.parametrize("revoked", [False, True], ids=["active", "revoked"])
    async def test_handles_already_mixed_do_not_block_a_later_registration(
        self, revoked: bool
    ) -> None:
        # Two first ceremonies racing across a handle-key change on a backend without a row
        # lock can both store their handle; a later registration still succeeds.
        ctx = _context()
        me = AuthnIdentity(principal_id=uuid4())
        adapter = webauthn_adapter(ctx)
        info = await register(adapter, authenticator(), me.principal_id)
        qry, cmd = ctx.doc.query(webauthn_credential_spec), ctx.doc.command(webauthn_credential_spec)
        row = await qry.find(filters={"$values": {"principal_id": me.principal_id}})
        assert row is not None
        template = row.model_dump(include=set(CreateWebAuthnCredentialCmd.model_fields))
        await cmd.create(
            CreateWebAuthnCredentialCmd(
                **template | {"credential_id": "raced-in", "user_handle": "b3RoZXItaGFuZGxl"}
            )
        )

        if revoked:
            await lifecycle_adapter(ctx).revoke(me, info.credential_id)
            await lifecycle_adapter(ctx).revoke(me, "raced-in")

        await register(adapter, authenticator(), me.principal_id)

        rows = await principal_credentials(qry, me.principal_id)
        assert len(rows) == 3


# ....................... #


class TestCounter:
    async def test_a_regression_is_refused_and_reported(self) -> None:
        adapter, device, principal, sink = await _enrolled()
        await login(adapter, device)  # stored count: 1
        held = next(iter(device.credentials.values()))
        device.counter, held.sign_count = "fixed", 1

        assert await _refused_at(login(adapter, device)) == "sign_count"
        regression = sink.events[-1]
        assert regression.kind is AuthnEventKind.WEBAUTHN_SIGN_COUNT_REGRESSION
        assert regression.principal_id == principal
        assert regression.details == {
            "credential": credential_digest(_b64(held.credential_id)),
            "stored": "1",
            "received": "1",
        }

    async def test_a_zero_after_a_count_is_a_regression(self) -> None:
        adapter, device, _, sink = await _enrolled()
        await login(adapter, device)  # stored count: 1
        device.counter = "zero"

        assert await _refused_at(login(adapter, device)) == "sign_count"
        assert sink.kinds()[-1] is AuthnEventKind.WEBAUTHN_SIGN_COUNT_REGRESSION

    async def test_zero_after_zero_is_accepted_for_synced_passkeys(self) -> None:
        adapter, device, _, sink = await _enrolled(counter="zero")

        await login(adapter, device)
        await login(adapter, device)

        assert AuthnEventKind.WEBAUTHN_SIGN_COUNT_REGRESSION not in sink.kinds()

    async def test_a_regression_on_a_bad_signature_is_not_reported(self) -> None:
        adapter, device, _, sink = await _enrolled()
        device.counter, device.corrupt_signature = "zero", True

        assert await _refused_at(login(adapter, device)) == "signature"
        assert AuthnEventKind.WEBAUTHN_SIGN_COUNT_REGRESSION not in sink.kinds()


# ....................... #


class TestCheckOrder:
    @pytest.mark.parametrize(
        ("knobs", "client_data", "step"),
        [
            ({}, {"type": "webauthn.create", "origin": "https://evil.org"}, "type"),
            ({}, {"challenge": _b64(b"\x02" * 32), "origin": "https://evil.org"}, "challenge"),
            ({"rp_id": "evil.org"}, {"origin": "https://evil.org"}, "origin"),
            ({"rp_id": "evil.org", "user_verified": False}, {}, "rp_id_hash"),
            ({"user_present": False, "user_verified": False}, {}, "user_present"),
            ({"user_verified": False, "backup_eligible": True}, {}, "user_verified"),
            ({"backup_eligible": True, "corrupt_signature": True}, {}, "backup_eligible"),
            ({"corrupt_signature": True, "counter": "zero"}, {}, "signature"),
        ],
    )
    async def test_the_earlier_of_two_failed_checks_is_the_one_logged(
        self, knobs: dict[str, Any], client_data: dict[str, Any], step: str
    ) -> None:
        adapter, device, _, _ = await _enrolled()
        device.client_data = client_data

        for name, value in knobs.items():
            setattr(device, name, value)

        assert await _refused_at(login(adapter, device)) == step

    async def test_an_unknown_credential_is_found_before_its_signature_is_checked(self) -> None:
        adapter, device, _, _ = await _enrolled()
        presented = await assertion(adapter, device)
        tampered = dict(presented.credential)
        tampered["id"] = tampered["rawId"] = _b64(b"\x09" * 16)
        presented = WebAuthnAssertionCredentials(
            ceremony_id=presented.ceremony_id, credential=tampered
        )

        assert await _refused_at(adapter.verify_webauthn(presented)) == "credential"

    async def test_the_ceremony_is_consumed_before_the_response_is_read(self) -> None:
        adapter, device, _, _ = await _enrolled()
        presented = await assertion(adapter, device)
        broken = WebAuthnAssertionCredentials(ceremony_id=presented.ceremony_id, credential={})

        assert await _refused_at(adapter.verify_webauthn(broken)) == "response"
        # The good response, sent after, finds its ceremony spent.
        assert await _refused_at(adapter.verify_webauthn(presented)) == "ceremony"

    async def test_logs_carry_a_digest_never_the_credential_id(self) -> None:
        adapter, device, _, _ = await _enrolled()
        device.corrupt_signature = True
        presented = await assertion(adapter, device)

        with structlog.testing.capture_logs() as logs, pytest.raises(CoreException):
            await adapter.verify_webauthn(presented)

        raw_id = presented.credential["rawId"]
        assert raw_id not in str(logs)
        assert logs[-1]["credential"] == credential_digest(raw_id)


# ....................... #


class TestRegistration:
    async def test_a_registration_stores_the_passkey_and_reports_it(self) -> None:
        sink = _Sink()
        ctx = _context()
        adapter = webauthn_adapter(ctx, events=AuthnEventEmitter(sink=sink, route="main"))
        device, principal = authenticator(backup_eligible=True), uuid4()

        info = await register(adapter, device, principal, label="laptop")

        assert (info.label, info.backup_eligible, info.backup_state, info.is_active) == (
            "laptop",
            True,
            False,
            True,
        )
        assert info.transports == ("internal",)
        assert info.alg == -7
        row = await ctx.doc.query(webauthn_credential_spec).find(
            filters={"$values": {"credential_id": info.credential_id}}
        )
        assert row is not None and row.alg == -7 and row.uv_at_registration and row.sign_count == 0
        assert sink.events[-1].kind is AuthnEventKind.FACTOR_ENROLLED
        assert sink.events[-1].details == {
            "factor": "webauthn",
            "credential": credential_digest(info.credential_id),
        }

    async def test_the_options_exclude_the_principals_passkeys(self) -> None:
        ctx = _context()
        adapter, _, principal, _ = await _enrolled(ctx)
        ceremony = await adapter.begin_registration(AuthnIdentity(principal_id=principal))
        options = ceremony.options

        assert [item["id"] for item in options["excludeCredentials"]] == [
            info.credential_id for info in await lifecycle_adapter(ctx).list_principal(principal)
        ]
        assert options["attestation"] == "none"
        assert options["authenticatorSelection"]["userVerification"] == "required"
        assert [p["alg"] for p in options["pubKeyCredParams"]] == [-7, -8, -257]

    @pytest.mark.parametrize(
        ("knobs", "client_data", "step"),
        [
            ({}, {"type": "webauthn.get"}, "type"),
            ({}, {"origin": "https://evil.org"}, "origin"),
            ({"rp_id": "evil.org"}, {}, "rp_id_hash"),
            ({"user_verified": False}, {}, "user_verified"),
            ({"attestation_format": "packed"}, {}, "attestation"),
            ({"attestation_statement": {"alg": -7}}, {}, "attestation"),
            ({"algorithm": -36}, {}, "algorithm"),
            ({"credential_id_length": 1024}, {}, "response"),
            ({}, {"topOrigin": ORIGIN}, "origin"),
            ({}, {"challenge": "\ud800"}, "challenge"),
        ],
    )
    async def test_a_registration_failing_a_check_is_refused(
        self, knobs: dict[str, Any], client_data: dict[str, Any], step: str
    ) -> None:
        adapter = webauthn_adapter(_context())
        device = authenticator(client_data=client_data, **knobs)

        assert (
            await _refused_at(
                register(adapter, device, uuid4()), code="webauthn_registration_failed"
            )
            == step
        )

    async def test_a_credential_id_is_registered_once_for_anyone(self) -> None:
        adapter, device, principal, _ = await _enrolled()
        held = next(iter(device.credentials))

        for owner in (principal, uuid4()):
            copy = authenticator(credential_id=held)
            assert (
                await _refused_at(
                    register(adapter, copy, owner), code="webauthn_registration_failed"
                )
                == "duplicate"
            )

    async def test_the_passkey_count_is_capped(self) -> None:
        config = WebAuthnConfig(
            rp_id="example.com", rp_name="Example", origins={ORIGIN}, max_credentials=1
        )
        adapter = webauthn_adapter(_context(), config=config)
        principal = uuid4()
        identity = AuthnIdentity(principal_id=principal)
        pending = await adapter.begin_registration(identity)
        await register(adapter, authenticator(), principal)

        assert (
            await _refused_at(
                adapter.begin_registration(identity), code="webauthn_registration_failed"
            )
            == "max_credentials"
        )
        late = WebAuthnRegistrationCredentials(
            ceremony_id=pending.ceremony_id, credential=authenticator().create(pending.options)
        )
        assert (
            await _refused_at(
                adapter.finish_registration(identity, late), code="webauthn_registration_failed"
            )
            == "max_credentials"
        )

    async def test_the_principal_is_read_under_its_lock_and_an_inactive_one_stores_nothing(
        self,
    ) -> None:
        checked: list[tuple[UUID, bool]] = []
        inactive: set[UUID] = set()

        @attrs.define
        class _Eligibility:
            async def require_authentication_allowed(
                self, principal_id: UUID, *, for_update: bool = False
            ) -> None:
                checked.append((principal_id, for_update))

                if principal_id in inactive:
                    raise exc.authentication("Principal not found")

        ctx = _context()
        adapter = webauthn_adapter(ctx, eligibility=_Eligibility())
        principal = uuid4()
        await register(adapter, authenticator(), principal)

        assert checked == [(principal, True)]

        inactive.add(principal)

        with pytest.raises(CoreException) as caught:
            await register(adapter, authenticator(), principal)

        assert caught.value.kind is ExceptionKind.AUTHENTICATION
        assert len(await principal_credentials(adapter.qry, principal, active=True)) == 1

    async def test_another_principals_ceremony_is_refused_and_left_live(self) -> None:
        adapter = webauthn_adapter(_context())
        owner = AuthnIdentity(principal_id=uuid4())
        ceremony = await adapter.begin_registration(owner)
        response = authenticator().create(ceremony.options)
        presented = WebAuthnRegistrationCredentials(
            ceremony_id=ceremony.ceremony_id, credential=response
        )

        assert (
            await _refused_at(
                adapter.finish_registration(AuthnIdentity(principal_id=uuid4()), presented),
                code="webauthn_registration_failed",
            )
            == "ceremony"
        )
        await adapter.finish_registration(owner, presented)
        assert (
            await _refused_at(
                adapter.finish_registration(owner, presented),
                code="webauthn_registration_failed",
            )
            == "ceremony"
        )

    async def test_a_response_naming_another_credential_than_it_attests_is_refused(
        self,
    ) -> None:
        adapter = webauthn_adapter(_context())
        identity = AuthnIdentity(principal_id=uuid4())
        ceremony = await adapter.begin_registration(identity)
        response = authenticator().create(ceremony.options)
        response["id"] = response["rawId"] = _b64(b"\x05" * 16)
        presented = WebAuthnRegistrationCredentials(
            ceremony_id=ceremony.ceremony_id, credential=response
        )

        assert (
            await _refused_at(
                adapter.finish_registration(identity, presented),
                code="webauthn_registration_failed",
            )
            == "credential_data"
        )

    async def test_an_attestation_object_that_does_not_parse_is_refused(self) -> None:
        adapter = webauthn_adapter(_context())
        identity = AuthnIdentity(principal_id=uuid4())
        ceremony = await adapter.begin_registration(identity)
        response = authenticator().create(ceremony.options)
        response["response"]["attestationObject"] = _b64(b"\xff\x00")
        presented = WebAuthnRegistrationCredentials(
            ceremony_id=ceremony.ceremony_id, credential=response
        )

        assert (
            await _refused_at(
                adapter.finish_registration(identity, presented),
                code="webauthn_registration_failed",
            )
            == "attestation_object"
        )

    async def test_an_attestation_whose_auth_data_is_not_bytes_is_refused_before_parsing(
        self,
    ) -> None:
        adapter = webauthn_adapter(_context())
        identity = AuthnIdentity(principal_id=uuid4())
        ceremony = await adapter.begin_registration(identity)
        response = authenticator().create(ceremony.options)
        # An integer the parser would take as a buffer size; 37 parses, so the guard must act.
        response["response"]["attestationObject"] = _b64(
            cbor_encode({"fmt": "none", "attStmt": {}, "authData": 37})
        )
        presented = WebAuthnRegistrationCredentials(
            ceremony_id=ceremony.ceremony_id, credential=response
        )

        assert (
            await _refused_at(
                adapter.finish_registration(identity, presented),
                code="webauthn_registration_failed",
            )
            == "attestation_object"
        )

    async def test_a_store_failing_otherwise_than_a_conflict_propagates(self) -> None:
        ctx = _context()
        cmd = _Scripted(ctx.doc.command(webauthn_credential_spec), "create", exc.internal("Down"))
        adapter = webauthn_adapter(ctx, cmd=cmd)

        with pytest.raises(CoreException) as caught:
            await register(adapter, authenticator(), uuid4())

        assert caught.value.code == "core.internal"

    @pytest.mark.parametrize("missing", [-2, -3])
    async def test_a_key_no_signature_could_be_checked_with_is_refused(self, missing: int) -> None:
        sink = _Sink()
        adapter = webauthn_adapter(_context(), events=AuthnEventEmitter(sink=sink, route="main"))
        identity = AuthnIdentity(principal_id=uuid4())
        ceremony = await adapter.begin_registration(identity)
        response = authenticator().create(ceremony.options)
        fields = response["response"]
        fields["attestationObject"] = _b64(
            _without_key_member(base64.urlsafe_b64decode(fields["attestationObject"] + "=="), missing)
        )
        presented = WebAuthnRegistrationCredentials(
            ceremony_id=ceremony.ceremony_id, credential=response
        )

        assert (
            await _refused_at(
                adapter.finish_registration(identity, presented),
                code="webauthn_registration_failed",
            )
            == "public_key"
        )
        assert sink.events == []

    async def test_a_label_is_bounded(self) -> None:
        adapter = webauthn_adapter(_context())

        assert await outcome(
            adapter.begin_registration(AuthnIdentity(principal_id=uuid4()), label="x" * 257)
        ) == ("webauthn_label_invalid")


# ....................... #


_ML_DSA_BACKEND = -49 in CoseKey.supported_algorithms()
_NO_ML_DSA = "this cryptography backend has no ML-DSA, so fido2 lists no ML-DSA algorithm"


def _padded_to(total: int) -> dict[int, Any]:
    """A COSE member that brings a P-256 key's CBOR encoding to *total* bytes."""

    p256 = {1: 2, 3: -7, -1: 1, -2: bytes(32), -3: bytes(32)}
    overhead = len(cbor_encode({**p256, -100: bytes(300)})) - 300

    return {-100: bytes(total - overhead)}


class TestPasskeyAlgorithms:
    def test_the_default_algorithms_are_unchanged(self) -> None:
        assert WebAuthnConfig(
            rp_id="example.com", rp_name="Example", origins={ORIGIN}
        ).algorithms == (-7, -8, -257)
        assert MAX_PUBLIC_KEY_BYTES == 4096

    async def test_a_cose_key_over_max_public_key_bytes_is_refused(self) -> None:
        device = authenticator(cose_key=_padded_to(MAX_PUBLIC_KEY_BYTES + 1))

        assert (
            await _refused_at(
                register(webauthn_adapter(_context()), device, uuid4()),
                code="webauthn_registration_failed",
            )
            == "public_key"
        )

    async def test_a_cose_key_of_max_public_key_bytes_is_stored(self) -> None:
        ctx = _context()
        adapter = webauthn_adapter(ctx)
        device, principal = authenticator(cose_key=_padded_to(MAX_PUBLIC_KEY_BYTES)), uuid4()

        info = await register(adapter, device, principal)

        row = await ctx.doc.query(webauthn_credential_spec).find(
            filters={"$values": {"credential_id": info.credential_id}}
        )
        assert row is not None
        assert len(base64.urlsafe_b64decode(row.public_key + "===")) == MAX_PUBLIC_KEY_BYTES
        assert (await login(adapter, device)).subject == str(principal)

    @pytest.mark.skipif(not _ML_DSA_BACKEND, reason=_NO_ML_DSA)
    @pytest.mark.parametrize("alg", [-48, -49, -50], ids=["ML-DSA-44", "ML-DSA-65", "ML-DSA-87"])
    async def test_an_ml_dsa_passkey_registers_and_logs_in_once_listed(self, alg: int) -> None:
        ctx = _context()
        adapter = webauthn_adapter(ctx, config=attrs.evolve(CONFIG, algorithms=(-7, alg)))
        device, principal = authenticator(algorithm=alg), uuid4()

        info = await register(adapter, device, principal)

        assert info.alg == alg
        assert (await login(adapter, device)).subject == str(principal)
        listed = await lifecycle_adapter(ctx).list_principal(principal)
        assert [entry.alg for entry in listed] == [alg]

        device.corrupt_signature = True
        assert await _refused_at(login(adapter, device)) == "signature"

    @pytest.mark.skipif(not _ML_DSA_BACKEND, reason=_NO_ML_DSA)
    async def test_an_ml_dsa_passkey_is_refused_while_its_algorithm_is_not_listed(self) -> None:
        assert (
            await _refused_at(
                register(webauthn_adapter(_context()), authenticator(algorithm=-49), uuid4()),
                code="webauthn_registration_failed",
            )
            == "algorithm"
        )

    @pytest.mark.skipif(not _ML_DSA_BACKEND, reason=_NO_ML_DSA)
    async def test_an_ml_dsa_key_stored_as_another_suite_is_refused(self) -> None:
        ctx = _context()
        adapter = webauthn_adapter(ctx, config=attrs.evolve(CONFIG, algorithms=(-48, -49)))
        device, principal = authenticator(algorithm=-49), uuid4()
        info = await register(adapter, device, principal)
        row = await ctx.doc.query(webauthn_credential_spec).find(
            filters={"$values": {"credential_id": info.credential_id}}
        )
        assert row is not None
        await ctx.doc.command(webauthn_credential_spec).kill(row.id)
        await ctx.doc.command(webauthn_credential_spec).create(
            CreateWebAuthnCredentialCmd(
                **row.model_dump(include=set(CreateWebAuthnCredentialCmd.model_fields))
                | {"alg": -48}
            )
        )

        assert await _refused_at(login(adapter, device)) == "signature"


# ....................... #


class TestHints:
    async def test_a_hint_is_refused_alike_for_any_login_while_hints_are_off(self) -> None:
        adapter, _, _, _ = await _enrolled()

        for hint in ("nobody", "alice"):
            assert await outcome(adapter.begin_login(hint)) == "webauthn_login_hint_disabled"

    async def test_hints_need_the_password_accounts(self) -> None:
        config = attrs.evolve(CONFIG, login_hints=True)

        with pytest.raises(CoreException) as caught:
            webauthn_adapter(_context(), config=config)

        assert caught.value.code == "webauthn_login_hints_unresolvable"

    async def test_every_hinted_answer_has_the_same_count_and_lengths(self) -> None:
        ctx = _context()
        adapter = _hinted_adapter(ctx)
        alice, bob = await _account(ctx, "alice"), await _account(ctx, "bob")
        for length in (16, 32):
            await register(adapter, authenticator(credential_id_length=length), alice)

        for login_name in ("alice", "bob", "nobody"):
            ids = await _allowed(adapter, login_name)

            assert len(ids) == CONFIG.max_credentials
            assert {len(base64.urlsafe_b64decode(i + "==")) for i in ids} <= {16, 32, 48, 64}
            assert ids == await _allowed(_hinted_adapter(ctx), login_name)

        assert bob  # a login without passkeys answers like an unknown one
        assert set(await _allowed(adapter, "alice")).isdisjoint(await _allowed(adapter, "bob"))

    async def test_a_hinted_login_works_with_a_non_discoverable_passkey(self) -> None:
        ctx = _context()
        adapter = _hinted_adapter(ctx)
        alice = await _account(ctx, "alice")
        device = authenticator(discoverable=False)
        await register(adapter, device, alice)

        presented = _with_response(await assertion(adapter, device, "alice"), userHandle=None)
        verified = await adapter.verify_webauthn(presented)

        assert verified.subject == str(alice)
        # Without the hint, no options list it, so the authenticator offers nothing.
        with pytest.raises(LookupError):
            await assertion(adapter, device)
        ceremony = await adapter.begin_login("alice")
        assert all(set(item) == {"type", "id"} for item in ceremony.options["allowCredentials"])

    async def test_a_hinted_ceremony_refuses_another_principals_passkey(self) -> None:
        ctx = _context()
        adapter = _hinted_adapter(ctx)
        await _account(ctx, "alice")
        mallory = authenticator()
        await register(adapter, mallory, uuid4())
        ceremony = await adapter.begin_login("alice")
        options = {**ceremony.options, "allowCredentials": []}
        presented = WebAuthnAssertionCredentials(
            ceremony_id=ceremony.ceremony_id, credential=mallory.get(options)
        )

        assert await _refused_at(adapter.verify_webauthn(presented)) == "credential"

    @pytest.mark.parametrize("hint", ["alice", "nobody"])
    async def test_a_hinted_ceremony_refuses_a_passkey_its_options_did_not_list(
        self, hint: str
    ) -> None:
        ctx = _context()
        adapter = _hinted_adapter(ctx)
        alice = await _account(ctx, "alice")
        await register(adapter, authenticator(), alice)
        ceremony = await adapter.begin_login(hint)
        # Alice's own passkey, registered after the options were issued.
        later = authenticator()
        await register(adapter, later, alice)
        options = {**ceremony.options, "allowCredentials": []}
        presented = WebAuthnAssertionCredentials(
            ceremony_id=ceremony.ceremony_id, credential=later.get(options)
        )

        assert await _refused_at(adapter.verify_webauthn(presented)) == "credential"

    async def test_a_hinted_login_refuses_a_wrong_user_handle(self) -> None:
        ctx = _context()
        adapter = _hinted_adapter(ctx)
        alice = await _account(ctx, "alice")
        device = authenticator()
        await register(adapter, device, alice)
        presented = _with_response(
            await assertion(adapter, device, "alice"), userHandle=_b64(b"\x00" * 32)
        )

        assert await _refused_at(adapter.verify_webauthn(presented)) == "user_handle"


def _without_key_member(attestation: bytes, member: int) -> bytes:
    """*attestation* with one member taken out of its COSE key: a coordinate, say."""

    decoded: Any = cbor.decode(attestation)
    auth: bytes = decoded["authData"]
    # rpIdHash, flags and count (37 bytes), the AAGUID (16), then the id's length and the id.
    start = 55 + int.from_bytes(auth[53:55], "big")
    key: Any = cbor.decode(auth[start:])
    del key[member]
    decoded["authData"] = auth[:start] + cbor_encode(key)

    return cbor_encode(decoded)


_STORED = "not-a-real-hash"
"""What the password accounts below store; no test logs in with a password."""


def _hinted_adapter(ctx: ExecutionContext) -> WebAuthnAdapter:
    return webauthn_adapter(
        ctx,
        config=attrs.evolve(CONFIG, login_hints=True),
        pa_qry=ctx.doc.query(password_account_spec),
    )


async def _account(ctx: ExecutionContext, username: str) -> UUID:
    principal = uuid4()
    await ctx.doc.command(password_account_spec).create(
        CreatePasswordAccountCmd(principal_id=principal, username=username, password_hash=_STORED)
    )

    return principal


async def _allowed(adapter: WebAuthnAdapter, login_name: str) -> list[str]:
    ceremony = await adapter.begin_login(login_name)

    return [item["id"] for item in ceremony.options["allowCredentials"]]


# ....................... #


class TestLifecycle:
    async def test_list_rename_and_revoke(self) -> None:
        sink = _Sink()
        ctx = _context()
        adapter = webauthn_adapter(ctx)
        lifecycle = lifecycle_adapter(ctx, events=AuthnEventEmitter(sink=sink, route="main"))
        principal = uuid4()
        me = AuthnIdentity(principal_id=principal)
        device = authenticator()
        info = await register(adapter, device, principal, label="old")

        await lifecycle.rename(me, info.credential_id, "new")
        assert [i.label for i in await lifecycle.list(me)] == ["new"]
        await lifecycle.rename(me, info.credential_id, None)
        assert [i.label for i in await lifecycle.list(me)] == [None]

        await lifecycle.revoke(me, info.credential_id)
        await lifecycle.revoke(me, info.credential_id)
        assert [i.is_active for i in await lifecycle.list(me)] == [False]
        assert sink.kinds() == [AuthnEventKind.FACTOR_REMOVED]
        assert sink.events[0].details["revoked_by"] == "owner"
        assert await outcome(login(adapter, device)) == "invalid_credentials"

    async def test_a_passkey_revoked_between_pages_shifts_no_other(self) -> None:
        ctx = _context()
        _, _, principal, _ = await _enrolled(ctx)
        qry, cmd = ctx.doc.query(webauthn_credential_spec), ctx.doc.command(webauthn_credential_spec)
        row = await qry.find(filters={"$values": {"principal_id": principal}})
        assert row is not None
        template = row.model_dump(include=set(CreateWebAuthnCredentialCmd.model_fields))
        await cmd.create_many(
            [
                CreateWebAuthnCredentialCmd(**template | {"credential_id": f"extra-{i:03d}"})
                for i in range(250)
            ]
        )
        reads = _RevokesAfterFirstPage(qry, cmd, row)

        active = await principal_credentials(reads, principal, active=True)  # type: ignore[arg-type]

        # The first page held the revoked one; the second must still start at the 201st.
        assert len({r.credential_id for r in active}) == 251
        assert "extra-199" in {r.credential_id for r in active}

    async def test_a_list_holds_every_passkey_past_one_page(self) -> None:
        ctx = _context()
        _, _, principal, _ = await _enrolled(ctx)
        row = await ctx.doc.query(webauthn_credential_spec).find(
            filters={"$values": {"principal_id": principal}}
        )
        assert row is not None
        template = row.model_dump(include=set(CreateWebAuthnCredentialCmd.model_fields))
        # More rows than one page holds, as revoked passkeys left behind pile up.
        await ctx.doc.command(webauthn_credential_spec).create_many(
            [
                CreateWebAuthnCredentialCmd(**template | {"credential_id": _b64(i.to_bytes(16, "big"))})
                for i in range(1, 401)
            ]
        )

        listed = await lifecycle_adapter(ctx).list(AuthnIdentity(principal_id=principal))

        assert len(listed) == 401
        assert len({info.credential_id for info in listed}) == 401

    async def test_another_principals_passkey_is_not_found(self) -> None:
        ctx = _context()
        lifecycle = lifecycle_adapter(ctx)
        info = await register(webauthn_adapter(ctx), authenticator(), uuid4())
        stranger = AuthnIdentity(principal_id=uuid4())

        assert await outcome(lifecycle.revoke(stranger, info.credential_id)) == (
            "webauthn_credential_not_found"
        )
        assert await outcome(lifecycle.rename(stranger, info.credential_id, "x")) == (
            "webauthn_credential_not_found"
        )

    async def test_an_administrator_revokes_any_passkey(self) -> None:
        sink = _Sink()
        ctx = _context()
        lifecycle = lifecycle_adapter(ctx, events=AuthnEventEmitter(sink=sink, route="main"))
        info = await register(webauthn_adapter(ctx), authenticator(), uuid4())

        await lifecycle.revoke_principal(info.credential_id)

        assert sink.events[0].details["revoked_by"] == "admin"
        assert await outcome(lifecycle.revoke_principal("unknown")) == (
            "webauthn_credential_not_found"
        )

    async def test_a_revocation_stale_past_its_retries_propagates(self) -> None:
        ctx = _context()
        _, _, principal, _ = await _enrolled(ctx)
        cmd = _Scripted(
            ctx.doc.command(webauthn_credential_spec), "update", *[_stale()] * (STALE_RETRIES + 1)
        )
        lifecycle = lifecycle_adapter(ctx, cmd=cmd)
        (info,) = await lifecycle.list_principal(principal)

        with pytest.raises(CoreException) as caught:
            await lifecycle.revoke(AuthnIdentity(principal_id=principal), info.credential_id)

        assert caught.value.code == "revision_mismatch"

    async def test_a_revocation_of_a_passkey_removed_meanwhile_is_not_found(self) -> None:
        ctx = _context()
        _, _, principal, _ = await _enrolled(ctx)
        inner = ctx.doc.command(webauthn_credential_spec)
        (info,) = await lifecycle_adapter(ctx).list_principal(principal)
        row = await ctx.doc.query(webauthn_credential_spec).find(
            filters={"$values": {"credential_id": info.credential_id}}
        )
        assert row is not None

        async def removed() -> CoreException:
            await inner.kill(row.id)
            return _stale()

        lifecycle = lifecycle_adapter(ctx, cmd=_Scripted(inner, "update", removed))

        assert await outcome(
            lifecycle.revoke(AuthnIdentity(principal_id=principal), info.credential_id)
        ) == ("webauthn_credential_not_found")

    async def test_a_deactivation_stale_past_its_retries_propagates(self) -> None:
        ctx = _context()
        _, _, principal, _ = await _enrolled(ctx)
        cmd = _Scripted(
            ctx.doc.command(webauthn_credential_spec),
            "update_many",
            *[_stale()] * (STALE_RETRIES + 1),
        )
        helper = AuthnCredentialDeactivationHelper(
            wa_qry=ctx.doc.query(webauthn_credential_spec), wa_cmd=cmd
        )

        with pytest.raises(CoreException) as caught:
            await helper.deactivate_all(principal)

        assert caught.value.code == "revision_mismatch"

    async def test_a_revocation_survives_a_concurrent_login(self) -> None:
        ctx = _context()
        adapter = webauthn_adapter(ctx)
        principal = uuid4()
        device = authenticator()
        info = await register(adapter, device, principal)
        cmd = _Scripted(ctx.doc.command(webauthn_credential_spec), "update", _stale())
        lifecycle = lifecycle_adapter(ctx, cmd=cmd)

        await lifecycle.revoke(AuthnIdentity(principal_id=principal), info.credential_id)

        assert cmd.refused == 1
        assert [i.is_active for i in await lifecycle.list_principal(principal)] == [False]


class _Scripted:
    """A command port whose next calls of one method fail as scripted, then pass through.

    A step is an error, or a coroutine function doing something first and returning the error.
    """

    def __init__(self, inner: Any, method: str, *steps: Any) -> None:
        self.inner = inner
        self.method = method
        self.steps = list(steps)
        self.refused = 0

    def __getattr__(self, name: str) -> Any:
        if name != self.method:
            return getattr(self.inner, name)

        async def call(*args: Any, **kwargs: Any) -> Any:
            if self.steps:
                step = self.steps.pop(0)
                self.refused += 1
                raise step if isinstance(step, CoreException) else await step()

            return await getattr(self.inner, name)(*args, **kwargs)

        return call


class _RevokesAfterFirstPage:
    """Passkey reads that revoke *victim* once the first page is read, as a concurrent revocation
    would."""

    def __init__(self, inner: Any, cmd: Any, victim: Any) -> None:
        self.inner, self.cmd, self.victim, self.pages = inner, cmd, victim, 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def find_many(self, *args: Any, **kwargs: Any) -> Any:
        page = await self.inner.find_many(*args, **kwargs)
        self.pages += 1

        if self.pages == 1:
            await self.cmd.update(
                self.victim.id,
                self.victim.rev,
                UpdateWebAuthnCredentialCmd(is_active=False),
                return_new=False,
            )

        return page
