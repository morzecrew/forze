"""The TOTP adapter over mock documents: replay, sealing, enrolment and lockout."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.authn import AuthnEventKind, AuthnIdentity, login_digest
from forze.application.contracts.counter import CounterSpec
from forze.application.execution import ExecutionContext
from forze.application.integrations.authn import LockoutConfig, LoginLockoutGuard
from forze.base.exceptions import CoreException, exc
from forze.testing import context_from_deps
from forze_identity.authn.adapters.totp import TotpAdapter
from forze_identity.authn.application.specs import password_account_spec, totp_credential_spec
from forze_identity.authn.domain.models.account import CreatePasswordAccountCmd
from forze_identity.authn.domain.models.factors import (
    CreateTotpCredentialCmd,
    UpdateTotpCredentialCmd,
)
from forze_identity.authn.services import TotpConfig
from forze_mock import MockDepsModule
from tests.support.second_factor_conformance import (
    GatedReads,
    challenge_store,
    code_for,
    enrol,
    frozen_clock,
    keyring,
    totp_adapter,
    wrong_code,
)

pytestmark = pytest.mark.unit

# ----------------------- #

_STEP = timedelta(seconds=30)


def _context() -> ExecutionContext:
    return context_from_deps(MockDepsModule()())


def _me(principal: UUID) -> AuthnIdentity:
    return AuthnIdentity(principal_id=principal)


async def _refused(call: object, code: str) -> CoreException:
    with pytest.raises(CoreException) as caught:
        await call  # type: ignore[misc]

    assert caught.value.code == code

    return caught.value


# ....................... #


class TestVerification:
    async def test_a_code_passes_once_and_carries_otp(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await enrol(adapter, principal, clock.instant)
            clock.instant += _STEP
            code = code_for(enrolment, clock.instant)
            assertion = await adapter.verify_totp(principal, code)

            assert assertion.subject == str(principal)
            assert assertion.context is not None
            assert assertion.context.amr == frozenset({"otp"})
            assert assertion.context.auth_time == clock.instant

            await _refused(adapter.verify_totp(principal, code), "invalid_credentials")

    async def test_the_confirming_code_cannot_be_used_again(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await enrol(adapter, principal, clock.instant)

            await _refused(
                adapter.verify_totp(principal, code_for(enrolment, clock.instant)),
                "invalid_credentials",
            )

    async def test_an_earlier_code_in_the_window_is_refused_after_a_later_one(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await enrol(adapter, principal, clock.instant)
            clock.instant += 3 * _STEP
            await adapter.verify_totp(principal, code_for(enrolment, clock.instant + _STEP))

            await _refused(
                adapter.verify_totp(principal, code_for(enrolment, clock.instant)),
                "invalid_credentials",
            )

    @pytest.mark.parametrize(("offset", "passes"), [(-1, True), (1, True), (-2, False), (2, False)])
    async def test_the_default_window_is_one_step(self, offset: int, passes: bool) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await enrol(adapter, principal, clock.instant)
            clock.instant += 5 * _STEP
            code = code_for(enrolment, clock.instant + offset * _STEP)

            if passes:
                await adapter.verify_totp(principal, code)
            else:
                await _refused(adapter.verify_totp(principal, code), "invalid_credentials")

    async def test_a_principal_without_totp_or_with_a_deactivated_one_is_refused(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        await _refused(adapter.verify_totp(principal, "123456"), "invalid_credentials")

        with frozen_clock() as clock:
            enrolment = await enrol(adapter, principal, clock.instant)
            row = await ctx.doc.query(totp_credential_spec).find(
                filters={"$values": {"principal_id": principal}}
            )
            assert row is not None
            await ctx.doc.command(totp_credential_spec).update(
                row.id, row.rev, UpdateTotpCredentialCmd(is_active=False)
            )
            clock.instant += _STEP

            await _refused(
                adapter.verify_totp(principal, code_for(enrolment, clock.instant)),
                "invalid_credentials",
            )


# ....................... #


class TestSealing:
    async def _stored(self, ctx: ExecutionContext, principal: UUID) -> str:
        row = await ctx.doc.query(totp_credential_spec).find(
            filters={"$values": {"principal_id": principal}}
        )
        assert row is not None

        return row.secret

    async def test_the_stored_secret_is_ciphertext_moved_from_the_enrolment(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await adapter.begin_enrolment(_me(principal))
            pending = await challenge_store(ctx).find_live("totp_enrolment", enrolment.enrolment_id)
            assert pending is not None
            await adapter.confirm_enrolment(
                _me(principal), enrolment.enrolment_id, code_for(enrolment, clock.instant)
            )

        stored = await self._stored(ctx, principal)

        assert stored.startswith("sealed:")
        assert stored == pending.payload["secret"]
        assert enrolment.secret not in stored

    async def test_a_secret_sealed_for_another_principal_does_not_open(self) -> None:
        # The associated data names the principal: a row copied across principals fails.
        ctx, victim, attacker = _context(), uuid4(), uuid4()
        cipher = keyring()
        adapter = totp_adapter(ctx, cipher=cipher)

        with frozen_clock() as clock:
            enrolment = await enrol(adapter, victim, clock.instant)
            await enrol(adapter, attacker, clock.instant)
            await _swap_secret(ctx, source=victim, target=attacker)
            clock.instant += _STEP

            await _refused(
                adapter.verify_totp(attacker, code_for(enrolment, clock.instant)),
                "totp_secret_unreadable",
            )

    @pytest.mark.parametrize(
        "error",
        [
            exc.unavailable("revoked", code="core.crypto.key_revoked"),
            exc.unavailable("locked", code="core.crypto.kms_locked"),
            exc.infrastructure("unreachable", code="core.crypto.kms_unreachable"),
        ],
        ids=["revoked", "locked", "unreachable"],
    )
    async def test_a_key_that_cannot_be_reached_propagates_its_error(
        self, error: CoreException
    ) -> None:
        # Only a secret that does not open is unreadable; a key that is out keeps its error.
        ctx, principal = _context(), uuid4()
        cipher = keyring()

        @attrs.define
        class _KeyOut:
            async def encrypt(self, data: bytes, **kwargs: Any) -> bytes:
                return await cipher.encrypt(data, **kwargs)

            async def decrypt(self, blob: bytes, **kwargs: Any) -> bytes:
                raise error

        with frozen_clock() as clock:
            enrolment = await enrol(totp_adapter(ctx, cipher=cipher), principal, clock.instant)
            clock.instant += _STEP
            adapter = totp_adapter(ctx, cipher=_KeyOut())

            caught = await _refused(
                adapter.verify_totp(principal, code_for(enrolment, clock.instant)), error.code
            )

        assert caught.kind is error.kind

    async def test_a_sealed_adapter_refuses_a_plain_row_and_the_reverse(self) -> None:
        ctx, principal = _context(), uuid4()
        plain = totp_adapter(
            ctx,
            cipher=None,
            config=TotpConfig(issuer="F", acknowledge_plaintext=True, acknowledge_no_lockout=True),
        )
        sealed = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await enrol(plain, principal, clock.instant)
            clock.instant += _STEP
            code = code_for(enrolment, clock.instant)

            assert (await self._stored(ctx, principal)).startswith("plain:")
            await _refused(sealed.verify_totp(principal, code), "totp_secret_unreadable")

            other = uuid4()
            enrolment = await enrol(sealed, other, clock.instant)
            clock.instant += _STEP

            await _refused(
                plain.verify_totp(other, code_for(enrolment, clock.instant)),
                "totp_secret_unreadable",
            )

    def test_wiring_without_a_keyring_is_refused_unless_acknowledged(self) -> None:
        ctx = _context()

        with pytest.raises(CoreException) as caught:
            totp_adapter(ctx, cipher=None)

        assert caught.value.code == "totp_keyring_missing"

        totp_adapter(
            ctx,
            cipher=None,
            config=TotpConfig(issuer="F", acknowledge_plaintext=True, acknowledge_no_lockout=True),
        )

    def test_wiring_without_a_lockout_is_refused_unless_acknowledged(self) -> None:
        with pytest.raises(CoreException) as caught:
            totp_adapter(_context(), config=TotpConfig(issuer="F"))

        assert caught.value.code == "totp_lockout_missing"


async def _swap_secret(ctx: ExecutionContext, *, source: UUID, target: UUID) -> None:
    """Give *target*'s credential row *source*'s sealed secret, as a database writer could."""

    qry, cmd = ctx.doc.query(totp_credential_spec), ctx.doc.command(totp_credential_spec)
    src = await qry.find(filters={"$values": {"principal_id": source}})
    dst = await qry.find(filters={"$values": {"principal_id": target}})
    assert src is not None and dst is not None
    await cmd.kill(dst.id)
    await cmd.create(
        CreateTotpCredentialCmd(
            principal_id=target,
            secret=src.secret,
            algorithm=dst.algorithm,
            digits=dst.digits,
            period=dst.period,
            last_step=dst.last_step,
        )
    )


# ....................... #


class TestEnrolment:
    async def test_the_uri_is_labelled_with_the_login(self) -> None:
        ctx, principal = _context(), uuid4()
        await ctx.doc.command(password_account_spec).create(
            CreatePasswordAccountCmd(principal_id=principal, username="ann", password_hash="x")
        )
        adapter = totp_adapter(ctx, pa_qry=ctx.doc.query(password_account_spec))

        enrolment = await adapter.begin_enrolment(_me(principal))

        assert enrolment.uri.startswith("otpauth://totp/Forze:ann?secret=" + enrolment.secret)
        assert enrolment.secret not in repr(enrolment)

    async def test_an_enrolment_expires(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await adapter.begin_enrolment(_me(principal))
            clock.instant += timedelta(minutes=10)

            await _refused(
                adapter.confirm_enrolment(
                    _me(principal), enrolment.enrolment_id, code_for(enrolment, clock.instant)
                ),
                "totp_enrolment_invalid",
            )

    async def test_an_enrolment_confirms_once(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await enrol(adapter, principal, clock.instant)
            clock.instant += _STEP

            await _refused(
                adapter.confirm_enrolment(
                    _me(principal), enrolment.enrolment_id, code_for(enrolment, clock.instant)
                ),
                "totp_enrolment_invalid",
            )

    async def test_another_principals_enrolment_is_refused(self) -> None:
        ctx, owner, other = _context(), uuid4(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await adapter.begin_enrolment(_me(owner))

            await _refused(
                adapter.confirm_enrolment(
                    _me(other), enrolment.enrolment_id, code_for(enrolment, clock.instant)
                ),
                "totp_enrolment_invalid",
            )

    async def test_a_wrong_code_leaves_the_enrolment_open(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await adapter.begin_enrolment(_me(principal))
            wrong = wrong_code(enrolment.secret, clock.instant)

            await _refused(
                adapter.confirm_enrolment(_me(principal), enrolment.enrolment_id, wrong),
                "invalid_credentials",
            )
            await adapter.confirm_enrolment(
                _me(principal), enrolment.enrolment_id, code_for(enrolment, clock.instant)
            )

    async def test_enrolling_again_needs_a_disable_which_deletes_the_row(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            await enrol(adapter, principal, clock.instant)
            await _refused(adapter.begin_enrolment(_me(principal)), "totp_already_enrolled")

            await adapter.disable(_me(principal))

            assert await ctx.doc.query(totp_credential_spec).count() == 0
            await enrol(adapter, principal, clock.instant)
            await adapter.reset(principal)
            assert await ctx.doc.query(totp_credential_spec).count() == 0

    async def test_two_disables_at_once_both_succeed(self) -> None:
        # The loser's delete finds the row gone, which is what it wanted.
        ctx, principal = _context(), uuid4()

        with frozen_clock() as clock:
            await enrol(totp_adapter(ctx), principal, clock.instant)

        gated = totp_adapter(ctx, qry=GatedReads(ctx.doc.query(totp_credential_spec)))
        await asyncio.gather(gated.disable(_me(principal)), gated.disable(_me(principal)))

        assert await ctx.doc.query(totp_credential_spec).count() == 0

    async def test_a_deactivated_leftover_is_replaced_on_enrolment(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            await enrol(adapter, principal, clock.instant)
            row = await ctx.doc.query(totp_credential_spec).find(
                filters={"$values": {"principal_id": principal}}
            )
            assert row is not None
            await ctx.doc.command(totp_credential_spec).update(
                row.id, row.rev, UpdateTotpCredentialCmd(is_active=False)
            )
            await enrol(adapter, principal, clock.instant)

        assert await ctx.doc.query(totp_credential_spec).count() == 1

    async def test_two_pending_enrolments_confirm_only_one(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            first = await adapter.begin_enrolment(_me(principal))
            second = await adapter.begin_enrolment(_me(principal))
            await adapter.confirm_enrolment(
                _me(principal), first.enrolment_id, code_for(first, clock.instant)
            )

            await _refused(
                adapter.confirm_enrolment(
                    _me(principal), second.enrolment_id, code_for(second, clock.instant)
                ),
                "totp_already_enrolled",
            )


# ....................... #


class TestLockout:
    def _adapter(self, ctx: ExecutionContext) -> TotpAdapter:
        return totp_adapter(
            ctx,
            config=TotpConfig(issuer="Forze"),
            lockout=LoginLockoutGuard(
                counter=ctx.counter(CounterSpec(name="authn_lockout")),
                config=LockoutConfig(threshold=3),
            ),
        )

    async def test_wrong_confirmations_lock_the_principal_before_any_check(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = self._adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await adapter.begin_enrolment(_me(principal))
            right = code_for(enrolment, clock.instant)
            wrong = wrong_code(enrolment.secret, clock.instant)

            for _ in range(3):
                await _refused(
                    adapter.confirm_enrolment(_me(principal), enrolment.enrolment_id, wrong),
                    "invalid_credentials",
                )

            error = await _refused(
                adapter.confirm_enrolment(_me(principal), enrolment.enrolment_id, right),
                "login_locked",
            )

        assert error.kind.value == "throttled"

    async def test_the_lockout_is_per_principal(self) -> None:
        ctx, locked, other = _context(), uuid4(), uuid4()
        adapter = self._adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await adapter.begin_enrolment(_me(locked))

            wrong = wrong_code(enrolment.secret, clock.instant)

            for _ in range(3):
                await _refused(
                    adapter.confirm_enrolment(_me(locked), enrolment.enrolment_id, wrong),
                    "invalid_credentials",
                )

            await enrol(adapter, other, clock.instant)

    async def test_password_logins_named_after_a_principal_do_not_lock_it(self) -> None:
        # A login string is not validated, so the principal key must be one no login digests to.
        ctx, principal = _context(), uuid4()
        adapter = self._adapter(ctx)
        assert adapter.lockout is not None

        with frozen_clock() as clock:
            for _ in range(3):
                await adapter.lockout.record_failure(login_digest(f"principal:{principal}"))
                await adapter.lockout.record_failure(login_digest(f"lockout-principal:{principal}"))

            await enrol(adapter, principal, clock.instant)


# ....................... #


class _Commands:
    """The credential commands, with some methods replaced."""

    def __init__(self, inner: Any, **replaced: Any) -> None:
        self._inner = inner
        self._replaced = replaced

    def __getattr__(self, name: str) -> Any:
        return self._replaced.get(name) or getattr(self._inner, name)


class TestStoreFailures:
    async def test_a_malformed_code_is_refused_like_a_wrong_one(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock():
            enrolment = await adapter.begin_enrolment(_me(principal))

            await _refused(
                adapter.confirm_enrolment(_me(principal), enrolment.enrolment_id, "12ab56"),
                "invalid_credentials",
            )

    @pytest.mark.parametrize(
        ("error", "enrolled"),
        [(exc.conflict("duplicate principal"), True), (exc.internal("store down"), False)],
        ids=["conflict", "other"],
    )
    async def test_a_failed_create_after_the_enrolment_is_consumed(
        self, error: CoreException, enrolled: bool
    ) -> None:
        # A conflict is a concurrent confirmation that created the credential first.
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)
        adapter = attrs.evolve(
            adapter, cmd=_Commands(adapter.cmd, create=AsyncMock(side_effect=error))
        )

        with frozen_clock() as clock:
            enrolment = await adapter.begin_enrolment(_me(principal))
            confirm = adapter.confirm_enrolment(
                _me(principal), enrolment.enrolment_id, code_for(enrolment, clock.instant)
            )

            with pytest.raises(CoreException) as failed:
                await confirm

        if enrolled:
            assert failed.value.code == "totp_already_enrolled"
        else:
            assert failed.value is error

    async def test_a_reset_of_a_row_another_call_deleted_succeeds(self) -> None:
        ctx, principal = _context(), uuid4()

        with frozen_clock() as clock:
            await enrol(totp_adapter(ctx), principal, clock.instant)

        adapter = totp_adapter(ctx)
        gone = AsyncMock(side_effect=exc.not_found("Record not found"))
        await attrs.evolve(adapter, cmd=_Commands(adapter.cmd, kill=gone)).reset(principal)

        gone.assert_awaited_once()

    async def test_a_code_check_whose_write_fails_otherwise_propagates(self) -> None:
        ctx, principal = _context(), uuid4()
        adapter = totp_adapter(ctx)

        with frozen_clock() as clock:
            enrolment = await enrol(adapter, principal, clock.instant)
            clock.instant += _STEP
            failing = attrs.evolve(
                adapter,
                cmd=_Commands(adapter.cmd, update=AsyncMock(side_effect=exc.internal("down"))),
            )

            with pytest.raises(CoreException) as failed:
                await failing.verify_totp(principal, code_for(enrolment, clock.instant))

        assert failed.value.code != "invalid_credentials"


class TestEvents:
    async def test_a_confirmation_emits_the_enrolment(self) -> None:
        ctx, principal, events = _context(), uuid4(), AsyncMock()

        with frozen_clock() as clock:
            await enrol(totp_adapter(ctx, events=events), principal, clock.instant)

        events.emit.assert_awaited_once_with(
            AuthnEventKind.FACTOR_ENROLLED, principal_id=principal, details={"factor": "totp"}
        )

    @pytest.mark.parametrize(("by", "revoked_by"), [("disable", "owner"), ("reset", "admin")])
    async def test_a_removal_emits_who_removed_it(self, by: str, revoked_by: str) -> None:
        ctx, principal, events = _context(), uuid4(), AsyncMock()

        with frozen_clock() as clock:
            await enrol(totp_adapter(ctx), principal, clock.instant)

        adapter = totp_adapter(ctx, events=events)
        await (adapter.disable(_me(principal)) if by == "disable" else adapter.reset(principal))
        # Nothing is left to remove the second time, so nothing more is emitted.
        await adapter.reset(principal)

        events.emit.assert_awaited_once_with(
            AuthnEventKind.FACTOR_REMOVED,
            principal_id=principal,
            details={"factor": "totp", "revoked_by": revoked_by},
        )

    async def test_deleting_a_deactivated_leftover_emits_no_removal(self) -> None:
        # Deactivating the principal already took the factor; the row is only a leftover.
        ctx, principal, events = _context(), uuid4(), AsyncMock()

        with frozen_clock() as clock:
            await enrol(totp_adapter(ctx), principal, clock.instant)

        row = await ctx.doc.query(totp_credential_spec).find(
            filters={"$values": {"principal_id": principal}}
        )
        assert row is not None
        await ctx.doc.command(totp_credential_spec).update(
            row.id, row.rev, UpdateTotpCredentialCmd(is_active=False)
        )
        await totp_adapter(ctx, events=events).reset(principal)

        assert await ctx.doc.query(totp_credential_spec).count() == 0
        events.emit.assert_not_awaited()
