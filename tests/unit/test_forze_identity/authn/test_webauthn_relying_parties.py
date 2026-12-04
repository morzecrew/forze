"""Passkeys at several relying parties, over mock documents.

The page's origin picks the relying party a ceremony is for, and the ceremony records it. Every
check of the answer reads that relying party: its origins, never the union of all of them, its
RP id hash, and a passkey stored under it. Handles, counts, lists and decoys are kept per
relying party.
"""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

import attrs
import pytest
import structlog

pytest.importorskip("fido2")

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnIdentity,
    MfaPolicy,
    RecoveryCodeFactor,
    WebAuthnAssertionCredentials,
    WebAuthnRegistrationCredentials,
)
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException
from forze.testing import context_from_deps
from forze_identity.authn.adapters.challenge_store import AuthnChallengeStore
from forze_identity.authn.adapters.knowledge_factor import PasswordAccountKnowledgeFactor
from forze_identity.authn.adapters.reauthentication import ReauthenticationAdapter
from forze_identity.authn.adapters.webauthn import WebAuthnAdapter
from forze_identity.authn.application.specs import (
    challenge_spec,
    password_account_spec,
    webauthn_credential_spec,
)
from forze_identity.authn.domain.models.account import CreatePasswordAccountCmd
from forze_identity.authn.services import (
    ChallengeTokenService,
    PasswordConfig,
    PasswordService,
    WebAuthnConfig,
    WebAuthnRelyingParty,
)
from forze_identity.authn.services.webauthn import b64url, hinted_credential_ids, user_handle
from forze_mock import MockDepsModule, MockState
from forze_mock.adapters.identity import MockReauthenticationPort
from tests.support.second_factor_conformance import (
    CHALLENGE_PEPPER,
    challenge_store,
    first_factor,
    frozen_clock,
    mfa_adapter,
    recovery_adapter,
)
from tests.support.webauthn_conformance import (
    LOCAL,
    ORIGIN,
    TWO_RPS,
    authenticator,
    forged_at,
    login,
    outcome,
    register,
    webauthn_adapter,
)

pytestmark = pytest.mark.unit

# ----------------------- #


def _context() -> ExecutionContext:
    return context_from_deps(MockDepsModule()())


async def _refused_at(call: Any, code: str = "invalid_credentials") -> str:
    """Await *call*, expecting the uniform refusal, and return the step the log names."""

    with structlog.testing.capture_logs() as logs, pytest.raises(CoreException) as caught:
        await call

    assert caught.value.code == code
    (step,) = [entry["step"] for entry in logs if entry["event"].startswith("webauthn.")]

    return step


async def _ceremonies(ctx: ExecutionContext) -> int:
    return await ctx.doc.query(challenge_spec).count()


async def _two(
    ctx: ExecutionContext | None = None, **config: Any
) -> tuple[WebAuthnAdapter, UUID, Any, Any]:
    """An adapter serving :data:`TWO_RPS`, and a principal holding a passkey at each: ``phone``
    at the primary, ``laptop`` at ``localhost``."""

    adapter = webauthn_adapter(ctx or _context(), config=attrs.evolve(TWO_RPS, **config))
    principal = uuid4()
    phone, laptop = authenticator(), authenticator(origin=LOCAL)
    await register(adapter, phone, principal, origin=ORIGIN)
    await register(adapter, laptop, principal, origin=LOCAL)

    return adapter, principal, phone, laptop


def _held(device: Any) -> str:
    return b64url(next(iter(device.credentials)))


# ....................... #


class TestCeremonies:
    async def test_a_registration_is_for_the_relying_party_of_its_origin_and_stores_it(
        self,
    ) -> None:
        ctx = _context()
        adapter = webauthn_adapter(ctx, config=TWO_RPS)
        me = AuthnIdentity(principal_id=uuid4())

        public = await adapter.begin_registration(me, origin=ORIGIN)
        local = await adapter.begin_registration(me, origin=LOCAL)

        # An extra relying party without a name shows the configuration's.
        assert public.options["rp"] == {"id": "example.com", "name": "Example"}
        assert local.options["rp"] == {"id": "localhost", "name": "Example"}

        info = await register(adapter, authenticator(origin=LOCAL), me.principal_id, origin=LOCAL)
        row = await ctx.doc.query(webauthn_credential_spec).find(
            filters={"$values": {"credential_id": info.credential_id}}
        )

        assert info.rp_id == "localhost"
        assert row is not None and row.rp_id == "localhost"

    async def test_an_extra_relying_partys_own_name_is_shown(self) -> None:
        named = WebAuthnRelyingParty(rp_id="localhost", origins={LOCAL}, rp_name="Local")
        adapter = webauthn_adapter(
            _context(), config=attrs.evolve(TWO_RPS, extra_relying_parties=(named,))
        )

        ceremony = await adapter.begin_registration(
            AuthnIdentity(principal_id=uuid4()), origin=LOCAL
        )

        assert ceremony.options["rp"] == {"id": "localhost", "name": "Local"}

    async def test_each_login_lists_and_accepts_only_its_relying_partys_passkeys(self) -> None:
        adapter, principal, phone, laptop = await _two()

        for device, origin, rp_id in ((phone, ORIGIN, "example.com"), (laptop, LOCAL, "localhost")):
            ceremony = await adapter.begin_assertion(principal, binding="b", origin=origin)

            assert ceremony.options["rpId"] == rp_id
            assert [item["id"] for item in ceremony.options["allowCredentials"]] == [_held(device)]
            assert (await login(adapter, device, origin=origin)).subject == str(principal)

        # The phone's passkey is the primary's: on a page at localhost it has nothing to offer.
        phone.origin = LOCAL

        with pytest.raises(LookupError):
            await login(adapter, phone, origin=LOCAL)

    async def test_a_passkey_answering_another_relying_partys_ceremony_is_refused(self) -> None:
        adapter, _, phone, laptop = await _two()

        for device, origin in ((phone, LOCAL), (laptop, ORIGIN)):
            presented = await forged_at(adapter, device, origin)

            assert await _refused_at(adapter.verify_webauthn(presented)) == "relying_party"

    async def test_an_origin_of_another_relying_party_is_refused_where_the_ids_nest(self) -> None:
        # A page at app.example.com may use the RP id example.com, so a browser signs with an
        # example.com passkey there and reports the app's origin. A ceremony begun for
        # example.com takes only example.com's origins.
        config = WebAuthnConfig(
            rp_id="example.com",
            rp_name="Example",
            origins={"https://example.com"},
            extra_relying_parties=(
                WebAuthnRelyingParty(rp_id="app.example.com", origins={"https://app.example.com"}),
            ),
        )
        adapter = webauthn_adapter(_context(), config=config)
        device = authenticator(origin="https://example.com")
        await register(adapter, device, uuid4(), origin="https://example.com")
        ceremony = await adapter.begin_login(None, origin="https://example.com")
        device.origin = "https://app.example.com"
        presented = WebAuthnAssertionCredentials(
            ceremony_id=ceremony.ceremony_id, credential=device.get(ceremony.options)
        )

        assert await _refused_at(adapter.verify_webauthn(presented)) == "origin"

    async def test_another_relying_partys_rp_id_hash_is_refused(self) -> None:
        adapter, _, _, laptop = await _two()
        ceremony = await adapter.begin_login(None, origin=LOCAL)
        laptop.rp_id = "example.com"
        presented = WebAuthnAssertionCredentials(
            ceremony_id=ceremony.ceremony_id, credential=laptop.get(ceremony.options)
        )

        assert await _refused_at(adapter.verify_webauthn(presented)) == "rp_id_hash"

    async def test_a_registration_answered_from_another_relying_party_is_refused(self) -> None:
        adapter = webauthn_adapter(_context(), config=TWO_RPS)
        me = AuthnIdentity(principal_id=uuid4())
        ceremony = await adapter.begin_registration(me, origin=LOCAL)
        # A page at the primary's origin, answering with the primary's RP id.
        options = {**ceremony.options, "rp": {"id": "example.com", "name": "Example"}}
        credentials = WebAuthnRegistrationCredentials(
            ceremony_id=ceremony.ceremony_id, credential=authenticator().create(options)
        )

        refused = adapter.finish_registration(me, credentials)

        assert await _refused_at(refused, "webauthn_registration_failed") == "origin"

    async def test_a_ceremony_begun_before_relying_parties_were_recorded_is_the_primarys(
        self,
    ) -> None:
        ctx = _context()
        adapter, _, phone, laptop = await _two(ctx)

        for device, result in ((phone, "passed"), (laptop, "invalid_credentials")):
            token, _ = await challenge_store(ctx).issue(
                "webauthn_login",
                principal_id=None,
                ttl=TWO_RPS.challenge_ttl,
                payload={"challenge": "AAAA"},
            )
            rp_id = next(iter(device.credentials.values())).rp_id
            presented = WebAuthnAssertionCredentials(
                ceremony_id=token,
                credential=device.get({"challenge": "AAAA", "rpId": rp_id}),
            )

            assert await outcome(adapter.verify_webauthn(presented)) == result

    async def test_a_ceremony_whose_relying_party_left_the_configuration_is_refused(
        self,
    ) -> None:
        ctx = _context()
        adapter, _, _, laptop = await _two(ctx)
        ceremony = await adapter.begin_login(None, origin=LOCAL)
        presented = WebAuthnAssertionCredentials(
            ceremony_id=ceremony.ceremony_id, credential=laptop.get(ceremony.options)
        )
        primary_only = webauthn_adapter(ctx, config=attrs.evolve(TWO_RPS, extra_relying_parties=()))

        assert await _refused_at(primary_only.verify_webauthn(presented)) == "relying_party"


# ....................... #


class TestSelection:
    @pytest.mark.parametrize(
        ("origin", "code"),
        [
            (None, "webauthn_origin_required"),
            ("", "webauthn_origin_required"),
            ("null", "webauthn_origin_required"),
            ("https://elsewhere.example.org", "webauthn_origin_unknown"),
        ],
    )
    async def test_no_origin_or_an_unknown_one_starts_nothing(
        self, origin: str | None, code: str
    ) -> None:
        ctx = _context()
        adapter, principal, _, _ = await _two(ctx)
        me = AuthnIdentity(principal_id=principal)
        before = await _ceremonies(ctx)

        for call in (
            adapter.begin_registration(me, origin=origin),
            adapter.begin_login(None, origin=origin),
            adapter.begin_assertion(principal, binding="b", origin=origin),
        ):
            assert await outcome(call) == code

        assert await _ceremonies(ctx) == before

    async def test_with_one_relying_party_the_origin_is_not_read(self) -> None:
        adapter = webauthn_adapter(_context())
        device, principal = authenticator(), uuid4()

        await register(adapter, device, principal, origin="https://elsewhere.example.org")
        ceremony = await adapter.begin_login(None, origin="null")

        assert ceremony.options["rpId"] == "example.com"
        assert (await login(adapter, device, origin=None)).subject == str(principal)


# ....................... #


class TestPerRelyingParty:
    async def test_the_handle_is_the_first_passkeys_at_that_relying_party(self) -> None:
        ctx = _context()
        adapter = webauthn_adapter(ctx, config=TWO_RPS)
        me = AuthnIdentity(principal_id=uuid4())
        await register(adapter, authenticator(), me.principal_id, origin=ORIGIN)

        local = await adapter.begin_registration(me, origin=LOCAL)

        # No passkey at localhost yet: the handle keyed from its own id, not the primary's.
        assert local.options["user"]["id"] == user_handle(
            CHALLENGE_PEPPER, "localhost", me.principal_id
        )

        rotated = AuthnChallengeStore(
            token_svc=ChallengeTokenService(pepper=b"r" * 32),
            qry=ctx.doc.query(challenge_spec),
            cmd=ctx.doc.command(challenge_spec),
        )
        moved = webauthn_adapter(ctx, config=TWO_RPS, challenges=rotated)
        await register(moved, authenticator(origin=LOCAL), me.principal_id, origin=LOCAL)

        local = await adapter.begin_registration(me, origin=LOCAL)
        public = await adapter.begin_registration(me, origin=ORIGIN)

        # Now the localhost passkey's handle, whatever the pepper has become; the primary keeps
        # its own.
        assert local.options["user"]["id"] == user_handle(b"r" * 32, "localhost", me.principal_id)
        assert public.options["user"]["id"] == user_handle(
            CHALLENGE_PEPPER, "example.com", me.principal_id
        )

    async def test_a_passkey_at_any_relying_party_counts_as_enrolled(self) -> None:
        adapter = webauthn_adapter(_context(), config=TWO_RPS)
        principal = uuid4()
        await register(adapter, authenticator(origin=LOCAL), principal, origin=LOCAL)

        # A multi-factor ticket is issued before any origin is known: a passkey at another name
        # must keep a password alone from enrolling one at this name.
        assert await adapter.enrolled(principal)

    async def test_the_most_passkeys_are_counted_at_each_relying_party(self) -> None:
        adapter = webauthn_adapter(_context(), config=attrs.evolve(TWO_RPS, max_credentials=1))
        me = AuthnIdentity(principal_id=uuid4())
        await register(adapter, authenticator(), me.principal_id, origin=ORIGIN)

        # The start counts the relying party's passkeys alone.
        assert await outcome(adapter.begin_registration(me, origin=ORIGIN)) == (
            "webauthn_registration_failed"
        )

        # Two started at localhost: the store counts it alone too, and lets one in.
        ceremonies = [await adapter.begin_registration(me, origin=LOCAL) for _ in range(2)]
        results = []

        for ceremony in ceremonies:
            credentials = WebAuthnRegistrationCredentials(
                ceremony_id=ceremony.ceremony_id,
                credential=authenticator(origin=LOCAL).create(ceremony.options),
            )
            results.append(await outcome(adapter.finish_registration(me, credentials)))

        assert results == ["passed", "webauthn_registration_failed"]

    async def test_a_hinted_login_lists_the_relying_partys_passkeys_among_its_own_decoys(
        self,
    ) -> None:
        ctx = _context()
        principal = uuid4()
        await ctx.doc.command(password_account_spec).create(
            CreatePasswordAccountCmd(principal_id=principal, username="alice", password_hash="x")
        )
        adapter = webauthn_adapter(
            ctx,
            config=attrs.evolve(TWO_RPS, login_hints=True),
            pa_qry=ctx.doc.query(password_account_spec),
        )
        phone = authenticator()
        await register(adapter, phone, principal, origin=ORIGIN)

        async def allowed(origin: str) -> list[str]:
            ceremony = await adapter.begin_login("alice", origin=origin)

            return [item["id"] for item in ceremony.options["allowCredentials"]]

        public, local = await allowed(ORIGIN), await allowed(LOCAL)

        # The primary's answer is the one it gave before relying parties were told apart.
        assert public == hinted_credential_ids(
            CHALLENGE_PEPPER,
            "alice",
            [_held(phone)],
            count=TWO_RPS.max_credentials,
            lengths=TWO_RPS.decoy_id_lengths,
        )
        assert len(local) == TWO_RPS.max_credentials
        # The answers share no id, so comparing them singles out nothing.
        assert set(public).isdisjoint(local)


# ....................... #


_HASHER = PasswordService(config=PasswordConfig(time_cost=1, memory_cost=8, parallelism=1))


class TestSecondFactors:
    async def test_a_passkey_at_another_relying_party_lists_the_factor_but_starts_nothing(
        self,
    ) -> None:
        ctx = _context()
        adapter = webauthn_adapter(ctx, config=TWO_RPS)
        principal = uuid4()
        phone = authenticator()
        await register(adapter, phone, principal, origin=ORIGIN)
        recovery = recovery_adapter(ctx)
        (code, *_) = await recovery.generate(AuthnIdentity(principal_id=principal))
        mfa = mfa_adapter(
            ctx,
            policy=MfaPolicy(mode="required", factors=frozenset({"webauthn", "recovery_code"})),
            webauthn=adapter,
            recovery_codes=recovery,
        )

        with frozen_clock() as clock:
            pending = await mfa.begin(first_factor(principal, clock.instant), lockout_key="k")

            assert pending is not None and not pending.enrolment_required
            assert pending.factors == ("webauthn", "recovery_code")
            # Never an enrolment at localhost: the principal holds a passkey elsewhere.
            assert await outcome(mfa.challenge(pending.ticket, "webauthn", origin=LOCAL)) == (
                "factor_unavailable"
            )

            started = await mfa.challenge(pending.ticket, "webauthn", origin=ORIGIN)
            assert started.options["rpId"] == "example.com"  # type: ignore[union-attr]

            result = await mfa.verify(pending.ticket, RecoveryCodeFactor(code=code))

        assert result.identity.principal_id == principal

    async def test_an_enrolment_ticket_registers_at_the_challenges_relying_party(self) -> None:
        ctx = _context()
        adapter = webauthn_adapter(ctx, config=TWO_RPS)
        principal = uuid4()
        mfa = mfa_adapter(
            ctx,
            policy=MfaPolicy(mode="required", factors=frozenset({"webauthn"})),
            webauthn=adapter,
        )

        with frozen_clock() as clock:
            pending = await mfa.begin(first_factor(principal, clock.instant), lockout_key="k")

            assert pending is not None and pending.enrolment_required

            ceremony = await mfa.challenge(pending.ticket, "webauthn", origin=LOCAL)
            credentials = WebAuthnRegistrationCredentials(
                ceremony_id=ceremony.ceremony_id,  # type: ignore[union-attr]
                credential=authenticator(origin=LOCAL).create(ceremony.options),  # type: ignore[union-attr]
            )
            result = await mfa.verify(pending.ticket, credentials)

        (stored,) = (
            await ctx.doc.query(webauthn_credential_spec).find_many(
                filters={"$values": {"principal_id": principal}}
            )
        ).hits

        assert result.identity.principal_id == principal
        assert stored.rp_id == "localhost"

    async def test_a_recheck_at_a_relying_party_without_a_passkey_starts_nothing(self) -> None:
        ctx = _context()
        adapter = webauthn_adapter(ctx, config=TWO_RPS)
        principal = uuid4()
        await register(adapter, authenticator(), principal, origin=ORIGIN)
        recheck = ReauthenticationAdapter(
            knowledge=PasswordAccountKnowledgeFactor(
                password_svc=_HASHER, pa_qry=ctx.doc.query(password_account_spec)
            ),
            acknowledge_no_lockout=True,
            webauthn=adapter,
        )
        identity = AuthnIdentity(principal_id=principal, context=AuthnContext(session_id="s"))

        assert await outcome(recheck.begin_reauthentication(identity, origin=LOCAL)) == (
            "factor_unavailable"
        )

        ceremony = await recheck.begin_reauthentication(identity, origin=ORIGIN)
        assert ceremony.options["rpId"] == "example.com"

    async def test_the_mock_recheck_takes_an_origin_and_checks_no_passkey(self) -> None:
        port = MockReauthenticationPort(state=MockState(), acknowledge_no_lockout=True)
        identity = AuthnIdentity(principal_id=uuid4(), context=AuthnContext(session_id="s"))

        assert await outcome(port.begin_reauthentication(identity, origin=LOCAL)) == (
            "factor_unavailable"
        )
