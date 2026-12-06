"""Passkey scenarios shared by every document store: the mock, Postgres and Mongo.

Each scenario takes a context whose document plane serves :data:`WEBAUTHN_SPECS` and builds the
passkey adapters over it, so the same assertions run against each backend's revision checks.
The software authenticator plays the browser.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID, uuid4

import attrs

from forze.application.contracts.authn import (
    AuthnIdentity,
    MfaPolicy,
    VerifiedAssertion,
    WebAuthnAssertionCredentials,
    WebAuthnCredentialInfo,
    WebAuthnRegistrationCredentials,
)
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_identity.authn.adapters.credential_deactivation import (
    AuthnCredentialDeactivationHelper,
)
from forze_identity.authn.adapters.mfa import MfaAdapter
from forze_identity.authn.adapters.webauthn import WebAuthnAdapter
from forze_identity.authn.adapters.webauthn_credentials import (
    WebAuthnCredentialLifecycleAdapter,
    principal_credentials,
)
from forze_identity.authn.application.specs import challenge_spec, webauthn_credential_spec
from forze_identity.authn.domain.models.webauthn import CreateWebAuthnCredentialCmd
from forze_identity.authn.services import WebAuthnConfig, WebAuthnRelyingParty
from forze_identity.authn.testing import SoftwareAuthenticator
from tests.support.second_factor_conformance import (
    MFA_ROUTE,
    GatedReads,
    challenge_store,
    first_factor,
)

# ----------------------- #

WEBAUTHN_SPECS = (challenge_spec, webauthn_credential_spec)
"""The specs every scenario's context must serve."""

ORIGIN = "https://app.example.com"
"""The origin the test relying party allows."""

CONFIG = WebAuthnConfig(rp_id="example.com", rp_name="Example", origins={ORIGIN})
"""The test relying party: UV required, attestation ``none``."""

LOCAL = "http://localhost:8400"
"""The origin of the second relying party in :data:`TWO_RPS`."""

TWO_RPS = attrs.evolve(
    CONFIG,
    extra_relying_parties=(WebAuthnRelyingParty(rp_id="localhost", origins={LOCAL}),),
)
""":data:`CONFIG` as the primary relying party, and ``localhost`` beside it."""


def webauthn_adapter(ctx: ExecutionContext, **kwargs: Any) -> WebAuthnAdapter:
    kwargs.setdefault("config", CONFIG)
    kwargs.setdefault("qry", ctx.doc.query(webauthn_credential_spec))
    kwargs.setdefault("cmd", ctx.doc.command(webauthn_credential_spec))
    kwargs.setdefault("challenges", challenge_store(ctx))

    return WebAuthnAdapter(**kwargs)


def lifecycle_adapter(ctx: ExecutionContext, **kwargs: Any) -> WebAuthnCredentialLifecycleAdapter:
    kwargs.setdefault("cmd", ctx.doc.command(webauthn_credential_spec))

    return WebAuthnCredentialLifecycleAdapter(
        qry=ctx.doc.query(webauthn_credential_spec),
        **kwargs,
    )


def authenticator(**kwargs: Any) -> SoftwareAuthenticator:
    kwargs.setdefault("origin", ORIGIN)

    return SoftwareAuthenticator(**kwargs)


async def register(
    adapter: WebAuthnAdapter,
    device: SoftwareAuthenticator,
    principal: UUID,
    *,
    label: str | None = None,
    origin: str | None = None,
) -> WebAuthnCredentialInfo:
    """Register a passkey on *device* for *principal*, at the relying party *origin* picks."""

    identity = AuthnIdentity(principal_id=principal)
    ceremony = await adapter.begin_registration(identity, label=label, origin=origin)

    return await adapter.finish_registration(
        identity,
        WebAuthnRegistrationCredentials(
            ceremony_id=ceremony.ceremony_id,
            credential=device.create(ceremony.options),
        ),
    )


async def assertion(
    adapter: WebAuthnAdapter,
    device: SoftwareAuthenticator,
    hint: str | None = None,
    *,
    origin: str | None = None,
) -> WebAuthnAssertionCredentials:
    """Begin a login and answer it on *device*, without verifying the answer."""

    ceremony = await adapter.begin_login(hint, origin=origin)

    return WebAuthnAssertionCredentials(
        ceremony_id=ceremony.ceremony_id,
        credential=device.get(ceremony.options),
    )


async def login(
    adapter: WebAuthnAdapter,
    device: SoftwareAuthenticator,
    hint: str | None = None,
    *,
    origin: str | None = None,
) -> VerifiedAssertion:
    return await adapter.verify_webauthn(await assertion(adapter, device, hint, origin=origin))


async def forged_at(
    adapter: WebAuthnAdapter,
    device: SoftwareAuthenticator,
    origin: str,
) -> WebAuthnAssertionCredentials:
    """A login begun at the relying party *origin* picks, answered by *device*'s passkey of
    another one, as a client that is not a browser writes it: the client data names *origin*
    and the authenticator data hashes that relying party's id, so only the passkey's own
    relying party tells the two apart."""

    ceremony = await adapter.begin_login(None, origin=origin)
    rp_id = ceremony.options["rpId"]
    held = next(iter(device.credentials.values())).rp_id
    device.rp_id, device.client_data = rp_id, {"origin": origin}

    try:
        credential = device.get({**ceremony.options, "rpId": held})

    finally:
        device.rp_id, device.client_data = None, {}

    return WebAuthnAssertionCredentials(ceremony_id=ceremony.ceremony_id, credential=credential)


async def outcome(call: Any) -> str:
    """``"passed"``, or the code the call was refused with."""

    try:
        await call

    except CoreException as error:
        return str(error.code)

    return "passed"


# ....................... #


async def run_passkey_scenario(ctx: ExecutionContext) -> None:
    """Two passkeys, a login with each, a duplicate refused, the counter stored, a revocation, and
    the deactivation cascade."""

    adapter, lifecycle = webauthn_adapter(ctx), lifecycle_adapter(ctx)
    principal, other = uuid4(), uuid4()
    phone, key = authenticator(), authenticator(credential_id_length=32)

    first = await register(adapter, phone, principal, label="phone")
    second = await register(adapter, key, principal)

    for device in (phone, key):
        verified = await login(adapter, device)
        assert verified.subject == str(principal)

    # A credential id is registered once, for anyone.
    copy = authenticator(credential_id=next(iter(phone.credentials)))
    assert await outcome(register(adapter, copy, other)) == "webauthn_registration_failed"
    # A fresh device: one holding the id would refuse the options' exclusion, as a browser does.
    copy = authenticator(credential_id=next(iter(phone.credentials)))
    assert await outcome(register(adapter, copy, principal)) == "webauthn_registration_failed"

    listed = {info.credential_id: info for info in await lifecycle.list_principal(principal)}
    assert set(listed) == {first.credential_id, second.credential_id}
    assert listed[first.credential_id].label == "phone"
    # The algorithm each passkey was registered with is reported from the stored row.
    assert {info.alg for info in listed.values()} == {-7}
    assert listed[first.credential_id].last_used_at is not None

    stored = await ctx.doc.query(webauthn_credential_spec).find(
        filters={"$values": {"credential_id": first.credential_id}}
    )
    assert stored is not None and stored.sign_count == 1

    await lifecycle.revoke(AuthnIdentity(principal_id=principal), first.credential_id)
    assert await outcome(login(adapter, phone)) == "invalid_credentials"
    assert await outcome(login(adapter, key)) == "passed"

    await AuthnCredentialDeactivationHelper(
        wa_qry=ctx.doc.query(webauthn_credential_spec),
        wa_cmd=ctx.doc.command(webauthn_credential_spec),
    ).deactivate_all(principal)
    assert await outcome(login(adapter, key)) == "invalid_credentials"
    assert not any(info.is_active for info in await lifecycle.list_principal(principal))


async def run_concurrent_login_scenario(ctx: ExecutionContext) -> None:
    """Two logins of one passkey at once never leave a lower counter behind; zero counters, as
    synced passkeys keep, both pass."""

    adapter = webauthn_adapter(ctx)
    principal = uuid4()
    device = authenticator()
    await register(adapter, device, principal)

    # Both orders, since which login writes first is the scheduler's choice.
    for late_first in (True, False):
        early, late = await assertion(adapter, device), await assertion(adapter, device)
        pair = (late, early) if late_first else (early, late)
        gated = webauthn_adapter(ctx, qry=GatedReads(ctx.doc.query(webauthn_credential_spec)))
        outcomes = await asyncio.gather(*(outcome(gated.verify_webauthn(p)) for p in pair))

        assert "passed" in outcomes
        stored = await ctx.doc.query(webauthn_credential_spec).find(
            filters={"$values": {"principal_id": principal}}
        )
        assert stored is not None
        assert stored.sign_count == next(iter(device.credentials.values())).sign_count

    synced = authenticator(counter="zero", backup_eligible=True, backup_state=True)
    principal = uuid4()
    await register(adapter, synced, principal)
    first, second = await assertion(adapter, synced), await assertion(adapter, synced)
    gated = webauthn_adapter(ctx, qry=GatedReads(ctx.doc.query(webauthn_credential_spec)))

    assert await asyncio.gather(
        outcome(gated.verify_webauthn(first)), outcome(gated.verify_webauthn(second))
    ) == ["passed", "passed"]


async def run_concurrent_duplicate_scenario(ctx: ExecutionContext) -> None:
    """Two registrations of one credential id at once, for two principals: the unique index lets
    one through. Only a store that keeps the index can pass it."""

    adapter = webauthn_adapter(ctx, qry=GatedReads(ctx.doc.query(webauthn_credential_spec)))
    shared_id = b"\x07" * 16
    calls = [register(adapter, authenticator(credential_id=shared_id), uuid4()) for _ in range(2)]

    assert sorted(await asyncio.gather(*(outcome(call) for call in calls))) == [
        "passed",
        "webauthn_registration_failed",
    ]


async def run_paging_scenario(ctx: ExecutionContext) -> None:
    """A principal holding more passkeys than one page reads lists every one, oldest first."""

    adapter, lifecycle = webauthn_adapter(ctx), lifecycle_adapter(ctx)
    principal = uuid4()
    first = await register(adapter, authenticator(), principal)
    row = await ctx.doc.query(webauthn_credential_spec).find(
        filters={"$values": {"credential_id": first.credential_id}}
    )
    assert row is not None
    template = row.model_dump(include=set(CreateWebAuthnCredentialCmd.model_fields))
    await ctx.doc.command(webauthn_credential_spec).create_many(
        [
            CreateWebAuthnCredentialCmd(**template | {"credential_id": f"extra-{i:03d}"})
            for i in range(250)
        ]
    )

    listed = await lifecycle.list_principal(principal)

    assert len(listed) == 251 and len({info.credential_id for info in listed}) == 251
    assert listed[0].credential_id == first.credential_id


async def run_bound_assertion_scenario(ctx: ExecutionContext) -> None:
    """A passkey check after a first factor: bound to what began it and answered once, listing
    the principal's active passkeys alone, and with none to list, never begun."""

    adapter, lifecycle = webauthn_adapter(ctx), lifecycle_adapter(ctx)
    principal = uuid4()
    phone = authenticator()
    first = await register(adapter, phone, principal)
    await register(adapter, authenticator(), uuid4())

    assert await adapter.enrolled(principal)

    async def answer(binding: str) -> WebAuthnAssertionCredentials:
        ceremony = await adapter.begin_assertion(principal, binding=binding)
        assert [item["id"] for item in ceremony.options["allowCredentials"]] == [
            first.credential_id
        ]

        return WebAuthnAssertionCredentials(
            ceremony_id=ceremony.ceremony_id, credential=phone.get(ceremony.options)
        )

    presented = await answer("mfa:one")
    wrong = adapter.verify_assertion(principal, presented, binding="mfa:two")
    assert await outcome(wrong) == "invalid_credentials"
    again = adapter.verify_assertion(principal, presented, binding="mfa:one")
    assert await outcome(again) == "invalid_credentials"

    verified = await adapter.verify_assertion(principal, await answer("mfa:one"), binding="mfa:one")
    assert verified.context is not None and verified.context.amr == frozenset({"hwk", "mfa"})

    await lifecycle.revoke(AuthnIdentity(principal_id=principal), first.credential_id)
    assert not await adapter.enrolled(principal)
    assert await outcome(adapter.begin_assertion(principal, binding="b")) == "factor_unavailable"


@attrs.define(slots=True)
class _HeldFirstFind:
    """A query port whose first ``find`` waits for :attr:`release` once it set :attr:`reached`."""

    inner: Any
    reached: asyncio.Event = attrs.field(factory=asyncio.Event)
    release: asyncio.Event = attrs.field(factory=asyncio.Event)
    _held: bool = attrs.field(default=False, init=False)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def find(self, *args: Any, **kwargs: Any) -> Any:
        if not self._held:
            self._held = True
            self.reached.set()
            await asyncio.wait_for(self.release.wait(), timeout=10)

        return await self.inner.find(*args, **kwargs)


async def run_enrolment_race_scenario(ctx: ExecutionContext) -> None:
    """Two verifications of one enrolment ticket, each with a registration of its own, store one
    passkey: the one whose verification completes the login."""

    principal = uuid4()
    held = _HeldFirstFind(ctx.doc.query(webauthn_credential_spec))
    mfa = MfaAdapter(
        route=MFA_ROUTE,
        policy=MfaPolicy(mode="required", factors=frozenset({"webauthn"})),
        challenges=challenge_store(ctx),
        webauthn=webauthn_adapter(ctx, qry=held),
        acknowledge_no_lockout=True,
    )
    pending = await mfa.begin(first_factor(principal, utcnow()), lockout_key="k")

    if pending is None or not pending.enrolment_required:
        raise AssertionError("a principal holding no factor gets an enrolment ticket")

    answers: list[WebAuthnRegistrationCredentials] = []

    for _ in range(2):
        ceremony = await mfa.challenge(pending.ticket, "webauthn")
        options = ceremony.options  # type: ignore[union-attr]
        answers.append(
            WebAuthnRegistrationCredentials(
                ceremony_id=ceremony.ceremony_id,  # type: ignore[union-attr]
                credential=authenticator().create(options),
            )
        )

    # The first passes every check and is held before its passkey's id is looked up; the second
    # claims an attempt after the first's and runs to the end.
    first = asyncio.create_task(outcome(mfa.verify(pending.ticket, answers[0])))
    await asyncio.wait_for(held.reached.wait(), timeout=10)
    second = await outcome(mfa.verify(pending.ticket, answers[1]))
    held.release.set()

    assert sorted([await first, second]) == ["mfa_ticket_invalid", "passed"]
    active = await principal_credentials(
        ctx.doc.query(webauthn_credential_spec), principal, active=True
    )
    assert len(active) == 1


async def run_refused_enrolment_registration_scenario(ctx: ExecutionContext, tx_route: str) -> None:
    """A registration on an enrolment ticket refused inside its transaction keeps its ceremony,
    so the right answer to it still completes the login; without one, the refusal spends it."""

    mfa = MfaAdapter(
        route=MFA_ROUTE,
        policy=MfaPolicy(mode="required", factors=frozenset({"webauthn"})),
        challenges=challenge_store(ctx),
        webauthn=webauthn_adapter(ctx),
        acknowledge_no_lockout=True,
    )

    def scope() -> Any:
        return ctx.tx_ctx.scope(tx_route)

    for registration_tx, after in ((scope, "passed"), (None, "invalid_credentials")):
        pending = await mfa.begin(first_factor(uuid4(), utcnow()), lockout_key="k")

        if pending is None or not pending.enrolment_required:
            raise AssertionError("a principal holding no factor gets an enrolment ticket")

        kept = await mfa.challenge(pending.ticket, "webauthn")
        other = await mfa.challenge(pending.ticket, "webauthn")
        device = authenticator()

        def answer(options: Any) -> WebAuthnRegistrationCredentials:
            return WebAuthnRegistrationCredentials(
                ceremony_id=kept.ceremony_id,  # type: ignore[union-attr]  # noqa: B023
                credential=device.create(options),  # noqa: B023
            )

        # The answer to another ceremony's challenge is refused, as a wrong factor.
        wrong = answer(other.options)  # type: ignore[union-attr]
        refused = mfa.verify(pending.ticket, wrong, registration_tx=registration_tx)
        assert await outcome(refused) == "invalid_credentials"

        right = answer(kept.options)  # type: ignore[union-attr]
        assert await outcome(mfa.verify(pending.ticket, right, registration_tx=registration_tx)) == after


async def run_relying_party_scenario(
    ctx: ExecutionContext,
    forget_rp_id: Callable[[str], Awaitable[None]],
) -> None:
    """Each passkey stores the relying party it was registered at and reads it back. A row the
    store holds without one, as *forget_rp_id* leaves a passkey registered before relying
    parties were recorded, reads as the primary's: it logs in there, is listed there, and is
    refused at another."""

    adapter = webauthn_adapter(ctx, config=TWO_RPS)
    lifecycle = lifecycle_adapter(ctx, primary_rp_id=TWO_RPS.rp_id)
    qry = ctx.doc.query(webauthn_credential_spec)
    principal = uuid4()
    phone, laptop = authenticator(), authenticator(origin=LOCAL)

    public = await register(adapter, phone, principal, origin=ORIGIN)
    local = await register(adapter, laptop, principal, origin=LOCAL)

    async def stored(credential_id: str) -> str | None:
        row = await qry.find(filters={"$values": {"credential_id": credential_id}})
        assert row is not None

        return row.rp_id

    async def listed() -> dict[str, str | None]:
        return {
            info.credential_id: info.rp_id for info in await lifecycle.list_principal(principal)
        }

    assert (await stored(public.credential_id), await stored(local.credential_id)) == (
        "example.com",
        "localhost",
    )
    assert (public.rp_id, local.rp_id) == ("example.com", "localhost")

    await forget_rp_id(public.credential_id)

    assert await stored(public.credential_id) is None
    assert await listed() == {public.credential_id: "example.com", local.credential_id: "localhost"}
    assert (await login(adapter, phone, origin=ORIGIN)).subject == str(principal)
    assert await outcome(adapter.verify_webauthn(await forged_at(adapter, phone, LOCAL))) == (
        "invalid_credentials"
    )
    assert (await login(adapter, laptop, origin=LOCAL)).subject == str(principal)
