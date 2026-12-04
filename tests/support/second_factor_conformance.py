"""Second-factor scenarios shared by every document store: the mock, Postgres and Mongo.

Each scenario takes a context whose document plane serves the three second-factor specs and
builds the identity adapters over it, so the same assertions run against each backend's
revision checks.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import attrs

from forze.application.contracts.authn import (
    AuthnContext,
    AuthnIdentity,
    AuthnResult,
    MfaPolicy,
    TotpEnrolment,
    TotpFactor,
)
from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.execution import ExecutionContext
from forze.application.integrations.crypto import Keyring
from forze.base.crypto import AesGcmAead
from forze.base.exceptions import CoreException
from forze.base.primitives import FrozenTimeSource, bind_time_source, utcnow
from forze_identity.authn.adapters._utils import purge_expired
from forze_identity.authn.adapters.challenge_store import AuthnChallengeStore
from forze_identity.authn.adapters.mfa import MfaAdapter
from forze_identity.authn.adapters.recovery_codes import RecoveryCodesAdapter
from forze_identity.authn.adapters.totp import TotpAdapter
from forze_identity.authn.application.specs import (
    challenge_spec,
    recovery_code_set_spec,
    totp_credential_spec,
)
from forze_identity.authn.services import (
    ChallengeTokenService,
    RecoveryCodeService,
    TotpConfig,
)
from forze_identity.authn.services.totp import hotp, totp_step
from forze_mock import MockKeyManagement

# ----------------------- #

SECOND_FACTOR_SPECS = (challenge_spec, totp_credential_spec, recovery_code_set_spec)
"""The specs every scenario's context must serve."""

START = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
"""Where each scenario's frozen clock starts: the first second of a time step."""

CHALLENGE_PEPPER = bytes(range(32))
RECOVERY_PEPPER = bytes(range(32, 64))


def keyring() -> Keyring:
    """A real keyring over the mock KMS, so sealing and its associated data are real."""

    return Keyring(
        kms=MockKeyManagement(),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk-totp")),
    )


def challenge_store(ctx: ExecutionContext, *, qry: Any = None) -> AuthnChallengeStore:
    return AuthnChallengeStore(
        token_svc=ChallengeTokenService(pepper=CHALLENGE_PEPPER),
        qry=qry or ctx.doc.query(challenge_spec),
        cmd=ctx.doc.command(challenge_spec),
    )


def totp_adapter(ctx: ExecutionContext, **kwargs: Any) -> TotpAdapter:
    """The TOTP adapter, sealing with a fresh keyring and without a lockout unless given."""

    kwargs.setdefault("config", TotpConfig(issuer="Forze", acknowledge_no_lockout=True))
    kwargs.setdefault("cipher", keyring())
    kwargs.setdefault("qry", ctx.doc.query(totp_credential_spec))

    return TotpAdapter(
        challenges=challenge_store(ctx),
        cmd=ctx.doc.command(totp_credential_spec),
        **kwargs,
    )


def recovery_adapter(ctx: ExecutionContext, **kwargs: Any) -> RecoveryCodesAdapter:
    kwargs.setdefault("qry", ctx.doc.query(recovery_code_set_spec))

    return RecoveryCodesAdapter(
        codes_svc=RecoveryCodeService(pepper=RECOVERY_PEPPER),
        cmd=ctx.doc.command(recovery_code_set_spec),
        **kwargs,
    )


MFA_ROUTE = "main"
"""The route the multi-factor adapters serve unless told otherwise."""


def mfa_adapter(ctx: ExecutionContext, **kwargs: Any) -> MfaAdapter:
    """The multi-factor login over the TOTP and recovery adapters, without a lockout unless
    given; the policy asks for TOTP when the principal holds it."""

    kwargs.setdefault("route", MFA_ROUTE)
    kwargs.setdefault("policy", MfaPolicy(mode="optional", factors=frozenset({"totp", "recovery_code"})))
    kwargs.setdefault("challenges", challenge_store(ctx))
    kwargs.setdefault("totp", totp_adapter(ctx))
    kwargs.setdefault("recovery_codes", recovery_adapter(ctx))
    kwargs.setdefault("acknowledge_no_lockout", kwargs.get("lockout") is None)

    return MfaAdapter(**kwargs)


def first_factor(principal: UUID, at: datetime) -> AuthnResult:
    """A password login's result for *principal*, the password checked at *at*."""

    context = AuthnContext(amr=frozenset({"pwd"}), auth_time=at)

    return AuthnResult(identity=AuthnIdentity(principal_id=principal, context=context))


@contextmanager
def frozen_clock() -> Iterator[FrozenTimeSource]:
    clock = FrozenTimeSource(instant=START)

    with bind_time_source(clock):
        yield clock


def code_for(enrolment: TotpEnrolment, at: datetime, *, digits: int = 6) -> str:
    """The code an authenticator app holding *enrolment*'s secret shows at *at*."""

    key = base64.b32decode(enrolment.secret + "=" * (-len(enrolment.secret) % 8))

    return hotp(key, totp_step(at), digits=digits, algorithm="SHA1")


def wrong_code(secret: str, at: datetime) -> str:
    """A six-digit code *secret* shows at no step within two of *at*: refused at any window."""

    key = base64.b32decode(secret + "=" * (-len(secret) % 8))
    step = totp_step(at)
    near = {hotp(key, step + k, digits=6, algorithm="SHA1") for k in range(-2, 3)}

    return next(code for code in (f"{n:06d}" for n in range(6)) if code not in near)


@attrs.define(slots=True)
class GatedReads:
    """A query port whose first *parties* ``find`` calls wait for each other.

    Two calls released together then both read the row at one revision before either
    writes, which is the race a revision check exists for. Later reads, such as a re-read
    after a stale write, pass straight through.
    """

    inner: Any
    parties: int = 2
    _reads: int = attrs.field(default=0, init=False)
    _barrier: asyncio.Barrier | None = attrs.field(default=None, init=False)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def find(self, *args: Any, **kwargs: Any) -> Any:
        if self._barrier is None:
            self._barrier = asyncio.Barrier(self.parties)

        row = await self.inner.find(*args, **kwargs)
        self._reads += 1

        if self._reads <= self.parties:
            await asyncio.wait_for(self._barrier.wait(), timeout=10)

        return row


async def _outcomes(*calls: Any) -> list[str]:
    """Each call's outcome: ``"passed"``, or the code it was refused with. Anything but a
    ``CoreException`` raises."""

    results = await asyncio.gather(*calls, return_exceptions=True)

    for result in results:
        if isinstance(result, BaseException) and not isinstance(result, CoreException):
            raise result

    return [result.code if isinstance(result, CoreException) else "passed" for result in results]


# ....................... #


async def run_challenge_store_scenario(ctx: ExecutionContext) -> None:
    """Live lookup, single use under concurrency, claims, and the purge."""

    store = challenge_store(ctx)
    principal = uuid4()

    with frozen_clock() as clock:
        token, row = await store.issue(
            "totp_enrolment", principal_id=principal, ttl=timedelta(minutes=10), payload={"a": 1}
        )

        assert row.principal_id == principal and row.payload == {"a": 1} and row.attempts == 0
        assert (await store.find_live("totp_enrolment", token)) == row
        assert await store.find_live("mfa_ticket", token) is None
        assert await store.find_live("totp_enrolment", token[:-2]) is None
        assert await store.find_live("totp_enrolment", "not base64 !") is None

        # A claim returns the row as written; the row read before it is stale for any write.
        claimed = await store.claim_attempt(row, budget=2)

        assert claimed is not None and claimed.attempts == 1 and claimed.rev != row.rev
        assert await store.claim_attempt(row, budget=2) is None
        assert await store.consume(row) is None

        last = await store.claim_attempt(claimed, budget=2)

        assert last is not None and last.attempts == 2
        assert await store.claim_attempt(last, budget=2) is None

        # Of two consumers holding the latest row, exactly one wins.
        assert sorted(await _consumers(store, last)) == [False, True]
        assert await store.find_live("totp_enrolment", token) is None

        # Expiry: live until the instant, gone at it.
        token2, _ = await store.issue("mfa_ticket", principal_id=None, ttl=timedelta(minutes=1))
        clock.instant += timedelta(seconds=59)

        assert await store.find_live("mfa_ticket", token2) is not None

        clock.instant += timedelta(seconds=1)

        assert await store.find_live("mfa_ticket", token2) is None

        # The purge deletes rows past their expiry, a batch at a time, and keeps live ones.
        live, _ = await store.issue(
            "totp_enrolment", principal_id=principal, ttl=timedelta(hours=1)
        )
        clock.instant += timedelta(minutes=11)
        purged = [
            await purge_expired(store.qry, store.cmd, limit=1, before=utcnow()) for _ in range(3)
        ]

        assert purged == [1, 1, 0]
        assert await store.find_live("totp_enrolment", live) is not None


async def _consumers(store: AuthnChallengeStore, row: Any) -> list[bool]:
    results = await asyncio.gather(store.consume(row), store.consume(row))

    return [result is not None for result in results]


# ....................... #


async def enrol(adapter: TotpAdapter, principal: UUID, at: datetime) -> TotpEnrolment:
    """Enrol and confirm TOTP for *principal* with the code at *at*."""

    identity = AuthnIdentity(principal_id=principal)
    enrolment = await adapter.begin_enrolment(identity)
    await adapter.confirm_enrolment(identity, enrolment.enrolment_id, code_for(enrolment, at))

    return enrolment


async def run_totp_concurrency_scenario(ctx: ExecutionContext) -> None:
    """Two verifications of one code, released together, pass exactly once."""

    principal = uuid4()

    with frozen_clock() as clock:
        enrolment = await enrol(totp_adapter(ctx), principal, clock.instant)
        clock.instant += timedelta(seconds=30)
        gated = totp_adapter(ctx, qry=GatedReads(ctx.doc.query(totp_credential_spec)))
        code = code_for(enrolment, clock.instant)

        outcomes = await _outcomes(
            gated.verify_totp(principal, code), gated.verify_totp(principal, code)
        )

    assert sorted(outcomes) == ["invalid_credentials", "passed"]


async def run_recovery_concurrency_scenario(ctx: ExecutionContext) -> None:
    """Two different codes used together both pass; one code used twice passes once."""

    adapter = recovery_adapter(ctx)
    principal = uuid4()
    codes = await adapter.generate(AuthnIdentity(principal_id=principal))
    gated = recovery_adapter(ctx, qry=GatedReads(ctx.doc.query(recovery_code_set_spec)))

    assert await _outcomes(
        gated.consume(principal, codes[0]), gated.consume(principal, codes[1])
    ) == ["passed", "passed"]

    gated = recovery_adapter(ctx, qry=GatedReads(ctx.doc.query(recovery_code_set_spec)))

    assert sorted(
        await _outcomes(gated.consume(principal, codes[2]), gated.consume(principal, codes[2]))
    ) == ["invalid_credentials", "passed"]
    assert await adapter.remaining(AuthnIdentity(principal_id=principal)) == 7


# ....................... #


async def run_mfa_ticket_concurrency_scenario(ctx: ExecutionContext) -> None:
    """Concurrent verifications of one ticket never exceed its attempts, and a ticket that
    completed a login is not accepted again."""

    principal = uuid4()

    with frozen_clock() as clock:
        enrolment = await enrol(totp_adapter(ctx), principal, clock.instant)
        mfa = mfa_adapter(ctx)
        pending = await mfa.begin(first_factor(principal, clock.instant), lockout_key="k")

        if pending is None:
            raise AssertionError("a principal holding TOTP gets a ticket")

        # Three wrong guesses read the ticket at one revision: one claims its attempt, the
        # others lose the claim before any code is checked.
        gated = mfa_adapter(ctx, challenges=challenge_store(ctx, qry=GatedReads(ctx.doc.query(challenge_spec), parties=3)))
        guesses = [gated.verify(pending.ticket, TotpFactor(code=wrong_code(enrolment.secret, clock.instant))) for _ in range(3)]

        assert sorted(await _outcomes(*guesses)) == [
            "invalid_credentials",
            "mfa_ticket_invalid",
            "mfa_ticket_invalid",
        ]

        row = await challenge_store(ctx).find_live("mfa_ticket", pending.ticket)

        assert row is not None and row.attempts == 1

        clock.instant += timedelta(seconds=30)
        code = code_for(enrolment, clock.instant)
        result = await mfa.verify(pending.ticket, TotpFactor(code=code))

        assert result.identity.principal_id == principal
        assert await challenge_store(ctx).find_live("mfa_ticket", pending.ticket) is None

        # Two completions of one fresh ticket, released together: exactly one consumes it.
        clock.instant += timedelta(seconds=30)
        pending = await mfa.begin(first_factor(principal, clock.instant), lockout_key="k")

        if pending is None:
            raise AssertionError("a principal holding TOTP gets a ticket")

        code = code_for(enrolment, clock.instant)
        gated = mfa_adapter(ctx, challenges=challenge_store(ctx, qry=GatedReads(ctx.doc.query(challenge_spec))))

        assert sorted(
            await _outcomes(
                gated.verify(pending.ticket, TotpFactor(code=code)),
                gated.verify(pending.ticket, TotpFactor(code=code)),
            )
        ) == ["mfa_ticket_invalid", "passed"]
