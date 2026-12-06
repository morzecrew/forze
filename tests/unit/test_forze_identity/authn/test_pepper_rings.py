"""Versioned peppers: what earlier releases stored keeps being found and verifying.

A bare ``bytes`` pepper digests exactly as earlier releases did, pinned against vectors captured
from the release before peppers were named. A named pepper writes ``<id>:<hex>``. Every lookup by
digest tries each configured pepper, active first, so a row stored under the unnamed pepper, a
previous one or the active one is found through the adapter that owns it, and a row stored under a
pepper no longer configured is not.
"""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import attrs
import pytest

from forze.application.contracts.authn import (
    ApiKeyCredentials,
    AuthnContext,
    AuthnIdentity,
    PasswordCredentials,
    RefreshTokenCredentials,
)
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import utcnow
from forze_identity.authn import (
    AuthnKernelConfig,
    Pepper,
    PepperRing,
    RevocationStates,
    StateMacKeys,
    build_authn_shared_services,
)
from forze_identity.authn.adapters.api_key_lifecycle import ApiKeyLifecycleAdapter
from forze_identity.authn.adapters.challenge_store import AuthnChallengeStore
from forze_identity.authn.adapters.password_provisioning import (
    INVALID_INVITE_TOKEN_MSG,
    PasswordAccountProvisioningAdapter,
)
from forze_identity.authn.adapters.password_reset import (
    INVALID_RESET_TOKEN_MSG,
    PasswordResetAdapter,
)
from forze_identity.authn.adapters.recovery_codes import RecoveryCodesAdapter
from forze_identity.authn.adapters.token_lifecycle import TokenLifecycleAdapter
from forze_identity.authn.application.specs import (
    api_key_account_spec,
    challenge_spec,
    password_account_spec,
    password_invite_spec,
    password_reset_spec,
    recovery_code_set_spec,
    session_spec,
)
from forze_identity.authn.domain.models.account import (
    ApiKeyAccount,
    CreateApiKeyAccountCmd,
    ReadApiKeyAccount,
    ReadPasswordAccount,
)
from forze_identity.authn.domain.models.factors import (
    AuthnChallenge,
    CreateAuthnChallengeCmd,
    CreateRecoveryCodeSetCmd,
    ReadAuthnChallenge,
    ReadRecoveryCodeSet,
    RecoveryCodeEntry,
    RecoveryCodeSet,
)
from forze_identity.authn.domain.models.invite import (
    CreatePasswordInviteCmd,
    PasswordInvite,
    ReadPasswordInvite,
)
from forze_identity.authn.domain.models.reset import (
    CreatePasswordResetCmd,
    PasswordReset,
    ReadPasswordReset,
)
from forze_identity.authn.domain.models.session import CreateSessionCmd, ReadSession, Session
from forze_identity.authn.services import (
    AccessTokenConfig,
    AccessTokenService,
    ApiKeyRevocation,
    ApiKeyService,
    ChallengeTokenService,
    Hs256Signer,
    InviteTokenService,
    RecoveryCodeService,
    RefreshTokenService,
    ResetTokenService,
)
from forze_identity.authn.services import _hmac_token as hmac_token_module
from forze_identity.authn.verifiers.hmac_api_key import HmacApiKeyVerifier
from forze_mock import MockState
from forze_mock.adapters.document import MockDocumentAdapter
from forze_mock.adapters.revocation import MockRevocationStates

pytestmark = pytest.mark.unit

# ----------------------- #

LEGACY = bytes(range(32, 64))
"""The pepper the vectors below were captured under, configured as a bare ``bytes``."""

MIDDLE = bytes(range(64, 96))
NEW = bytes(range(96, 128))
GONE = bytes(range(128, 160))

TOKEN = "q8Tn3V2r0mN4wJ7xK1sB9cE6hL5pZaYdFgHiUoXv_-w"
CONTEXT_TOKEN = f"{TOKEN}.eyJhbXIiOlsicHdkIl0sImF0IjoxNzAwMDAwMDAwfQ"
API_KEY = "sk-live-key"
CODE = "abcde-fghjk"

# Captured under LEGACY from the release before peppers were named (d8f9e48a6). These are
# digests already stored in deployments: changing one orphans every credential of its kind.
TOKEN_DIGEST = "8041dea9c10b37e9aa49946596630db03caca00be00cd410223d2c4dbb12f310"
BOUND_NO_AUDIENCE = "b5be04dded24a07bda857b8fda69cbf4fdb70aad583eb2479fa85046c6fe0ed5"
BOUND_API = "138f04c031632f3a6f51b3100c6a697ab372221021d7067aba34c643c29c1159"
CONTEXT_DIGEST = "72e4e59339ed048596db5c4d377b04c3cc9cd492f73779de227f1ddae8ca6366"
CONTEXT_BOUND_API = "9f63969c70019f11f7231a49cc6cfa1672cc181d20d2b6b79c51fcd30bec0264"
API_KEY_DIGEST = "9ae786083001f8da551d91e2aab73a144e65a254f9cb9ca9fc27e80eaa788be9"
CODE_DIGEST = "4720e86d2c95dd93eb99da8367f9da72ad93f8d6327bc9bbed8037089dc9b213"
HANDLE = "fyPaexBnInl7guZUWmPXrLukemNtolBNptKGf-BA468"
"""The user handle of principal ``UUID(int=7)`` at ``example.com``."""
DECOYS_SHA256 = "40594ce8f9161f2918ae007053342fd037169a4414efbfc01054b35e25dd5e51"
"""SHA-256 of ``|``-joined decoys a hinted login for ``alice``, who has no passkey, lists."""


def _rotating() -> PepperRing:
    """Mid-rotation: a new named pepper writes; a named previous one and the legacy one read."""

    return PepperRing(
        active=Pepper(secret=NEW, id="p2"),
        previous=(Pepper(secret=MIDDLE, id="p1"), Pepper(secret=LEGACY)),
    )


def _retired() -> PepperRing:
    """The rotation finished: the legacy pepper is dropped."""

    return PepperRing(active=Pepper(secret=NEW, id="p2"), previous=(Pepper(secret=MIDDLE, id="p1"),))


def _store(spec: Any, read: type, domain: type) -> MockDocumentAdapter[Any, Any, Any, Any]:
    return MockDocumentAdapter(
        spec=spec, state=MockState(), namespace=spec.name, read_model=read, domain_model=domain
    )


def _eligible() -> MagicMock:
    eligibility = MagicMock()
    eligibility.require_authentication_allowed = AsyncMock()

    return eligibility


def _each_pepper(ring: PepperRing) -> list[PepperRing]:
    """One single-pepper ring per member of *ring*: a service writing under that one pepper."""

    return [PepperRing(active=pepper) for pepper in ring.peppers]


# ....................... #


def test_a_bare_pepper_digests_as_earlier_releases_did() -> None:
    refresh = RefreshTokenService(pepper=LEGACY)

    assert refresh.calculate_token_digest(TOKEN) == TOKEN_DIGEST
    assert refresh.calculate_bound_token_digest(TOKEN, None) == BOUND_NO_AUDIENCE
    assert refresh.calculate_bound_token_digest(TOKEN, "api") == BOUND_API
    assert refresh.calculate_token_digest(CONTEXT_TOKEN) == CONTEXT_DIGEST
    assert refresh.calculate_bound_token_digest(CONTEXT_TOKEN, "api") == CONTEXT_BOUND_API
    assert refresh.candidate_session_digests(TOKEN, "api") == (BOUND_API, TOKEN_DIGEST)

    for cls in (ChallengeTokenService, InviteTokenService, ResetTokenService):
        service = cls(pepper=LEGACY)

        assert service.calculate_token_digest(TOKEN) == TOKEN_DIGEST
        assert service.candidate_digests(TOKEN) == (TOKEN_DIGEST,)
        assert service.verify_token(TOKEN, TOKEN_DIGEST)

    keys = ApiKeyService(pepper=LEGACY)

    assert keys.calculate_key_digest(API_KEY) == API_KEY_DIGEST
    assert keys.candidate_digests(API_KEY) == (API_KEY_DIGEST,)
    assert keys.verify_key(API_KEY, API_KEY_DIGEST)

    codes = RecoveryCodeService(pepper=LEGACY)

    assert codes.digest(CODE) == CODE_DIGEST
    assert codes.verify(CODE, CODE_DIGEST)


def test_the_kernel_turns_a_bare_pepper_into_services_that_digest_as_before() -> None:
    shared = build_authn_shared_services(
        AuthnKernelConfig(
            refresh_token_pepper=LEGACY,
            invite_token_pepper=LEGACY,
            reset_token_pepper=LEGACY,
            api_key_pepper=LEGACY,
            challenge_token_pepper=LEGACY,
            recovery_code_pepper=LEGACY,
        )
    )

    assert shared.refresh_svc is not None and shared.invite_svc is not None
    assert shared.reset_svc is not None and shared.challenge_svc is not None
    assert shared.api_key_svc is not None and shared.recovery_code_svc is not None
    assert shared.refresh_svc.calculate_bound_token_digest(TOKEN, "api") == BOUND_API

    for service in (shared.invite_svc, shared.reset_svc, shared.challenge_svc):
        assert service.calculate_token_digest(TOKEN) == TOKEN_DIGEST

    assert shared.api_key_svc.calculate_key_digest(API_KEY) == API_KEY_DIGEST
    assert shared.recovery_code_svc.digest(CODE) == CODE_DIGEST


def test_a_named_pepper_writes_its_id_before_the_digest_its_secret_makes() -> None:
    # Named, the legacy secret: the hex after the tag is the legacy digest, so the derived keys
    # are made from the raw secret and the tag is put on the stored value alone.
    named = PepperRing(active=Pepper(secret=LEGACY, id="p1"))

    assert RefreshTokenService(pepper=named).calculate_bound_token_digest(TOKEN, "api") == (
        f"p1:{BOUND_API}"
    )
    assert RefreshTokenService(pepper=named).calculate_bound_token_digest(
        CONTEXT_TOKEN, "api"
    ) == (f"p1:{CONTEXT_BOUND_API}")
    assert ResetTokenService(pepper=named).calculate_token_digest(TOKEN) == f"p1:{TOKEN_DIGEST}"
    assert ApiKeyService(pepper=named).calculate_key_digest(API_KEY) == f"p1:{API_KEY_DIGEST}"
    assert RecoveryCodeService(pepper=named).digest(CODE) == f"p1:{CODE_DIGEST}"


def test_candidates_come_one_per_pepper_active_first() -> None:
    ring = _rotating()
    expected = tuple(
        ResetTokenService(pepper=single).calculate_token_digest(TOKEN)
        for single in _each_pepper(ring)
    )

    assert ResetTokenService(pepper=ring).candidate_digests(TOKEN) == expected
    assert expected[0].startswith("p2:") and expected[1].startswith("p1:")
    assert expected[2] == TOKEN_DIGEST

    # Sessions: the bound digest under each pepper, and the unbound one of a session stored
    # before digests bound the audience, which only the unnamed pepper ever wrote.
    sessions = RefreshTokenService(pepper=ring).candidate_session_digests(TOKEN, "api")
    bound = [
        RefreshTokenService(pepper=single).calculate_bound_token_digest(TOKEN, "api")
        for single in _each_pepper(ring)
    ]

    assert sessions == (*bound, TOKEN_DIGEST)
    assert sessions[2] == BOUND_API


def test_a_staged_ring_writes_as_before_and_reads_the_pepper_to_come() -> None:
    # On a fleet the new pepper is read everywhere before any process writes with it.
    staged = ResetTokenService(
        pepper=PepperRing(active=Pepper(secret=LEGACY), previous=(Pepper(secret=NEW, id="p2"),))
    )
    switched = ResetTokenService(
        pepper=PepperRing(active=Pepper(secret=NEW, id="p2"), previous=(Pepper(secret=LEGACY),))
    )
    written = switched.calculate_token_digest(TOKEN)

    assert staged.calculate_token_digest(TOKEN) == TOKEN_DIGEST
    assert written in staged.candidate_digests(TOKEN)
    assert staged.verify_token(TOKEN, written)


# ....................... #
# Comparison: the stored digest's tag picks the pepper.


def _verifiers(ring: PepperRing) -> list[Callable[[str], bool]]:
    return [
        lambda digest: ResetTokenService(pepper=ring).verify_token(TOKEN, digest),
        lambda digest: ApiKeyService(pepper=ring).verify_key(TOKEN, digest),
        lambda digest: RecoveryCodeService(pepper=ring).verify(CODE, digest),
    ]


def _digests(ring: PepperRing) -> list[str]:
    return [
        ResetTokenService(pepper=ring).calculate_token_digest(TOKEN),
        ApiKeyService(pepper=ring).calculate_key_digest(TOKEN),
        RecoveryCodeService(pepper=ring).digest(CODE) or "",
    ]


def test_a_digest_verifies_under_the_pepper_its_tag_names() -> None:
    ring = _rotating()

    for single in _each_pepper(ring):
        for verify, digest in zip(_verifiers(ring), _digests(single), strict=True):
            assert verify(digest)


def test_an_unknown_tag_or_a_bare_digest_without_an_unnamed_pepper_fails() -> None:
    named_only = _retired()
    legacy = _digests(PepperRing(active=Pepper(secret=LEGACY)))
    unknown = _digests(PepperRing(active=Pepper(secret=GONE, id="p9")))

    for verify, bare, foreign in zip(_verifiers(named_only), legacy, unknown, strict=True):
        assert not verify(bare)
        assert not verify(foreign)

    # The same secret under an id the ring does not carry is no match either.
    renamed = _digests(PepperRing(active=Pepper(secret=MIDDLE, id="p3")))

    for verify, digest in zip(_verifiers(named_only), renamed, strict=True):
        assert not verify(digest)


def test_a_digest_moved_to_another_tag_does_not_verify() -> None:
    ring = _rotating()

    for verify, digest in zip(_verifiers(ring), _digests(PepperRing(active=ring.active)), strict=True):
        hex_part = digest.partition(":")[2]

        assert verify(digest)
        assert not verify(f"p1:{hex_part}")
        assert not verify(hex_part)

    for verify, digest in zip(_verifiers(ring), _digests(PepperRing(active=Pepper(secret=LEGACY))), strict=True):
        assert verify(digest)
        assert not verify(f"p2:{digest}")
        assert not verify(f"p1:{digest}")


@pytest.mark.parametrize("stored", ["p1:\u00e9", "\u00e9", "p2:\ud800", "p1:"])
def test_a_malformed_stored_digest_does_not_verify(stored: str) -> None:
    # A stored value that is not hex under a configured tag reads as a mismatch, never raises.
    ring = _rotating()

    for verify in _verifiers(ring):
        assert not verify(stored)


def test_a_digest_moves_between_bare_and_tagged_only_where_one_secret_made_both() -> None:
    # Naming the secret in use: the unnamed pepper and "p1" share it, so one HMAC made both
    # forms, and a digest moved between them still verifies. Distinct secrets never do.
    ring = PepperRing(active=Pepper(secret=LEGACY, id="p1"), previous=(Pepper(secret=LEGACY),))

    for verify, digest in zip(_verifiers(ring), _digests(PepperRing(active=Pepper(secret=LEGACY))), strict=True):
        assert verify(digest)
        assert verify(f"p1:{digest}")


def test_a_malformed_token_or_key_fails_comparison_without_raising() -> None:
    ring = _rotating()

    assert not ResetTokenService(pepper=ring).verify_token("not base64 é", f"p2:{TOKEN_DIGEST}")
    assert not ApiKeyService(pepper=ring).verify_key("\ud800", f"p2:{API_KEY_DIGEST}")
    assert not RecoveryCodeService(pepper=ring).verify("not a code", CODE_DIGEST)


# ....................... #
# The ring refuses what it cannot keep apart.


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(
            lambda: PepperRing(
                active=Pepper(secret=NEW, id="a"),
                previous=(
                    Pepper(secret=MIDDLE, id="b"),
                    Pepper(secret=LEGACY, id="c"),
                    Pepper(secret=GONE),
                ),
            ),
            id="three-previous",
        ),
        pytest.param(
            lambda: PepperRing(
                active=Pepper(secret=NEW, id="a"), previous=(Pepper(secret=MIDDLE, id="a"),)
            ),
            id="duplicate-id",
        ),
        pytest.param(
            lambda: PepperRing(active=Pepper(secret=NEW), previous=(Pepper(secret=MIDDLE),)),
            id="two-unnamed",
        ),
        pytest.param(
            lambda: PepperRing(
                active=Pepper(secret=NEW, id="a"), previous=(Pepper(secret=NEW, id="b"),)
            ),
            id="repeated-secret",
        ),
        pytest.param(
            lambda: PepperRing(active=Pepper(secret=NEW), previous=(NEW,)),  # type: ignore[arg-type]
            id="not-a-pepper",
        ),
        pytest.param(lambda: PepperRing(active=NEW), id="bare-active"),  # type: ignore[arg-type]
        pytest.param(lambda: Pepper(secret=NEW[:31]), id="short-secret"),
        pytest.param(lambda: Pepper(secret="x" * 32), id="str-secret"),  # type: ignore[arg-type]
        pytest.param(lambda: Pepper(secret=NEW, id=""), id="empty-id"),
        pytest.param(lambda: Pepper(secret=NEW, id="P1"), id="upper-id"),
        pytest.param(lambda: Pepper(secret=NEW, id="-p1"), id="dash-first"),
        pytest.param(lambda: Pepper(secret=NEW, id="a" * 17), id="long-id"),
        pytest.param(lambda: Pepper(secret=NEW, id="p:1"), id="colon-id"),
        pytest.param(lambda: Pepper(secret=NEW, id=1), id="int-id"),  # type: ignore[arg-type]
    ],
)
def test_the_ring_refuses_what_it_cannot_keep_apart(build: Callable[[], object]) -> None:
    with pytest.raises(CoreException) as caught:
        build()

    assert caught.value.kind is ExceptionKind.CONFIGURATION


def test_a_mutable_buffer_pepper_still_digests_as_before() -> None:
    # Accepted before rings; copied into bytes, so the ring stays frozen and hashable.
    for buffer in (bytearray(LEGACY), memoryview(LEGACY)):
        service = ResetTokenService(pepper=buffer)  # type: ignore[arg-type]

        assert service.pepper.active.secret == LEGACY
        assert service.calculate_token_digest(TOKEN) == TOKEN_DIGEST


def test_the_unnamed_pepper_may_share_its_secret_with_one_named_pepper() -> None:
    ring = PepperRing(
        active=Pepper(secret=LEGACY, id="p1"),
        previous=(Pepper(secret=LEGACY), Pepper(secret=MIDDLE, id="p0")),
    )

    assert ring.peppers == (ring.active, *ring.previous)
    assert Pepper(secret=NEW, id="a" * 16).id == "a" * 16
    assert Pepper(secret=NEW, id="0-9").id == "0-9"


# ....................... #
# Pepper material appears in no repr and no error.


def _forms(secret: bytes) -> list[str]:
    return [repr(secret), secret.hex(), secret.decode("latin-1"), str(list(secret))]


def _leaks(text: str, *secrets: bytes) -> bool:
    return any(form in text for secret in secrets for form in _forms(secret))


def test_no_repr_shows_a_pepper() -> None:
    ring = _rotating()
    secrets = (NEW, MIDDLE, LEGACY)
    kernel = AuthnKernelConfig(
        refresh_token_pepper=ring,
        invite_token_pepper=ring,
        reset_token_pepper=ring,
        api_key_pepper=ring,
        challenge_token_pepper=ring,
        recovery_code_pepper=ring,
        webauthn_handle_key=GONE,
    )
    shared = build_authn_shared_services(kernel)
    shown = [
        repr(ring),
        repr(ring.active),
        repr(ring.previous),
        repr(kernel),
        repr(shared),
        repr(RefreshTokenService(pepper=ring)),
        repr(ApiKeyService(pepper=ring)),
        repr(RecoveryCodeService(pepper=ring)),
        repr(ChallengeTokenService(pepper=ring)),
    ]

    assert "p2" in repr(ring)  # the ids are not secret, and help in a log
    assert not any(_leaks(text, *secrets, GONE) for text in shown)


def test_the_passkey_adapter_shows_no_handle_key() -> None:
    pytest.importorskip("fido2")
    from forze.testing import context_from_deps
    from forze_mock import MockDepsModule
    from tests.support.webauthn_conformance import webauthn_adapter

    adapter = webauthn_adapter(context_from_deps(MockDepsModule()()), handle_key=GONE)

    assert not _leaks(repr(adapter), GONE)


@pytest.mark.parametrize(
    "build",
    [
        lambda: Pepper(secret=GONE[:31], id="p1"),
        lambda: Pepper(secret=GONE, id=GONE.hex()),
        lambda: PepperRing(active=Pepper(secret=GONE, id="a"), previous=(Pepper(secret=GONE, id="b"),)),
        lambda: PepperRing(active=Pepper(secret=GONE), previous=(Pepper(secret=GONE),)),
        lambda: PepperRing(active=Pepper(secret=GONE), previous=(GONE,)),  # type: ignore[arg-type]
        lambda: AuthnKernelConfig(refresh_token_pepper=GONE[:31]),
        lambda: AuthnKernelConfig(webauthn_handle_key=GONE[:31]),
        lambda: ApiKeyService(pepper=GONE[:31]),
    ],
)
def test_no_refusal_carries_a_pepper(build: Callable[[], object]) -> None:
    with pytest.raises(CoreException) as caught:
        build()

    error = caught.value
    told = [str(error), repr(error), repr(error.args), repr(error.details), error.summary]

    assert not any(_leaks(text, GONE, GONE[:31]) for text in told)


# ....................... #
# Lookups by digest, through the adapter that owns each kind.


def _lifecycle(sessions: Any, ring: PepperRing) -> TokenLifecycleAdapter:
    return TokenLifecycleAdapter(
        access_svc=AccessTokenService(
            signer=Hs256Signer(secret=b"k" * 32), config=AccessTokenConfig(audience="api")
        ),
        refresh_svc=RefreshTokenService(pepper=ring),
        session_qry=sessions,
        session_cmd=sessions,
        eligibility=_eligible(),
    )


async def _plant_session(sessions: Any, digest: str) -> None:
    await sessions.create(
        CreateSessionCmd(
            principal_id=uuid4(), refresh_digest=digest, expires_at=utcnow() + timedelta(days=1)
        )
    )


async def test_a_session_is_found_under_every_configured_pepper_and_refreshes_under_active() -> None:
    ring = _rotating()
    sessions = _store(session_spec, ReadSession, Session)
    lifecycle = _lifecycle(sessions, ring)
    tokens: list[str] = []

    # Under each pepper, bound and (legacy only) unbound, with and without a context segment.
    for single in _each_pepper(ring):
        writer = RefreshTokenService(pepper=single)

        for context in (None, AuthnContext(amr=frozenset({"pwd"}), auth_time=utcnow())):
            token = writer.generate_token(context)
            await _plant_session(sessions, writer.calculate_bound_token_digest(token, "api"))
            tokens.append(token)

    unbound = RefreshTokenService(pepper=LEGACY).generate_token()
    await _plant_session(sessions, RefreshTokenService(pepper=LEGACY).calculate_token_digest(unbound))
    tokens.append(unbound)
    await _plant_session(sessions, BOUND_API)
    tokens.append(TOKEN)

    for token in tokens:
        issued = await lifecycle.refresh_tokens(RefreshTokenCredentials(token=token))
        assert issued.refresh is not None
        successor = issued.refresh.token.token
        digest = lifecycle.refresh_svc.calculate_bound_token_digest(successor, "api")
        stored = await sessions.find(filters={"$values": {"refresh_digest": digest}})

        assert digest.startswith("p2:") and stored is not None and stored.rotated_at is None
        assert lifecycle.refresh_svc.token_context(successor) == (
            lifecycle.refresh_svc.token_context(token)
        )


async def test_a_session_under_a_removed_pepper_is_not_found() -> None:
    sessions = _store(session_spec, ReadSession, Session)
    legacy = RefreshTokenService(pepper=LEGACY)
    bound, unbound = legacy.generate_token(), legacy.generate_token()
    await _plant_session(sessions, legacy.calculate_bound_token_digest(bound, "api"))
    await _plant_session(sessions, legacy.calculate_token_digest(unbound))
    lifecycle = _lifecycle(sessions, _retired())

    for token in (bound, unbound):
        with pytest.raises(CoreException) as caught:
            await lifecycle.refresh_tokens(RefreshTokenCredentials(token=token))

        assert caught.value.summary == "Invalid refresh token"


# ....................... #


async def _plant_key(keys: Any, digest: str) -> UUID:
    principal = uuid4()
    await keys.create(CreateApiKeyAccountCmd(principal_id=principal, key_hash=digest))

    return principal


async def _keys_under_each_pepper(keys: Any, ring: PepperRing) -> list[tuple[str, UUID]]:
    planted = []

    for single in _each_pepper(ring):
        writer = ApiKeyService(pepper=single)
        key = writer.generate_key()
        assert isinstance(key, str)
        planted.append((key, await _plant_key(keys, writer.calculate_key_digest(key))))

    planted.append((API_KEY, await _plant_key(keys, API_KEY_DIGEST)))

    return planted


async def test_an_api_key_is_found_under_every_configured_pepper() -> None:
    keys = _store(api_key_account_spec, ReadApiKeyAccount, ApiKeyAccount)
    planted = await _keys_under_each_pepper(keys, _rotating())
    verifier = HmacApiKeyVerifier(api_key_svc=ApiKeyService(pepper=_rotating()), ak_qry=keys)
    retired = HmacApiKeyVerifier(api_key_svc=ApiKeyService(pepper=_retired()), ak_qry=keys)

    for key, principal in planted:
        verified = await verifier.verify_api_key(ApiKeyCredentials(key=key))
        assert verified.subject == str(principal)

    for key, _ in planted[2:]:
        with pytest.raises(CoreException):
            await retired.verify_api_key(ApiKeyCredentials(key=key))


@attrs.define
class _CountedRows:
    """The API-key rows, counting reads."""

    inner: Any
    reads: int = 0

    @property
    def spec(self) -> Any:
        return self.inner.spec

    async def find(self, *args: Any, **kwargs: Any) -> Any:
        self.reads += 1
        return await self.inner.find(*args, **kwargs)


async def _now(callback: Callable[[], Awaitable[None]]) -> None:
    await callback()


async def test_an_api_key_is_found_through_the_revocation_states_under_every_pepper() -> None:
    ring = _rotating()
    keys = _store(api_key_account_spec, ReadApiKeyAccount, ApiKeyAccount)
    planted = await _keys_under_each_pepper(keys, ring)
    rows = _CountedRows(inner=keys)
    states = MockRevocationStates(state=MockState(), namespace="peppers")
    revocation = ApiKeyRevocation(
        config=RevocationStates(
            route="states", ttl=timedelta(minutes=5), key_mac=StateMacKeys(active=b"m" * 32)
        ),
        states=states,
        accounts=rows,  # type: ignore[arg-type]
        in_transaction=lambda: False,
        defer=_now,
    )
    verifier = HmacApiKeyVerifier(
        api_key_svc=ApiKeyService(pepper=ring), ak_qry=keys, revocation=revocation
    )

    for key, principal in planted:
        # A miss reads the row and fills its state under the digest it is stored as; the next
        # verification is answered from that state, without a row read.
        assert (await verifier.verify_api_key(ApiKeyCredentials(key=key))).subject == str(principal)
        reads = rows.reads
        assert (await verifier.verify_api_key(ApiKeyCredentials(key=key))).subject == str(principal)
        assert rows.reads == reads
        # The request records the key by its stored digest, which an issue re-reads its row by.
        await revocation.recheck_caller()

    # Revoked by its stored digest, a key under a previous pepper is refused from its state.
    key, principal = planted[1]
    account = await keys.find(filters={"$values": {"principal_id": principal}})
    assert account is not None
    await revocation.revoke([account])

    with pytest.raises(CoreException):
        await verifier.verify_api_key(ApiKeyCredentials(key=key))


async def test_an_api_key_under_a_previous_pepper_rotates_into_the_active_one() -> None:
    keys = _store(api_key_account_spec, ReadApiKeyAccount, ApiKeyAccount)
    principal = await _plant_key(keys, API_KEY_DIGEST)
    lifecycle = ApiKeyLifecycleAdapter(
        api_key_svc=ApiKeyService(pepper=_rotating()),
        ak_qry=keys,
        ak_cmd=keys,
        eligibility=_eligible(),
    )

    issued = await lifecycle.refresh_api_key(ApiKeyCredentials(key=API_KEY))
    page = await keys.find_many(filters={"$values": {"principal_id": principal}})
    active = [row for row in page.hits if row.is_active]

    assert len(active) == 1 and active[0].key_hash.startswith("p2:")
    assert (await lifecycle.refresh_api_key(issued.key)).key != issued.key

    fresh = _store(api_key_account_spec, ReadApiKeyAccount, ApiKeyAccount)
    await _plant_key(fresh, API_KEY_DIGEST)
    retired = attrs.evolve(
        lifecycle, api_key_svc=ApiKeyService(pepper=_retired()), ak_qry=fresh, ak_cmd=fresh
    )

    with pytest.raises(CoreException):
        await retired.refresh_api_key(ApiKeyCredentials(key=API_KEY))


# ....................... #


async def test_a_challenge_is_found_under_every_configured_pepper() -> None:
    ring = _rotating()
    rows = _store(challenge_spec, ReadAuthnChallenge, AuthnChallenge)
    tokens = []

    for single in [*_each_pepper(ring), PepperRing(active=Pepper(secret=GONE))]:
        writer = ChallengeTokenService(pepper=single)
        token = writer.generate_token()
        await rows.create(
            CreateAuthnChallengeCmd(
                kind="mfa_ticket",
                token_digest=writer.calculate_token_digest(token),
                principal_id=None,
                expires_at=utcnow() + timedelta(minutes=5),
            )
        )
        tokens.append(token)

    store = AuthnChallengeStore(token_svc=ChallengeTokenService(pepper=ring), qry=rows, cmd=rows)
    *live, gone = tokens

    for token in live:
        assert await store.find_live("mfa_ticket", token) is not None

    assert await store.find_live("mfa_ticket", gone) is None

    issued, row = await store.issue("mfa_ticket", principal_id=None, ttl=timedelta(minutes=1))
    assert row.token_digest.startswith("p2:")
    assert await store.find_live("mfa_ticket", issued) is not None


class _Reached(Exception):
    """Raised by the first step after a token is found and verified."""


async def test_a_reset_is_found_under_every_configured_pepper() -> None:
    ring = _rotating()
    resets = _store(password_reset_spec, ReadPasswordReset, PasswordReset)
    password_svc = MagicMock()
    password_svc.hash_password = AsyncMock(side_effect=_Reached)
    tokens = []

    for single in [*_each_pepper(ring), PepperRing(active=Pepper(secret=GONE))]:
        writer = ResetTokenService(pepper=single)
        token = writer.generate_token()
        await resets.create(
            CreatePasswordResetCmd(
                principal_id=uuid4(),
                token_digest=writer.calculate_token_digest(token),
                expires_at=utcnow() + timedelta(hours=1),
            )
        )
        tokens.append(token)

    accounts = MagicMock(spec=["spec"])
    accounts.spec = password_account_spec
    sessions = MagicMock(spec=["spec"])
    sessions.spec = session_spec
    adapter = PasswordResetAdapter(
        password_svc=password_svc,
        reset_svc=ResetTokenService(pepper=ring),
        pa_qry=accounts,
        pa_cmd=accounts,
        reset_qry=resets,
        reset_cmd=resets,
        eligibility=_eligible(),
        session_qry=sessions,
        session_cmd=sessions,
    )
    *live, gone = tokens

    for token in live:
        with pytest.raises(_Reached):
            await adapter.reset_password(token, "new password")

    with pytest.raises(CoreException) as caught:
        await adapter.reset_password(gone, "new password")

    assert caught.value.summary == INVALID_RESET_TOKEN_MSG


async def test_an_invite_is_found_under_every_configured_pepper() -> None:
    ring = _rotating()
    invites = _store(password_invite_spec, ReadPasswordInvite, PasswordInvite)
    accounts = MagicMock()
    accounts.spec = password_account_spec
    accounts.find_many = AsyncMock(side_effect=_Reached)
    principal = uuid4()
    tokens = []

    for single in [*_each_pepper(ring), PepperRing(active=Pepper(secret=GONE))]:
        writer = InviteTokenService(pepper=single)
        token = writer.generate_token()
        await invites.create(
            CreatePasswordInviteCmd(
                principal_id=principal,
                token_digest=writer.calculate_token_digest(token),
                expires_at=utcnow() + timedelta(days=1),
            )
        )
        tokens.append(token)

    adapter = PasswordAccountProvisioningAdapter(
        password_svc=MagicMock(),
        password_account_qry=accounts,
        password_account_cmd=accounts,
        eligibility=_eligible(),
        invite_svc=InviteTokenService(pepper=ring),
        invite_qry=invites,
        invite_cmd=invites,
    )
    credentials = PasswordCredentials(login="alice", password="correct horse battery")
    *live, gone = tokens

    for token in live:
        with pytest.raises(_Reached):
            await adapter.accept_invite_with_password(token, principal, credentials)

    with pytest.raises(CoreException) as caught:
        await adapter.accept_invite_with_password(gone, principal, credentials)

    assert caught.value.summary == INVALID_INVITE_TOKEN_MSG


# ....................... #


async def test_a_mixed_recovery_set_matches_each_code_and_compares_every_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ring = _rotating()
    sets = _store(recovery_code_set_spec, ReadRecoveryCodeSet, RecoveryCodeSet)
    principal = uuid4()
    codes: list[str] = []
    entries: list[RecoveryCodeEntry] = []

    for single in _each_pepper(ring):
        writer = RecoveryCodeService(pepper=single)

        for code in writer.generate()[:3]:
            codes.append(code)
            entries.append(RecoveryCodeEntry(digest=writer.digest(code) or ""))

    codes.append(CODE)
    entries.append(RecoveryCodeEntry(digest=CODE_DIGEST))
    await sets.create(CreateRecoveryCodeSetCmd(principal_id=principal, codes=entries))
    adapter = RecoveryCodesAdapter(codes_svc=RecoveryCodeService(pepper=ring), qry=sets, cmd=sets)

    compare = hmac.compare_digest
    calls: list[int] = []

    def spy(a: Any, b: Any) -> bool:
        calls.append(1)
        return compare(a, b)

    monkeypatch.setattr(hmac_token_module.hmac, "compare_digest", spy)

    for code in codes:
        calls.clear()
        await adapter.consume(principal, code)

        assert len(calls) == len(entries)

    assert await adapter.remaining(AuthnIdentity(principal_id=principal)) == 0


async def test_a_recovery_code_under_a_removed_pepper_is_refused() -> None:
    sets = _store(recovery_code_set_spec, ReadRecoveryCodeSet, RecoveryCodeSet)
    principal = uuid4()
    await sets.create(
        CreateRecoveryCodeSetCmd(principal_id=principal, codes=[RecoveryCodeEntry(digest=CODE_DIGEST)])
    )
    adapter = RecoveryCodesAdapter(codes_svc=RecoveryCodeService(pepper=_retired()), qry=sets, cmd=sets)

    with pytest.raises(CoreException) as caught:
        await adapter.consume(principal, CODE)

    assert caught.value.code == "invalid_credentials"


# ....................... #
# The state MAC keys may reuse no pepper of any ring.


@pytest.mark.parametrize(
    "reused", [NEW, MIDDLE, LEGACY, GONE], ids=["active", "previous", "unnamed", "handle-key"]
)
def test_the_state_mac_key_may_reuse_no_pepper_of_any_ring_nor_the_handle_key(reused: bytes) -> None:
    with pytest.raises(CoreException) as caught:
        AuthnKernelConfig(
            api_key_pepper=_rotating(),
            webauthn_handle_key=GONE,
            revocation_states=RevocationStates(
                route="states", ttl=timedelta(minutes=5), key_mac=StateMacKeys(active=reused)
            ),
        )

    assert caught.value.code == "authn_state_mac_key_reused"
