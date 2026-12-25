"""The verified-claims cache of :class:`AccessTokenService`: what it reuses, and what it never does."""

from __future__ import annotations

import secrets
import subprocess
import sys
import textwrap
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import attrs
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnSpec,
    TokenVerifierDepKey,
)
from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPolicyDepKey,
    RecoveryGrant,
    SecurityFloorDepKey,
    SecurityFloorState,
    SuiteId,
)
from forze.application.contracts.document import DocumentQueryDepKey
from forze.application.execution import Deps
from forze.base.crypto.mldsa import MlDsaSigningKey
from forze.base.exceptions import CoreException
from forze.base.primitives import bind_time_source
from forze.testing import context_from_deps
from forze_identity.authn import (
    AuthnDepsModule,
    AuthnKernelConfig,
    ForzeJwtTokenVerifier,
)
from forze_identity.authn.application.specs import session_spec
from forze_identity.authn.services import (
    AccessTokenConfig,
    AccessTokenService,
    Hs256Signer,
    LocalAsymmetricSigner,
    MlDsaSigner,
)
from forze_identity.authn.services import access_token as access_token_module
from tests.support.security_floor import floor_record

pytestmark = pytest.mark.unit

# ----------------------- #

_T0 = datetime(2026, 1, 1, tzinfo=UTC)


@attrs.define(slots=True)
class _Clock:
    """A time source whose wall clock and monotonic clock tests move by hand."""

    wall: datetime = _T0
    mono: float = 0.0

    def now(self) -> datetime:
        return self.wall

    def uuid(self) -> UUID:
        return uuid4()

    def monotonic(self) -> float:
        return self.mono

    def advance(self, seconds: float) -> None:
        self.wall += timedelta(seconds=seconds)
        self.mono += seconds


@attrs.define(slots=True)
class _MutableSigner:
    """An HS256 signer whose key can change at runtime, as a KMS-held key's can."""

    secret: bytes
    kid: str | None = None
    algorithm: str = "HS256"

    async def sign(self, signing_input: bytes) -> bytes:
        return await Hs256Signer(secret=self.secret).sign(signing_input)

    async def verification_key(self) -> Any:
        return self.secret

    async def public_jwk(self) -> dict[str, Any] | None:
        return None


@pytest.fixture
def clock() -> Iterator[_Clock]:
    source = _Clock()

    with bind_time_source(source):
        yield source


@pytest.fixture
def decodes(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every token ``jwt.decode`` is called with — one per signature verification."""

    calls: list[str] = []
    real = jwt.decode

    def counting(*args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs["jwt"])
        return real(*args, **kwargs)

    monkeypatch.setattr(jwt, "decode", counting)
    return calls


def _svc(signer: Any = None, **cfg: Any) -> AccessTokenService:
    return AccessTokenService(
        signer=signer or Hs256Signer(secret=secrets.token_bytes(32)),
        config=AccessTokenConfig(issuer="it", audience="api", **cfg),
    )


async def _expect(code: str, svc: AccessTokenService, token: str, **kw: Any) -> None:
    with pytest.raises(CoreException) as ei:
        await svc.verify_token(token, **kw)

    assert ei.value.code == code


# ....................... #


async def test_a_repeated_token_is_verified_once(clock: _Clock, decodes: list[str]) -> None:
    svc = _svc()
    token = await svc.issue_token(principal_id=uuid4())

    first = await svc.verify_token(token)
    second = await svc.verify_token(token)

    assert first == second
    assert len(decodes) == 1
    assert svc.signing_stats().verified == 2


async def test_a_different_token_misses(clock: _Clock, decodes: list[str]) -> None:
    svc = _svc()
    a = await svc.issue_token(principal_id=uuid4())
    b = await svc.issue_token(principal_id=uuid4())

    assert (await svc.verify_token(a))["sub"] != (await svc.verify_token(b))["sub"]
    assert decodes == [a, b]


async def test_a_hit_still_expires_at_exp_less_the_leeway(
    clock: _Clock,
    decodes: list[str],
) -> None:
    svc = _svc(expires_in=timedelta(seconds=60), verify_cache_ttl=timedelta(minutes=5))
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)

    # At ``exp``: inside the default 10 s leeway, but not with none.
    clock.advance(60)
    await svc.verify_token(token)
    await _expect("access_token_expired", svc, token, leeway=timedelta(0))

    # Ten seconds past it, the leeway is spent too.
    clock.advance(9)
    await svc.verify_token(token)
    clock.advance(1)
    await _expect("access_token_expired", svc, token)

    assert len(decodes) == 1, "every verdict above came from the cache"
    assert svc.signing_stats().verify_failed == 2


async def test_an_entry_expires_after_the_ttl(clock: _Clock, decodes: list[str]) -> None:
    svc = _svc(verify_cache_ttl=timedelta(seconds=30))
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)

    clock.advance(29.9)
    await svc.verify_token(token)
    assert len(decodes) == 1

    clock.advance(0.1)
    await svc.verify_token(token)
    assert len(decodes) == 2, "the TTL counts from the first verification, not the last hit"


async def test_an_entry_expiring_during_the_key_lookup_is_not_reused(
    clock: _Clock, decodes: list[str]
) -> None:
    signer = _SlowSigner(secret=secrets.token_bytes(32), clock=clock)
    svc = _svc(signer, verify_cache_ttl=timedelta(seconds=30))
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)
    clock.advance(29.9)

    signer.delay = 0.2  # the lookup itself outlives the entry
    await svc.verify_token(token)
    assert len(decodes) == 2


@attrs.define(slots=True)
class _SlowSigner:
    """An HS256 signer whose key lookup takes *delay* seconds of the test clock."""

    secret: bytes
    clock: _Clock
    delay: float = 0.0
    kid: str | None = None
    algorithm: str = "HS256"

    async def sign(self, signing_input: bytes) -> bytes:
        return await Hs256Signer(secret=self.secret).sign(signing_input)

    async def verification_key(self) -> Any:
        self.clock.advance(self.delay)
        return self.secret

    async def public_jwk(self) -> dict[str, Any] | None:
        return None


@attrs.define(slots=True)
class _HookedSigner:
    """An HS256 signer that runs *hook* inside ``verification_key()``, mid-check."""

    secret: bytes
    hook: Callable[[], None] | None = None
    kid: str | None = None
    algorithm: str = "HS256"

    async def sign(self, signing_input: bytes) -> bytes:
        return await Hs256Signer(secret=self.secret).sign(signing_input)

    async def verification_key(self) -> Any:
        if self.hook is not None:
            self.hook()
        return self.secret

    async def public_jwk(self) -> dict[str, Any] | None:
        return None


@attrs.define(slots=True)
class _JwkSigner:
    """An HS256 signer that hands out one ``PyJWK`` object, which can change in place."""

    secret: bytes
    jwk: jwt.PyJWK = attrs.field(init=False)
    kid: str | None = None
    algorithm: str = "HS256"

    def __attrs_post_init__(self) -> None:
        k = jwt.utils.base64url_encode(self.secret).decode()
        self.jwk = jwt.PyJWK({"kty": "oct", "k": k}, algorithm="HS256")

    async def sign(self, signing_input: bytes) -> bytes:
        return await Hs256Signer(secret=self.secret).sign(signing_input)

    async def verification_key(self) -> Any:
        return self.jwk

    async def public_jwk(self) -> dict[str, Any] | None:
        return None


async def test_a_key_that_can_change_in_place_is_never_cached(
    clock: _Clock, decodes: list[str]
) -> None:
    svc = _svc(_JwkSigner(secret=secrets.token_bytes(32)))
    token = await svc.issue_token(principal_id=uuid4())

    await svc.verify_token(token)
    await svc.verify_token(token)

    assert len(decodes) == 2


async def test_a_changed_key_misses_and_refuses(clock: _Clock, decodes: list[str]) -> None:
    signer = _MutableSigner(secret=secrets.token_bytes(32))
    svc = _svc(signer)
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)

    signer.secret = secrets.token_bytes(32)

    await _expect("invalid_access_token", svc, token)
    assert len(decodes) == 2


@pytest.fixture
def ml_dsa_verifies(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every token the ML-DSA path checks — one per signature verification."""

    calls: list[str] = []
    real = access_token_module._verify_ml_dsa  # pyright: ignore[reportPrivateUsage]

    def counting(token: str, *args: Any, **kwargs: Any) -> Any:
        calls.append(token)
        return real(token, *args, **kwargs)

    monkeypatch.setattr(access_token_module, "_verify_ml_dsa", counting)
    return calls


def _ml_dsa(seed: bytes) -> MlDsaSigner:
    return MlDsaSigner(signing_key=MlDsaSigningKey.from_seed("ml-dsa-65", seed), kid="m1")


async def test_an_ml_dsa_token_is_verified_once(clock: _Clock, ml_dsa_verifies: list[str]) -> None:
    svc = _svc(_ml_dsa(bytes(32)))
    token = await svc.issue_token(principal_id=uuid4())

    assert await svc.verify_token(token) == await svc.verify_token(token)
    assert ml_dsa_verifies == [token]


async def test_an_ml_dsa_hit_still_expires(clock: _Clock, ml_dsa_verifies: list[str]) -> None:
    svc = _svc(
        _ml_dsa(bytes(32)), expires_in=timedelta(seconds=60), verify_cache_ttl=timedelta(minutes=5)
    )
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)

    clock.advance(69)
    await svc.verify_token(token)
    clock.advance(1)
    await _expect("access_token_expired", svc, token)

    assert ml_dsa_verifies == [token], "every verdict after the first came from the cache"


async def test_a_changed_ml_dsa_key_under_the_same_kid_misses_and_refuses(
    clock: _Clock, ml_dsa_verifies: list[str]
) -> None:
    @attrs.define(slots=True)
    class _Rotating:
        current: MlDsaSigner
        kid: str = "m1"
        algorithm: str = "ML-DSA-65"

        async def sign(self, signing_input: bytes) -> bytes:
            return await self.current.sign(signing_input)

        async def verification_key(self) -> Any:
            return await self.current.verification_key()

        async def public_jwk(self) -> dict[str, Any] | None:
            return None

    signer = _Rotating(current=_ml_dsa(bytes(32)))
    svc = _svc(signer)
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)

    signer.current = _ml_dsa(bytes(range(32)))

    await _expect("invalid_access_token", svc, token)
    assert ml_dsa_verifies == [token, token]


async def test_a_changed_algorithm_misses(clock: _Clock, decodes: list[str]) -> None:
    signer = _MutableSigner(secret=secrets.token_bytes(32))
    svc = _svc(signer)
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)

    signer.algorithm = "HS512"

    # Missed and parsed again: the header's HS256 is no longer the verifier's, which refuses
    # the token before it reaches jwt.decode.
    await _expect("invalid_access_token", svc, token)
    assert len(decodes) == 1


@pytest.mark.parametrize("field", ["issuer", "audience"])
async def test_a_changed_issuer_or_audience_misses(
    clock: _Clock,
    decodes: list[str],
    field: str,
) -> None:
    svc = _svc()
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)

    svc.config = attrs.evolve(svc.config, **{field: "other"})

    await _expect("invalid_access_token", svc, token)
    assert len(decodes) == 2


async def test_a_removed_kid_is_refused_on_a_hit(clock: _Clock, decodes: list[str]) -> None:
    signer = LocalAsymmetricSigner(
        private_key=ec.generate_private_key(ec.SECP256R1()),
        algorithm="ES256",
        kid="k1",
    )
    svc = _svc(signer)
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)

    # An equal public key, though a fresh object on every call, is the same key: a hit.
    await svc.verify_token(token)
    assert len(decodes) == 1

    svc._verifier_by_kid.clear()  # pyright: ignore[reportPrivateUsage]

    await _expect("invalid_access_token", svc, token)


async def test_a_rotation_overlap_key_hits(clock: _Clock, decodes: list[str]) -> None:
    old = LocalAsymmetricSigner(
        private_key=ec.generate_private_key(ec.SECP256R1()),
        algorithm="ES256",
        kid="old",
    )
    new = attrs.evolve(old, private_key=ec.generate_private_key(ec.SECP256R1()), kid="new")
    token = await _svc(old).issue_token(principal_id=uuid4())
    svc = AccessTokenService(signer=new, config=_svc().config, additional_verifiers=(old,))

    await svc.verify_token(token)
    await svc.verify_token(token)

    assert len(decodes) == 1


async def test_a_kidless_token_misses_once_its_verifier_is_switched(
    clock: _Clock, decodes: list[str]
) -> None:
    old = Hs256Signer(secret=secrets.token_bytes(32))
    token = await _svc(old).issue_token(principal_id=uuid4())
    svc = AccessTokenService(
        signer=Hs256Signer(secret=secrets.token_bytes(32), kid="h2"),
        config=_svc().config,
        additional_verifiers=(old,),
    )

    await svc.verify_token(token)
    await svc.verify_token(token)
    assert len(decodes) == 1, "the overlap's kid-less verifier served the second from the cache"

    # The old secret is dropped: a token without a kid now selects the issuing signer.
    svc._verifier_by_kid[None] = svc.signer  # pyright: ignore[reportPrivateUsage]

    await _expect("invalid_access_token", svc, token)
    assert len(decodes) == 2


async def test_failures_are_not_cached(clock: _Clock, decodes: list[str]) -> None:
    svc = _svc()
    forged = await _svc().issue_token(principal_id=uuid4())

    await _expect("invalid_access_token", svc, forged)
    await _expect("invalid_access_token", svc, forged)
    assert len(decodes) == 2


async def test_a_token_not_yet_valid_is_not_cached(clock: _Clock, decodes: list[str]) -> None:
    secret = secrets.token_bytes(32)
    svc = _svc(Hs256Signer(secret=secret))
    now = int(_T0.timestamp())
    token = jwt.encode(
        {
            "iss": "it",
            "aud": "api",
            "sub": str(uuid4()),
            "iat": now,
            "nbf": now + 60,
            "exp": now + 900,
        },
        secret,
        algorithm="HS256",
    )

    await _expect("invalid_access_token", svc, token)

    clock.advance(60)
    await svc.verify_token(token)
    await svc.verify_token(token)

    assert len(decodes) == 2, "the refused verification stored nothing; the accepted one did"


async def test_claims_are_copies(clock: _Clock) -> None:
    svc = _svc()
    token = await svc.issue_token(principal_id=uuid4())

    claims = await svc.verify_token(token)
    claims["sub"] = "someone else"

    assert (await svc.verify_token(token))["sub"] != "someone else"


def _signed(secret: bytes, **extra: Any) -> str:
    now = int(_T0.timestamp())

    return jwt.encode(
        {"iss": "it", "aud": "api", "sub": str(uuid4()), "iat": now, "exp": now + 900, **extra},
        secret,
        algorithm="HS256",
    )


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param({"act": {"sub": "agent"}}, id="object"),
        pytest.param({"amr": ["pwd", 1]}, id="list-of-non-strings"),
        pytest.param({"amr": [["pwd"]]}, id="nested-list"),
    ],
)
async def test_nested_claims_are_not_cached(
    clock: _Clock,
    decodes: list[str],
    extra: dict[str, Any],
) -> None:
    secret = secrets.token_bytes(32)
    svc = _svc(Hs256Signer(secret=secret))
    token = _signed(secret, **extra)

    await svc.verify_token(token)
    await svc.verify_token(token)

    assert len(decodes) == 2


async def test_a_list_of_strings_is_cached(clock: _Clock, decodes: list[str]) -> None:
    secret = secrets.token_bytes(32)
    svc = _svc(Hs256Signer(secret=secret))
    token = _signed(secret, amr=["otp", "pwd"], aud=["api"])

    first = await svc.verify_token(token)
    second = await svc.verify_token(token)

    assert first == second
    assert second["amr"] == ["otp", "pwd"]  # type: ignore[typeddict-item]
    assert len(decodes) == 1


async def test_a_caller_mutating_a_list_claim_cannot_poison_the_cache(
    clock: _Clock,
    decodes: list[str],
) -> None:
    secret = secrets.token_bytes(32)
    svc = _svc(Hs256Signer(secret=secret))
    token = _signed(secret, amr=["pwd"])

    # The verification that stored the entry, then one served from it.
    for _ in range(2):
        claims: dict[str, Any] = dict(await svc.verify_token(token))
        claims["amr"].append("mfa")

    assert (await svc.verify_token(token))["amr"] == ["pwd"]  # type: ignore[typeddict-item]
    assert len(decodes) == 1


async def test_least_recently_used_goes_first(clock: _Clock, decodes: list[str]) -> None:
    svc = _svc(verify_cache_max_entries=2)
    a, b, c = [await svc.issue_token(principal_id=uuid4()) for _ in range(3)]

    for token in (a, b, a, c, a, b):
        await svc.verify_token(token)

    # ``c`` evicted ``b`` (``a`` was used since); then ``b`` evicted ``c``.
    assert decodes == [a, b, c, b]


async def test_a_zero_ttl_disables_the_cache(clock: _Clock, decodes: list[str]) -> None:
    svc = _svc(verify_cache_ttl=timedelta(0))
    token = await svc.issue_token(principal_id=uuid4())

    await svc.verify_token(token)
    await svc.verify_token(token)

    assert len(decodes) == 2


@pytest.mark.parametrize(
    "cfg",
    [
        {"verify_cache_ttl": timedelta(minutes=5, seconds=1)},
        {"verify_cache_ttl": timedelta(seconds=-1)},
        {"verify_cache_ttl": 30},
        {"verify_cache_max_entries": 0},
        {"verify_cache_max_entries": True},
    ],
)
def test_cache_settings_are_validated(cfg: dict[str, Any]) -> None:
    with pytest.raises(CoreException) as ei:
        AccessTokenConfig(**cfg)

    assert ei.value.kind == "configuration"


async def test_a_hit_still_checks_the_session(clock: _Clock, decodes: list[str]) -> None:
    svc = _svc()
    pid, sid = uuid4(), uuid4()
    token = await svc.issue_token(principal_id=pid, session_id=sid)

    session = MagicMock(principal_id=pid, tenant_id=None, revoked_at=None, rotated_at=None)
    session_qry = MagicMock()
    session_qry.spec.cache = None
    session_qry.spec.history_enabled = False
    session_qry.find = AsyncMock(return_value=session)
    verifier = ForzeJwtTokenVerifier(access_svc=svc, session_qry=session_qry)

    await verifier.verify_token(AccessTokenCredentials(token=token))
    session.revoked_at = _T0

    with pytest.raises(CoreException) as ei:
        await verifier.verify_token(AccessTokenCredentials(token=token))

    assert ei.value.code == "session_revoked"
    assert session_qry.find.await_count == 2
    assert len(decodes) == 1, "the claims came from the cache; the session check did not"


# ....................... #


def _wired_verifier(
    secret: bytes,
    floor: SecurityFloorState,
    policy: CryptoPolicy,
) -> tuple[AccessTokenService, ForzeJwtTokenVerifier, MagicMock]:
    module = AuthnDepsModule(
        kernel=AuthnKernelConfig(
            access_token_secret=secret,
            access_token=AccessTokenConfig(issuer="it", audience="api"),
        ),
        authn={"main": frozenset({"token"})},
        eligibility="allow_all",
    )
    session_qry = MagicMock()
    session_qry.spec.cache = None
    session_qry.spec.history_enabled = False
    deps = (
        module()
        .merge(
            Deps.routed({DocumentQueryDepKey: {session_spec.name: lambda ctx, spec: session_qry}})
        )
        .merge(
            Deps.plain(
                {
                    SecurityFloorDepKey: floor,
                    CryptoPolicyDepKey: policy,
                }
            )
        )
    )
    ctx = context_from_deps(deps)
    verifier = ctx.deps.provide(TokenVerifierDepKey, route="main")(
        ctx, AuthnSpec(name="main", enabled_methods=frozenset({"token"}))
    )
    svc = AccessTokenService(
        signer=Hs256Signer(secret=secret),
        config=AccessTokenConfig(issuer="it", audience="api"),
    )
    return svc, verifier, session_qry


def _hs256_policy(epoch: int) -> CryptoPolicy:
    return CryptoPolicy(
        name="app/1",
        epoch=epoch,
        suites={
            "issue": frozenset({SuiteId("jws/hs256")}),
            "verify": frozenset({SuiteId("jws/hs256")}),
        },
    )


def _floor(clock: _Clock, **record: Any) -> SecurityFloorState:
    floor = SecurityFloorState(declared=0, policy_epoch=1)
    floor.apply(floor_record(1, **record), now=clock.wall)
    return floor


async def test_a_withdrawal_during_the_key_lookup_refuses_a_cached_hit(
    clock: _Clock,
    decodes: list[str],
) -> None:
    secret = secrets.token_bytes(32)
    policy = _hs256_policy(epoch=1)
    floor = _floor(clock)
    signer = _HookedSigner(secret=secret)
    svc = AccessTokenService(
        signer=signer,
        config=AccessTokenConfig(issuer="it", audience="api"),
        policy=policy,
        floor=floor,
    )
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)
    assert len(decodes) == 1

    def withdraw() -> None:
        floor.observe(
            floor_record(1, withdrawn={"verify": ["jws/hs256"]}),
            now=clock.wall,
        )

    signer.hook = withdraw
    with pytest.raises(CoreException) as caught:
        await svc.verify_token(token)

    assert caught.value.code == "invalid_access_token"
    assert floor.revision == 1


@pytest.mark.parametrize("first_call", [False, True], ids=["hit", "miss"])
@pytest.mark.parametrize("scenario", ["withdrawal", "policy", "grant_expiry"])
async def test_authorization_reflects_state_after_the_key_lookup(
    clock: _Clock,
    decodes: list[str],
    scenario: str,
    first_call: bool,
) -> None:
    secret = secrets.token_bytes(32)
    signer = _HookedSigner(secret=secret)
    policy: CryptoPolicy | None = _hs256_policy(epoch=1)
    floor: SecurityFloorState | None = _floor(clock)

    if scenario == "grant_expiry":
        assert floor is not None
        grant = RecoveryGrant(
            readmit={"verify": ["jws/hs256"]},
            granted_at=clock.wall,
            expires_at=clock.wall + timedelta(seconds=10),
            granted_by=uuid4(),
            reason="restore",
        )
        floor = _floor(clock, withdrawn={"verify": ["jws/hs256"]}, grants=(grant,))

    svc = AccessTokenService(
        signer=signer,
        config=AccessTokenConfig(issuer="it", audience="api"),
        policy=policy,
        floor=floor,
    )
    token = await svc.issue_token(principal_id=uuid4())

    if not first_call:
        await svc.verify_token(token)
        assert len(decodes) == 1

    def tighten() -> None:
        if scenario == "withdrawal":
            assert floor is not None
            floor.observe(
                floor_record(1, withdrawn={"verify": ["jws/hs256"]}),
                now=clock.wall,
            )
        elif scenario == "policy":
            svc.policy = CryptoPolicy(
                name="app/1",
                epoch=2,
                suites={
                    "issue": frozenset({SuiteId("jws/hs256")}),
                    "verify": frozenset(),
                },
            )
        else:
            clock.advance(10)

    signer.hook = tighten
    with pytest.raises(CoreException) as caught:
        await svc.verify_token(token)

    assert caught.value.code == "invalid_access_token"


async def test_a_cached_hit_is_revalidated_against_a_tighter_caller_policy(
    clock: _Clock,
    decodes: list[str],
) -> None:
    secret = secrets.token_bytes(32)
    svc = AccessTokenService(
        signer=Hs256Signer(secret=secret),
        config=AccessTokenConfig(issuer="it", audience="api"),
        policy=_hs256_policy(epoch=1),
    )
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)

    tighter = CryptoPolicy(
        name="app/1",
        epoch=2,
        suites={"issue": frozenset({SuiteId("jws/hs256")}), "verify": frozenset()},
    )
    with pytest.raises(CoreException) as caught:
        await svc.verify_token(token, policy=tighter)

    assert caught.value.code == "invalid_access_token"
    assert len(decodes) == 1


async def test_a_floor_at_revision_zero_does_not_reuse_a_no_floor_entry(
    clock: _Clock,
    decodes: list[str],
) -> None:
    secret = secrets.token_bytes(32)
    svc = AccessTokenService(
        signer=Hs256Signer(secret=secret),
        config=AccessTokenConfig(issuer="it", audience="api"),
        policy=_hs256_policy(epoch=1),
    )
    token = await svc.issue_token(principal_id=uuid4())
    await svc.verify_token(token)
    assert len(decodes) == 1

    floor = _floor(clock, withdrawn={"verify": ["jws/hs256"]})
    assert floor.revision == 0
    svc.floor = floor

    with pytest.raises(CoreException) as caught:
        await svc.verify_token(token)

    assert caught.value.code == "invalid_access_token"


async def test_a_floor_raise_misses_the_cache_and_re_decodes(
    clock: _Clock,
    decodes: list[str],
) -> None:
    secret = secrets.token_bytes(32)
    policy = _hs256_policy(epoch=2)
    floor = SecurityFloorState(declared=0, policy_epoch=policy.epoch)
    floor.apply(floor_record(1), now=clock.wall)
    svc, verifier, session_qry = _wired_verifier(secret, floor, policy)
    pid, sid = uuid4(), uuid4()
    session_qry.find = AsyncMock(
        return_value=MagicMock(principal_id=pid, tenant_id=None, revoked_at=None, rotated_at=None)
    )
    token = await svc.issue_token(principal_id=pid, session_id=sid)

    await verifier.verify_token(AccessTokenCredentials(token=token))
    assert len(decodes) == 1

    floor.observe(floor_record(2), now=clock.wall)
    await verifier.verify_token(AccessTokenCredentials(token=token))

    assert len(decodes) == 2, "a raised floor must miss the cached verification"


async def test_a_verify_suite_withdrawn_at_unchanged_epoch_refuses_and_is_not_cached(
    clock: _Clock,
    decodes: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = secrets.token_bytes(32)
    policy = _hs256_policy(epoch=1)
    floor = SecurityFloorState(declared=0, policy_epoch=policy.epoch)
    floor.apply(floor_record(1), now=clock.wall)
    svc, verifier, session_qry = _wired_verifier(secret, floor, policy)
    pid, sid = uuid4(), uuid4()
    session_qry.find = AsyncMock(
        return_value=MagicMock(principal_id=pid, tenant_id=None, revoked_at=None, rotated_at=None)
    )

    parses: list[str] = []
    real_parse = access_token_module._parse  # pyright: ignore[reportPrivateUsage]

    def counting_parse(token: str) -> Any:
        parses.append(token)
        return real_parse(token)

    monkeypatch.setattr(access_token_module, "_parse", counting_parse)

    token = await svc.issue_token(principal_id=pid, session_id=sid)
    await verifier.verify_token(AccessTokenCredentials(token=token))
    assert len(decodes) == 1
    assert len(parses) == 1

    revision = floor.revision
    floor.observe(
        floor_record(1, withdrawn={"verify": ["jws/hs256"]}),
        now=clock.wall,
    )
    assert (floor.epoch, floor.revision) == (1, revision + 1)

    for _ in range(2):
        with pytest.raises(CoreException) as caught:
            await verifier.verify_token(AccessTokenCredentials(token=token))
        assert caught.value.code == "invalid_access_token"

    # Both refusals read the token again: neither the stale claims nor a failure was cached.
    assert len(decodes) == 1
    assert len(parses) == 3


async def test_an_expired_grant_stops_admitting_and_invalidates_the_cache(
    clock: _Clock,
    decodes: list[str],
) -> None:
    secret = secrets.token_bytes(32)
    policy = _hs256_policy(epoch=1)
    floor = SecurityFloorState(declared=0, policy_epoch=1)
    grant = RecoveryGrant(
        readmit={"verify": ["jws/hs256"]},
        granted_at=clock.wall,
        expires_at=clock.wall + timedelta(seconds=10),
        granted_by=uuid4(),
        reason="restore",
    )
    floor.apply(
        floor_record(1, withdrawn={"verify": ["jws/hs256"]}, grants=(grant,)),
        now=clock.wall,
    )
    svc, verifier, session_qry = _wired_verifier(secret, floor, policy)
    pid, sid = uuid4(), uuid4()
    session_qry.find = AsyncMock(
        return_value=MagicMock(principal_id=pid, tenant_id=None, revoked_at=None, rotated_at=None)
    )
    token = await svc.issue_token(principal_id=pid, session_id=sid)

    await verifier.verify_token(AccessTokenCredentials(token=token))
    assert len(decodes) == 1

    clock.advance(10)
    with pytest.raises(CoreException) as caught:
        await verifier.verify_token(AccessTokenCredentials(token=token))

    assert caught.value.code == "invalid_access_token"
    assert len(decodes) == 1, (
        "the expired grant invalidated the cached verification before decoding"
    )


async def test_the_cache_inputs_are_the_row_7_tuple(clock: _Clock) -> None:
    secret = secrets.token_bytes(32)
    policy = _hs256_policy(epoch=1)
    floor = SecurityFloorState(declared=0, policy_epoch=1)
    floor.apply(floor_record(1), now=clock.wall)
    svc = AccessTokenService(
        signer=Hs256Signer(secret=secret, kid="h1"),
        config=AccessTokenConfig(issuer="it", audience="api"),
        policy=policy,
        floor=floor,
    )
    token = await svc.issue_token(principal_id=uuid4())

    await svc.verify_token(token)

    entry = next(iter(svc._verified.values()))  # pyright: ignore[reportPrivateUsage]
    assert entry[1] == ("h1", "HS256", secret, "it", "api", floor.revision)


async def test_a_suite_outside_the_policy_verify_set_fails_and_is_not_cached(
    clock: _Clock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    signer = Hs256Signer(secret=secrets.token_bytes(32))
    minted = AccessTokenService(
        signer=signer,
        config=AccessTokenConfig(issuer="it", audience="api"),
    )
    svc = AccessTokenService(
        signer=signer,
        config=AccessTokenConfig(issuer="it", audience="api"),
        policy=CryptoPolicy(name="app/1", suites={"verify": frozenset()}),
    )
    token = await minted.issue_token(principal_id=uuid4())
    parses: list[str] = []
    real_parse = access_token_module._parse  # pyright: ignore[reportPrivateUsage]

    def counting_parse(raw: str) -> Any:
        parses.append(raw)
        return real_parse(raw)

    monkeypatch.setattr(access_token_module, "_parse", counting_parse)

    for _ in range(2):
        with pytest.raises(CoreException) as caught:
            await svc.verify_token(token)
        assert caught.value.code == "invalid_access_token"

    assert len(parses) == 2


# ....................... #

_DEPRECATED_DSA = textwrap.dedent(
    """
    import warnings
    from cryptography.hazmat.primitives.asymmetric import dsa
    from cryptography.utils import CryptographyDeprecationWarning

    class _DeprecatedDsa(type(dsa)):
        def __getattribute__(self, name):
            if name.startswith("DSA"):
                warnings.warn(name, CryptographyDeprecationWarning, stacklevel=2)
            return super().__getattribute__(name)

    dsa.__class__ = _DeprecatedDsa
    warnings.simplefilter("ignore", CryptographyDeprecationWarning)
    warnings.filterwarnings("error", category=CryptographyDeprecationWarning, module="forze")

    import forze_identity.authn.services.access_token
    """
)


def test_token_service_imports_without_the_dsa_key_types() -> None:
    # A cryptography release that deprecates the DSA key types warns on each access; a
    # forze module touching one would fail to import under -W error.
    result = subprocess.run([sys.executable, "-c", _DEPRECATED_DSA], capture_output=True, text=True)

    assert result.returncode == 0, result.stderr
