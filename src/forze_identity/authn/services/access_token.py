import hashlib
import json
import threading
from collections import OrderedDict
from collections.abc import Mapping
from datetime import timedelta
from math import isfinite
from typing import Any, Final, NamedTuple, NotRequired, TypedDict
from uuid import UUID

import attrs
import jwt
import orjson
from cryptography.hazmat.primitives.asymmetric import ec, ed448, ed25519, mldsa, rsa
from jwt.utils import base64url_encode

from forze.application.contracts.authn import AuthnContext
from forze.application.contracts.crypto import CryptoPolicy, SecurityFloorState
from forze.base.crypto.mldsa import MlDsaParameterSet, MlDsaVerifyingKey
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import monotonic, utcnow

from ._authn_context import written_context
from .signing import ML_DSA_PARAMETER_SETS, SignerPort
from .webauthn import b64url_decode

# ----------------------- #

_MAX_VERIFY_CACHE_TTL: Final[timedelta] = timedelta(minutes=5)
"""The longest a verified token's signature and claims may be reused, as for the OIDC caches."""

_Verified = tuple[float, tuple[Any, ...], dict[str, Any]]
"""A remembered verification: its monotonic deadline, its cache inputs (header ``kid``, suite,
key, issuer, audience, floor revision) and the claims it returned."""

_IMMUTABLE_KEY: Final = (
    str,
    bytes,
    rsa.RSAPublicKey,
    ec.EllipticCurvePublicKey,
    ed25519.Ed25519PublicKey,
    ed448.Ed448PublicKey,
    mldsa.MLDSA44PublicKey,
    mldsa.MLDSA65PublicKey,
    mldsa.MLDSA87PublicKey,
)
"""Verification key types a cached verification may be compared against: a key that can change
in place (a ``PyJWK``, a ``bytearray``) would still equal itself after the change. No JWS
algorithm takes a DSA key, so none is listed."""

_REQUIRED_CLAIMS: Final = ("exp", "iat", "sub", "iss", "aud")
"""The claims every access token carries, as ``jwt.decode`` is told to require them."""

_BELOW_FLOOR_CODE: Final = "core.crypto.policy_below_floor"
"""The deployment error a floor above the running policy raises, never a token verdict."""

_FLAT_CLAIM: Final = (str, int, float, type(None))
"""Claim value types a cached verification may hold; a tuple, as a union costs more per check."""


_HEADER_MEMBERS: Final = frozenset({"alg", "typ", "kid"})
"""The header members :meth:`AccessTokenService.issue_token` writes, and the only ones a token
may carry: none of them can point key selection at a URL or change how the token is read."""


def _check_size(token: str, max_bytes: int) -> None:
    """The first check, before the token is hashed or encoded: a compact JWS is ASCII, so its
    length in characters is its length in bytes.

    :raises jwt.DecodeError: *token* is longer than *max_bytes* or not ASCII.
    """

    if len(token) > max_bytes or not token.isascii():
        raise jwt.DecodeError("The token is too long or not ASCII")


def _json_object(raw: bytes) -> dict[str, Any]:
    """*raw* as a JSON object in UTF-8, refusing a repeated member, the non-standard ``NaN``
    and ``Infinity``, which :mod:`json` reads by default, and a number such as ``1e999`` that
    overflows to infinity.

    :raises jwt.DecodeError: *raw* is anything else.
    """

    def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        members = dict(pairs)

        if len(members) != len(pairs):
            raise ValueError("repeated member")

        return members

    def _refuse_constant(name: str) -> Any:
        raise ValueError(f"{name} is not JSON")

    def _finite(literal: str) -> float:
        number = float(literal)

        if not isfinite(number):
            raise ValueError("a number overflows to infinity")

        return number

    try:
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique,
            parse_constant=_refuse_constant,
            parse_float=_finite,
        )

    except (ValueError, RecursionError) as error:  # UnicodeDecodeError is a ValueError
        raise jwt.DecodeError("A token segment is not a JSON object") from error

    if not isinstance(value, dict):
        raise jwt.DecodeError("A token segment is not a JSON object")

    return value  # pyright: ignore[reportUnknownVariableType]


class _Parsed(NamedTuple):
    header: dict[str, Any]
    """The JOSE header, checked against :data:`_HEADER_MEMBERS`."""

    payload: bytes
    """The payload segment, decoded but not yet read as JSON."""

    signature: bytes
    """The signature segment, decoded."""


def _parse(token: str) -> _Parsed:
    """Split *token* into three canonical base64url segments and read its header.

    :raises jwt.DecodeError: anything but three non-empty segments, each of which encodes back
        to itself; a header that is not a JSON object, repeats a member, has a member outside
        :data:`_HEADER_MEMBERS`, or whose ``alg`` is not a string, ``typ`` not ``JWT`` in any
        case, or ``kid`` not a string.
    """

    segments = token.split(".")

    if len(segments) != 3 or not all(segments):
        raise jwt.DecodeError("A token has three non-empty segments")

    try:
        header_raw, payload, signature = (b64url_decode(segment) for segment in segments)

    except ValueError as error:  # binascii.Error is a ValueError
        raise jwt.DecodeError("A token segment is not canonical base64url") from error

    header = _json_object(header_raw)
    typ = header.get("typ", "JWT")

    if (
        not header.keys() <= _HEADER_MEMBERS
        or not isinstance(header.get("alg"), str)
        or not isinstance(typ, str)
        or typ.upper() != "JWT"
        or not isinstance(header.get("kid", ""), str)
    ):
        raise jwt.DecodeError("The token header is not one this service issues")

    return _Parsed(header=header, payload=payload, signature=signature)


def _verify_ml_dsa(
    token: str,
    parsed: _Parsed,
    *,
    key: Any,
    parameter_set: MlDsaParameterSet,
    issuer: str,
    audience: str,
) -> dict[str, Any]:
    """Check an ML-DSA compact JWS (RFC 9964) that :func:`_parse` read, as ``jwt.decode``
    checks a classical one: the signature, then the claims. The times are left to
    :func:`_check_times`.

    The signature must be the parameter set's length and verify under *key*, a key of that
    parameter set, over the exact signing input with the empty context. Only then is the
    payload read, strictly (:func:`_json_object`). ``exp``, ``iat``, ``sub``, ``iss`` and
    ``aud`` must be present and not null, ``aud`` not empty either, ``iss`` must be *issuer*,
    ``aud`` *audience* or a list of strings holding it, and ``sub`` and any ``jti`` strings.

    :raises jwt.InvalidSignatureError: a key of another parameter set, or a signature that does
        not verify, a wrong length included.
    :raises jwt.DecodeError: a payload :func:`_json_object` refuses.
    :raises jwt.MissingRequiredClaimError: a required claim absent or null.
    :raises jwt.InvalidTokenError: any other claim this service would not issue.
    """

    try:
        MlDsaVerifyingKey(parameter_set, key=key).verify(
            parsed.signature, token[: token.rindex(".")].encode("ascii")
        )

    except CoreException as error:
        raise jwt.InvalidSignatureError("Signature verification failed") from error

    claims = _json_object(parsed.payload)
    missing = next((claim for claim in _REQUIRED_CLAIMS if claims.get(claim) is None), None)

    # ``jwt.decode`` reads an empty ``aud`` as absent, even where the configured audience is "".
    if missing is None and not claims["aud"]:
        missing = "aud"

    if missing is not None:
        raise jwt.MissingRequiredClaimError(missing)

    aud = claims["aud"]
    audiences = [aud] if isinstance(aud, str) else aud

    if (
        claims["iss"] != issuer
        or not isinstance(audiences, list)
        or not all(isinstance(member, str) for member in audiences)  # pyright: ignore[reportUnknownVariableType]
        or audience not in audiences
        or not isinstance(claims["sub"], str)
        or not isinstance(claims.get("jti", ""), str)
    ):
        raise jwt.InvalidTokenError("A claim is not one this service issues")

    return claims


# ....................... #


def _cacheable(value: object) -> bool:
    """A flat claim, or a list of strings (``amr``, a list ``aud``), which the cache holds as a
    tuple so no caller can change it."""

    if isinstance(value, list):
        return all(isinstance(v, str) for v in value)  # pyright: ignore[reportUnknownVariableType]

    return isinstance(value, _FLAT_CLAIM)


def _frozen(claims: dict[str, Any]) -> dict[str, Any]:
    """*claims* with each list held as a tuple, for the cache."""

    return {k: tuple(v) if isinstance(v, list) else v for k, v in claims.items()}  # pyright: ignore[reportUnknownArgumentType]


def _thawed(claims: dict[str, Any]) -> dict[str, Any]:
    """Cached *claims* with each tuple as a fresh list, so a caller changes only its own."""

    return {k: list(v) if isinstance(v, tuple) else v for k, v in claims.items()}  # pyright: ignore[reportUnknownArgumentType]


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class AccessTokenConfig:
    """Access token configuration.

    The JWS algorithm is determined by the wired :class:`SignerPort`, not here.
    """

    issuer: str = "forze"
    """Issuer of the token."""

    audience: str = "forze"
    """Audience of the token."""

    expires_in: timedelta = timedelta(minutes=15)
    """Expiration time of the token."""

    verify_cache_ttl: timedelta = timedelta(seconds=30)
    """How long a token's verified signature and claims are reused for that same token; at
    most five minutes, zero to disable. A reuse still needs the same ``kid``, suite, key, issuer,
    audience and floor revision, and still checks ``exp``/``iat``/``nbf``; session and revocation
    checks after it run on every request. A verification key that can change in place (a
    ``PyJWK``) is never cached."""

    verify_cache_max_entries: int = 1024
    """Verified tokens kept; the least recently used goes first."""

    max_token_bytes: int = 8192
    """The longest token accepted, in bytes, checked before anything else on every verify. It
    fits an ML-DSA-87 token with the full claim set (about 6,630 bytes); a deployment issuing a
    classical suite, whose tokens stay under 1 KB, can lower it."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.expires_in.total_seconds() <= 0:
            raise exc.configuration("Expires in must be positive")

        if (
            not isinstance(self.verify_cache_ttl, timedelta)
            or not timedelta(0) <= self.verify_cache_ttl <= _MAX_VERIFY_CACHE_TTL
        ):
            raise exc.configuration(
                f"Verify cache TTL must be a timedelta between 0 and {_MAX_VERIFY_CACHE_TTL}",
            )

        if (
            not isinstance(self.verify_cache_max_entries, int)
            or isinstance(self.verify_cache_max_entries, bool)
            or self.verify_cache_max_entries < 1
        ):
            raise exc.configuration("Verify cache max entries must be an integer of at least 1")

        if (
            not isinstance(self.max_token_bytes, int)
            or isinstance(self.max_token_bytes, bool)
            or self.max_token_bytes < 1
        ):
            raise exc.configuration("Max token bytes must be an integer of at least 1")


# ....................... #


class AccessTokenClaims(TypedDict):
    """JWT payload for access tokens."""

    iss: str
    aud: str
    sub: str
    iat: int
    exp: int
    tid: NotRequired[str]
    sid: NotRequired[str]
    """Session id binding the access token to a refresh session row."""
    fam: NotRequired[str]
    """The session's family id; issued only with revocation states configured."""
    pep: NotRequired[int]
    """The principal's epoch at issue; issued only with revocation states configured."""
    amr: NotRequired[list[str]]
    """How the holder last authenticated, sorted; issued when the context records a check
    (methods or an authentication time). A session-only context issues no ``amr``; ``sid`` comes
    from the ``session_id`` given to :meth:`AccessTokenService.issue_token`, never from the
    context."""
    auth_time: NotRequired[int]
    """When the oldest factor of that check passed, in Unix seconds; issued when the context
    has a time."""


# ....................... #


@attrs.define(slots=True, frozen=True, kw_only=True)
class SigningStats:
    """Cumulative, monotonic token sign/verify counters for an access-token service.

    A snapshot taken by :meth:`AccessTokenService.signing_stats`, sampled by the
    OpenTelemetry observable instruments in ``instrument_signing``. Carries the issuing
    signer's :attr:`algorithm`/:attr:`kid` so a dashboard can attribute counts to a key.
    """

    algorithm: str
    """JWS algorithm of the issuing signer (e.g. ``RS256``)."""

    kid: str | None
    """Key id of the issuing signer, when set (asymmetric/rotated keys)."""

    signed: int
    """Access tokens signed (``issue_token``)."""

    verified: int
    """Access tokens that verified successfully (``verify_token``)."""

    verify_failed: int
    """Verifications rejected (expired or invalid token)."""


# ....................... #


@attrs.define(slots=True, kw_only=True)
class AccessTokenService:
    """Access token service.

    Signs/verifies via a pluggable :class:`SignerPort`, so the private key may be
    an in-process secret (HS256), an in-process asymmetric key, or a KMS-held key
    that never leaves the backend (BYOK).
    """

    signer: SignerPort
    """Signer used to **issue** tokens."""

    config: AccessTokenConfig = attrs.field(factory=AccessTokenConfig)

    additional_verifiers: tuple[SignerPort, ...] = attrs.field(factory=tuple)
    """Extra signers whose keys are also **accepted on verify**. Holds the previous key during
    a rotation overlap so in-flight tokens keep verifying until they expire; drop it once they
    have.

    A token's ``kid`` selects the signer carrying it. A token without one selects the one
    signer without a ``kid``, the issuing signer included, or the issuing signer when every
    signer has one. Two signers sharing a ``kid``, or two without one, raise
    ``configuration`` at construction."""

    policy: CryptoPolicy | None = None
    """Crypto policy whose ``verify`` suite set is checked on every verification."""

    floor: SecurityFloorState | None = None
    """Security floor whose revision keys the cache and whose withdrawals refuse every
    verification."""

    # Cumulative observability counters (sampled by ``instrument_signing``).
    _n_signed: int = attrs.field(default=0, init=False)
    _n_verified: int = attrs.field(default=0, init=False)
    _n_verify_failed: int = attrs.field(default=0, init=False)

    # ``kid`` -> verifier, resolved once so per-request verify is an O(1) lookup
    # rather than a linear scan that also rebuilds the candidate tuple each call.
    # ``None`` -> the verifier for tokens without a ``kid``.
    _verifier_by_kid: dict[str | None, SignerPort] = attrs.field(
        factory=dict,
        init=False,
        repr=False,
    )

    # SHA-256 of the token -> its last verification, least recently used first: see ``_decode``.
    _verified: OrderedDict[bytes, _Verified] = attrs.field(
        factory=OrderedDict[bytes, _Verified],
        init=False,
        repr=False,
    )
    _verified_lock: threading.Lock = attrs.field(factory=threading.Lock, init=False, repr=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        kidless: list[SignerPort] = []

        for candidate in (self.signer, *self.additional_verifiers):
            kid = candidate.kid

            if kid is None:
                kidless.append(candidate)

            elif kid in self._verifier_by_kid:
                raise exc.configuration(
                    f"Two access-token signers share the kid {kid!r}: give each key its own kid",
                )

            else:
                self._verifier_by_kid[kid] = candidate

        if len(kidless) > 1:
            raise exc.configuration(
                "More than one access-token signer has no kid, so a token without one has no "
                "single key to verify under: give the issuing signer a kid and keep only the "
                "previous signer without one",
            )

        self._verifier_by_kid[None] = kidless[0] if kidless else self.signer

    # ....................... #

    def signing_stats(self) -> SigningStats:
        """Snapshot the cumulative sign/verify counters for metrics export."""

        return SigningStats(
            algorithm=self.signer.algorithm,
            kid=self.signer.kid,
            signed=self._n_signed,
            verified=self._n_verified,
            verify_failed=self._n_verify_failed,
        )

    # ....................... #

    async def issue_token(
        self,
        *,
        principal_id: UUID,
        tenant_id: UUID | None = None,
        session_id: UUID | None = None,
        family_id: UUID | None = None,
        epoch: int | None = None,
        context: AuthnContext | None = None,
        policy: CryptoPolicy | None = None,
        floor: SecurityFloorState | None = None,
    ) -> str:
        """Sign an access token.

        :param context: The identity's authentication context; its methods become ``amr`` and
            its time ``auth_time``. ``None``, or a context recording no check (a session id
            alone), issues neither.
        :param policy: Crypto policy whose ``verify`` suite set must admit the signing suite;
            the service's own policy when omitted.
        :param floor: Security floor whose ``verify`` admissions must admit the signing suite;
            the service's own floor when omitted.
        :raises jwt.InvalidAlgorithmError: the signing suite is not admitted for ``verify`` under
            the effective policy or floor, as the wired verifier would refuse every token it
            signed.
        :raises CoreException: ``configuration`` (``core.crypto.policy_below_floor``) when the
            floor stands above the running policy epoch.
        """

        effective_policy = self.policy if policy is None else policy
        effective_floor = self.floor if floor is None else floor

        if not _verify_allowed(
            self.signer.algorithm,
            policy=effective_policy,
            floor=effective_floor,
        ):
            raise jwt.InvalidAlgorithmError("The issuer's suite is not permitted for verify")

        now = utcnow()
        exp = now + self.config.expires_in

        payload: dict[str, object] = {
            "iss": self.config.issuer,
            "aud": self.config.audience,
            "sub": str(principal_id),
            "iat": int(now.timestamp()),
            "exp": int(exp.timestamp()),
        }

        if tenant_id is not None:
            payload["tid"] = str(tenant_id)

        if session_id is not None:
            payload["sid"] = str(session_id)

        if family_id is not None:
            payload["fam"] = str(family_id)

        if epoch is not None:
            payload["pep"] = epoch

        context = written_context(context)

        if context is not None:
            payload["amr"] = sorted(context.amr)

            if context.auth_time is not None:
                payload["auth_time"] = int(context.auth_time.timestamp())

        header: dict[str, object] = {"alg": self.signer.algorithm, "typ": "JWT"}

        if self.signer.kid is not None:
            header["kid"] = self.signer.kid

        signing_input = (
            base64url_encode(orjson.dumps(header)) + b"." + base64url_encode(orjson.dumps(payload))
        )
        signature = await self.signer.sign(signing_input)
        self._n_signed += 1
        token = (signing_input + b"." + base64url_encode(signature)).decode("ascii")

        # Verify refuses such a token on every request; refusing here surfaces the cap at the
        # first login instead, as an ML-DSA signature alone outgrows a small cap.
        if len(token) > self.config.max_token_bytes:
            raise exc.configuration(
                "The issued access token is longer than max_token_bytes; raise the cap or "
                "sign with a smaller suite"
            )

        return token

    # ....................... #

    def _verifier_for(self, kid: str | None) -> SignerPort:
        """Select the signer to verify with, by the token header's ``kid``.

        No ``kid`` → the one signer without a ``kid``, or the issuing signer when every signer
        has one.

        :raises jwt.InvalidTokenError: a ``kid`` that matches no configured key, refused as
            every other invalid token is.
        """

        verifier = self._verifier_by_kid.get(kid)

        if verifier is None:
            raise jwt.InvalidTokenError("Unknown signing key")

        return verifier

    # ....................... #

    async def _decode(
        self,
        token: str,
        *,
        leeway: timedelta,
        policy: CryptoPolicy | None,
        floor: SecurityFloorState | None,
    ) -> dict[str, Any]:
        """Verify *token*'s signature and claims, reusing a recent verification of it.

        Its size and characters are checked first, on every call. Without a reusable entry the
        token is then parsed strictly (:func:`_parse`) before any key is looked up, its
        header's ``alg`` must equal the selected verifier's, and its payload must be a JSON
        object without a repeated member, before ``jwt.decode`` checks the signature. A verifier
        whose algorithm is ML-DSA's takes :func:`_verify_ml_dsa` instead, which reads the
        payload only once the signature holds.

        Neither reads a clock, so the verdict depends only on the token, the key, the
        algorithm, the issuer, the audience and the floor revision. An entry, keyed by the
        token's SHA-256, is reused only while the token's ``kid`` still selects a verifier
        whose suite and key, with the configured issuer and audience and the floor revision,
        equal those it was verified with, and for at most :attr:`AccessTokenConfig.verify_cache_ttl`
        after the verification began. The policy and floor are resolved and the floor's
        expired grants dropped and revision sampled after the verifier's key lookup, and the
        verifier's suite must be permitted for ``verify`` by them on every call, cached or
        not. The time claims are checked on every call, and only a token that passed every
        check is stored.
        """

        _check_size(token, self.config.max_token_bytes)

        ttl = self.config.verify_cache_ttl.total_seconds()
        began = monotonic()
        digest = hashlib.sha256(token.encode()).digest() if ttl else b""
        hit = self._recall(digest, now=began) if ttl else None
        parsed: _Parsed | None = None

        if hit is None:
            parsed = _parse(token)
            kid = parsed.header.get("kid")

        else:
            kid = hit[1][0]

        verifier = self._verifier_for(kid)
        key = await verifier.verification_key()

        # Authorization is judged on state after the key lookup: a refresh or grant expiry
        # that landed while it awaited must reach this verification, cached or not.
        effective_policy = self.policy if policy is None else policy
        effective_floor = self.floor if floor is None else floor
        if effective_floor is not None:
            effective_floor.drop_expired()

        revision = effective_floor.revision if effective_floor is not None else 0
        inputs = (
            kid,
            verifier.algorithm,
            key,
            self.config.issuer,
            self.config.audience,
            revision,
        )

        # The deadline again: ``verification_key()`` may have awaited past it.
        if (
            hit is not None
            and hit[1] == inputs
            and monotonic() < hit[0]
            and _verify_allowed(verifier.algorithm, policy=effective_policy, floor=effective_floor)
        ):
            res = _thawed(hit[2])

        else:
            hit = None
            parsed = parsed or _parse(token)  # an entry gone stale: its token is read again

            # The configured verifier fixes the suite: the header can only agree with it.
            if parsed.header["alg"] != verifier.algorithm:
                raise jwt.InvalidAlgorithmError("The token's alg is not its verifier's")

            if not _verify_allowed(
                verifier.algorithm,
                policy=effective_policy,
                floor=effective_floor,
            ):
                raise jwt.InvalidAlgorithmError("The verifier's suite is not permitted for verify")

            # Dispatched on the verifier's algorithm, never the header's.
            parameter_set = ML_DSA_PARAMETER_SETS.get(verifier.algorithm)

            if parameter_set is not None:
                res = _verify_ml_dsa(
                    token,
                    parsed,
                    key=key,
                    parameter_set=parameter_set,
                    issuer=self.config.issuer,
                    audience=self.config.audience,
                )

            else:
                _json_object(parsed.payload)
                res = jwt.decode(  # pyright: ignore[reportUnknownMemberType]
                    jwt=token,
                    key=key,
                    algorithms=[verifier.algorithm],
                    issuer=self.config.issuer,
                    audience=self.config.audience,
                    # The times are checked below, on the clock that stamped them: PyJWT would
                    # check them on the wall clock, which a bound time source does not move.
                    options={
                        "require": list(_REQUIRED_CLAIMS),
                        "verify_exp": False,
                        "verify_iat": False,
                        "verify_nbf": False,
                    },
                )

        _check_times(res, now=utcnow().timestamp(), leeway=leeway.total_seconds())

        # Flat claims and lists of strings only, the lists stored as tuples: the entry then
        # shares nothing with what this or any later caller gets and could mutate.
        if (
            ttl
            and hit is None
            and isinstance(key, _IMMUTABLE_KEY)
            and all(_cacheable(v) for v in res.values())
        ):
            self._remember(digest, (began + ttl, inputs, _frozen(res)))

        return res

    # ....................... #

    def _recall(self, digest: bytes, *, now: float) -> _Verified | None:
        with self._verified_lock:
            entry = self._verified.get(digest)

            if entry is None:
                return None

            if now >= entry[0]:
                del self._verified[digest]
                return None

            self._verified.move_to_end(digest)

            return entry

    # ....................... #

    def _remember(self, digest: bytes, entry: _Verified) -> None:
        with self._verified_lock:
            self._verified[digest] = entry
            self._verified.move_to_end(digest)

            while len(self._verified) > self.config.verify_cache_max_entries:
                self._verified.popitem(last=False)

    # ....................... #

    async def verify_token(
        self,
        token: str,
        *,
        leeway: timedelta = timedelta(seconds=10),
        policy: CryptoPolicy | None = None,
        floor: SecurityFloorState | None = None,
    ) -> AccessTokenClaims:
        try:
            res = await self._decode(
                token,
                leeway=leeway,
                policy=policy,
                floor=floor,
            )

            self._n_verified += 1
            # A copy: the claims a cache entry holds are never handed out.
            return AccessTokenClaims(**res)  # type: ignore[typeddict-item]

        except jwt.ExpiredSignatureError as err:
            self._n_verify_failed += 1
            raise exc.authentication(
                "Access token expired",
                code="access_token_expired",
            ) from err

        except jwt.InvalidTokenError as err:
            self._n_verify_failed += 1
            raise exc.authentication(
                "Invalid access token",
                code="invalid_access_token",
            ) from err


# ....................... #


def _verify_allowed(
    algorithm: str,
    *,
    policy: CryptoPolicy | None,
    floor: SecurityFloorState | None,
) -> bool:
    """Whether the verifier's suite may be used for ``verify`` under *policy* and *floor*.

    :raises CoreException: ``configuration`` (``core.crypto.policy_below_floor``) when the
        floor stands above the running policy epoch: a deployment error, not a token verdict.
    """

    suite = f"jws/{algorithm.lower()}"

    if policy is not None and not policy.permits("verify", suite):
        return False

    if floor is not None:
        try:
            floor.admit("verify", suite)

        except CoreException as error:
            if error.code == _BELOW_FLOOR_CODE:
                raise

            return False

    return True


# ....................... #


def _check_times(claims: Mapping[str, Any], *, now: float, leeway: float) -> None:
    """Judge ``exp``, ``iat`` and ``nbf`` against *now*, as PyJWT judges them against its own
    clock: expired at ``exp`` less the leeway, not yet valid before ``iat`` or ``nbf`` plus it.

    :raises jwt.InvalidTokenError: a time claim that is not a finite number, or not yet valid.
    :raises jwt.ExpiredSignatureError: the token has expired.
    """

    times = {claim: claims[claim] for claim in ("exp", "iat", "nbf") if claim in claims}

    for claim, value in times.items():
        # NaN and infinity are floats, not times: an ``exp`` of either would never expire.
        if isinstance(value, bool) or not isinstance(value, int | float) or not isfinite(value):
            raise jwt.InvalidTokenError(f"The {claim} claim must be a finite number")

    if times["exp"] <= now - leeway:
        raise jwt.ExpiredSignatureError("Signature has expired")

    if any(times[claim] > now + leeway for claim in ("iat", "nbf") if claim in times):
        raise jwt.ImmatureSignatureError("The token is not yet valid")
