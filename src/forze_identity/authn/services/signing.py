"""Pluggable JWT signers — symmetric (HS256), asymmetric (RS256/ES256/EdDSA) and ML-DSA.

The :class:`SignerPort` abstracts how an access token's ``header.payload`` signing
input is signed and verified, so the private key can live anywhere: an in-process
secret (:class:`Hs256Signer`, the default — behavior-preserving), an in-process
asymmetric key (:class:`LocalAsymmetricSigner`, :class:`MlDsaSigner`), or a KMS that never
exposes the private key (a BYOK signer implemented in an integration package, e.g. Vault
Transit). ``sign`` is async so a KMS round-trip fits; ``verification_key`` is async
so a KMS-held public key can be fetched once and cached.

Asymmetric signers expose a public JWK so verifiers (including external services)
can validate tokens via a JWKS document (:func:`jwks_document`).
"""

import json
from collections.abc import Awaitable
from typing import Any, Final, Protocol, final

import attrs
from cryptography.hazmat.primitives.asymmetric import ec, mldsa
from jwt.algorithms import ECAlgorithm, HMACAlgorithm, OKPAlgorithm, RSAAlgorithm

from forze.base.crypto.mldsa import MlDsaParameterSet, MlDsaSigningKey
from forze.base.exceptions import exc

from .constants import MIN_SECRET_BYTES
from .webauthn import b64url

# ----------------------- #


class SignerPort(Protocol):
    """Signs and verifies a JWT signing input; exposes its public JWK when asymmetric."""

    @property
    def algorithm(self) -> str:
        """JWS algorithm (e.g. ``HS256``, ``RS256``, ``ES256``, ``EdDSA``) written to the header."""

        ...  # pragma: no cover

    @property
    def kid(self) -> str | None:
        """Key id written to the token header and the public JWK, and used to select this key
        on verify.

        ``None`` writes no ``kid``. A token without one is verified by the one verifier without
        a ``kid``, or by the issuing signer when every verifier has one.
        """

        ...  # pragma: no cover

    def sign(self, signing_input: bytes) -> Awaitable[bytes]:
        """Return the raw JWS signature for ``base64url(header).base64url(payload)``."""

        ...  # pragma: no cover

    def verification_key(self) -> Awaitable[Any]:
        """Return the key for verification — the secret (symmetric) or public key."""

        ...  # pragma: no cover

    def public_jwk(self) -> Awaitable[dict[str, Any] | None]:
        """Return the public key as a JWK, or ``None`` for symmetric signers."""

        ...  # pragma: no cover


# ....................... #


_ASYMMETRIC_ALGORITHMS: Final = frozenset(
    {"RS256", "RS384", "RS512", "ES256", "ES384", "ES512", "EdDSA"},
)


_MIN_RSA_KEY_BITS: Final = 2048
"""The smallest RSA modulus an ``RS*`` signer accepts."""

_EC_CURVES: Final[dict[str, type[ec.EllipticCurve]]] = {
    "ES256": ec.SECP256R1,
    "ES384": ec.SECP384R1,
    "ES512": ec.SECP521R1,
}
"""The curve each ``ES*`` algorithm names (RFC 7518 §3.4): its JWK's ``crv`` must match."""


def _asymmetric_algorithm(algorithm: str) -> RSAAlgorithm | ECAlgorithm | OKPAlgorithm:
    if algorithm not in _ASYMMETRIC_ALGORITHMS:
        raise exc.configuration(f"Unsupported asymmetric JWT algorithm: {algorithm!r}")

    if algorithm == "EdDSA":
        return OKPAlgorithm()

    digest = f"SHA{algorithm[2:]}"  # RS256 -> SHA256, ES384 -> SHA384, ...

    if algorithm.startswith("RS"):
        return RSAAlgorithm(getattr(RSAAlgorithm, digest))

    return ECAlgorithm(getattr(ECAlgorithm, digest))


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Hs256Signer:
    """HMAC-SHA256 signer backed by an in-process secret (the default).

    The secret signs as well as verifies, so every service holding it can issue tokens: where
    another service verifies, use an asymmetric signer.
    """

    secret: bytes = attrs.field(repr=False, validator=attrs.validators.min_len(MIN_SECRET_BYTES))

    kid: str | None = None
    """Written to the token header and used to select this secret on verify. ``None`` keeps
    tokens without a ``kid``; anything else must be a non-empty string, or ``configuration`` is
    raised at construction."""

    def __attrs_post_init__(self) -> None:
        if self.kid is not None and (not isinstance(self.kid, str) or not self.kid):
            raise exc.configuration("Hs256Signer kid must be a non-empty string or None")

    @property
    def algorithm(self) -> str:
        return "HS256"

    async def sign(self, signing_input: bytes) -> bytes:
        return HMACAlgorithm(HMACAlgorithm.SHA256).sign(signing_input, self.secret)

    async def verification_key(self) -> Any:
        return self.secret

    async def public_jwk(self) -> dict[str, Any] | None:
        return None


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class LocalAsymmetricSigner:
    """Asymmetric signer using an in-process private key (RS256/ES256/EdDSA).

    The key is held by the process — for a BYOK posture where the private key
    never leaves a KMS, implement :class:`SignerPort` against that KMS instead.
    This signer still demonstrates the asymmetric + JWKS verification path.
    """

    private_key: Any = attrs.field(repr=False)
    """A ``cryptography`` private key: RSA, EC, or Ed25519 for ``EdDSA``."""

    algorithm: str = "RS256"
    """``RS256``/``RS384``/``RS512``, ``ES256``/``ES384``/``ES512``, or ``EdDSA`` (an
    Ed25519 key, published as an ``OKP`` JWK). Any other value, a key that does not sign
    with it, or an RSA key under 2048 bits raises ``configuration`` at construction."""

    kid: str | None = None
    """Optional key id, surfaced in the public JWK for key rotation."""

    def __attrs_post_init__(self) -> None:
        algorithm = _asymmetric_algorithm(self.algorithm)
        refused = exc.configuration(
            f"LocalAsymmetricSigner private_key does not sign with {self.algorithm}",
        )

        try:
            algorithm.sign(b"", self.private_key)

        except (AttributeError, TypeError, ValueError):
            # Not chained: a key error could quote key material.
            raise refused from None

        curve = _EC_CURVES.get(self.algorithm)

        if curve is not None and not isinstance(self.private_key.curve, curve):
            raise refused

        if self.algorithm.startswith("RS") and self.private_key.key_size < _MIN_RSA_KEY_BITS:
            raise exc.configuration(
                f"LocalAsymmetricSigner RSA keys need at least {_MIN_RSA_KEY_BITS} bits"
            )

    async def sign(self, signing_input: bytes) -> bytes:
        return _asymmetric_algorithm(self.algorithm).sign(signing_input, self.private_key)

    async def verification_key(self) -> Any:
        return self.private_key.public_key()

    async def public_jwk(self) -> dict[str, Any]:
        jwk: dict[str, Any] = json.loads(
            _asymmetric_algorithm(self.algorithm).to_jwk(self.private_key.public_key())
        )
        jwk["use"] = "sig"
        jwk["alg"] = self.algorithm

        if self.kid is not None:
            jwk["kid"] = self.kid

        return jwk


# ....................... #

ML_DSA_PARAMETER_SETS: Final[dict[str, MlDsaParameterSet]] = {
    "ML-DSA-44": "ml-dsa-44",
    "ML-DSA-65": "ml-dsa-65",
    "ML-DSA-87": "ml-dsa-87",
}
"""The ML-DSA JWS algorithms (RFC 9964) and the FIPS 204 parameter set each names."""

_ML_DSA_PUBLIC_KEYS: Final[
    dict[str, type[mldsa.MLDSA44PublicKey | mldsa.MLDSA65PublicKey | mldsa.MLDSA87PublicKey]]
] = {
    "ml-dsa-44": mldsa.MLDSA44PublicKey,
    "ml-dsa-65": mldsa.MLDSA65PublicKey,
    "ml-dsa-87": mldsa.MLDSA87PublicKey,
}


def _ml_dsa_public_key(signing_key: object) -> Any:
    """The ``cryptography`` public key of *signing_key*, rebuilt from its raw bytes: unlike an
    :class:`~forze.base.crypto.mldsa.MlDsaVerifyingKey`, it compares by value.

    :raises CoreException: ``configuration`` for anything but an :class:`MlDsaSigningKey`.
    """

    if not isinstance(signing_key, MlDsaSigningKey):
        raise exc.configuration("MlDsaSigner signing_key must be an MlDsaSigningKey")

    raw = signing_key.verifying_key().public_bytes()

    return _ML_DSA_PUBLIC_KEYS[signing_key.parameter_set].from_public_bytes(raw)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class MlDsaSigner:
    """ML-DSA JWS signer (RFC 9964) over an in-process key; implements FIPS 204.

    The algorithm, ``ML-DSA-44``, ``ML-DSA-65`` or ``ML-DSA-87``, is the key's parameter set.
    Tokens are signed over the exact signing input with the empty context, and the public key
    is published as an ``AKP`` JWK. An ML-DSA token is several kilobytes, so it is for clients
    that send it in an ``Authorization`` header: the cookie carrier refuses it.

    Build the key with :meth:`MlDsaSigningKey.from_seed` from the seed you keep, or
    :meth:`MlDsaSigningKey.generate`; either refuses a ``cryptography`` build that does not run
    ML-DSA.
    """

    signing_key: MlDsaSigningKey = attrs.field(repr=False)
    """The private key; its parameter set fixes the algorithm."""

    kid: str
    """Written to every token header and the JWK; required, a non-empty string."""

    _public_key: Any = attrs.field(
        init=False,
        repr=False,
        eq=False,
        default=attrs.Factory(lambda self: _ml_dsa_public_key(self.signing_key), takes_self=True),
    )
    """The ``cryptography`` public key tokens verify under, which compares by value."""

    def __attrs_post_init__(self) -> None:
        if not isinstance(self.kid, str) or not self.kid:  # pyright: ignore[reportUnnecessaryIsInstance]
            raise exc.configuration("MlDsaSigner kid must be a non-empty string")

    @property
    def algorithm(self) -> str:
        return self.signing_key.parameter_set.upper()

    async def sign(self, signing_input: bytes) -> bytes:
        return self.signing_key.sign(signing_input)

    async def verification_key(self) -> Any:
        return self._public_key

    async def public_jwk(self) -> dict[str, Any]:
        return {
            "kty": "AKP",
            "alg": self.algorithm,
            "pub": b64url(self._public_key.public_bytes_raw()),
            "use": "sig",
            "kid": self.kid,
        }


# ....................... #


async def jwks_document(*signers: SignerPort) -> dict[str, Any]:
    """Build a JWKS (``{"keys": [...]}``) from the asymmetric *signers*.

    Symmetric signers contribute nothing (their key must stay secret). Serve the
    result at a ``jwks_uri`` so verifiers can validate RS256/ES256/EdDSA tokens, and ML-DSA
    ones where they read ``AKP`` keys. A key given twice is listed once.

    :raises CoreException: ``configuration`` for two different keys under one ``kid``, which
        no verifier could tell apart.
    """

    keys: list[dict[str, Any]] = []

    for signer in signers:
        jwk = await signer.public_jwk()

        if jwk is None or jwk in keys:
            continue

        kid = jwk.get("kid")

        if kid is not None and any(key.get("kid") == kid for key in keys):
            raise exc.configuration(
                f"Two keys in one JWKS document share the kid {kid!r}: give each key its own kid"
            )

        keys.append(jwk)

    return {"keys": keys}
