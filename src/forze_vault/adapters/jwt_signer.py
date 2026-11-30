"""JWT signer backed by a Vault Transit signing key (BYOK for access tokens).

Implements the structural ``SignerPort`` used by the identity plane's access-token
service: the private key lives in Vault and never leaves it — Forze only ever sends
the signing input and receives a signature. Verification is local (the public key is
fetched once and cached), and the public key is exposed as a JWK so external services
can validate tokens via JWKS.

Wire it via ``AuthnKernelConfig(access_token_signer=VaultTransitSigner(...))``.
Supports three algorithms, matched to the Transit key type:

- ``RS256`` (default) — a ``rsa-2048`` (or larger) key; Vault signs ``pkcs1v15``.
- ``ES256`` — an ``ecdsa-p256`` key; Vault signs with ``marshaling_algorithm="jws"``
  so it returns the raw ``r||s`` an ES256 JWS expects (no DER→raw conversion here).
- ``EdDSA`` — an ``ed25519`` key; Vault signs the input itself and returns the 64-byte
  signature, and publishes the public key as raw bytes, served here as an ``OKP`` JWK.

Signing is pinned to the key version whose public key the signer holds, so a process
never issues a token it cannot verify, and its JWKS always matches what it signs. After
an in-place Transit rotation, a signer following the latest version switches signing and
verification together once its cache expires, which cuts tokens signed by the previous
version. To overlap a rotation instead, pin versions with distinct ``kid`` values: sign
with ``key_version=N+1`` and keep a ``key_version=N`` signer among the access-token
service's ``additional_verifiers`` until the old tokens expire.
"""

import asyncio
import base64
import json
from typing import Any, final

import attrs
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from jwt.algorithms import ECAlgorithm, OKPAlgorithm, RSAAlgorithm

from forze.base.exceptions import exc
from forze.base.primitives import JsonDict, current_time_source

from ..kernel.client import VaultClientPort

# ----------------------- #

_SUPPORTED_ALGORITHMS = frozenset({"RS256", "ES256", "EdDSA"})

# ....................... #


@final
@attrs.define(slots=True)
class VaultTransitSigner:
    """Access-token signer whose private key stays in Vault Transit (RS256, ES256, EdDSA)."""

    client: VaultClientPort
    """Vault client (Transit mount configured on its config)."""

    key_name: str
    """Transit signing key name (``rsa-*`` for RS256, ``ecdsa-p256`` for ES256, ``ed25519``
    for EdDSA)."""

    kid: str | None = None
    """Optional key id, surfaced in the public JWK for rotation."""

    algorithm: str = "RS256"  #! probably enforce Literal
    """JWS algorithm written to the token header: ``RS256``, ``ES256`` or ``EdDSA``."""

    public_key_ttl_seconds: float = 300.0
    """Lifetime of the cached public key. After it elapses the key is re-fetched from
    Vault, so a Transit key rotation is picked up (for signing, verification and the
    published JWKS together) without a process restart. Ignored when :attr:`key_version`
    is set. The private key never leaves Vault regardless."""

    key_version: int | None = None
    """Transit key version to sign with and verify against. ``None`` follows the latest
    version (re-read every :attr:`public_key_ttl_seconds`); a pinned version's public key
    never changes, so it is read once. Pin versions with distinct :attr:`kid` values to
    keep verifying the previous version's tokens across an in-place rotation."""

    _held: tuple[str, int] | None = attrs.field(default=None, init=False, repr=False)
    """Cached public key as Vault holds it, and the key version it belongs to."""

    _public_key_obj: Any = attrs.field(default=None, init=False, repr=False)
    """Cached parsed public key, so local verification (per token) does not re-parse
    the PEM on every call. Reset whenever the PEM is re-fetched."""

    _fetched_at: float | None = attrs.field(default=None, init=False, repr=False)
    """Monotonic time the cached public key was fetched, for TTL expiry."""

    _refresh_lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False, repr=False)
    """Serializes the re-fetch so a concurrent TTL expiry doesn't stampede Vault."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.algorithm not in _SUPPORTED_ALGORITHMS:
            raise exc.configuration(
                f"VaultTransitSigner supports {sorted(_SUPPORTED_ALGORITHMS)}, "
                f"got {self.algorithm!r}.",
            )

        if self.key_version is not None and self.key_version < 1:
            raise exc.configuration(
                f"VaultTransitSigner key_version must be >= 1, got {self.key_version}.",
            )

    # ....................... #

    def _is_fresh(self) -> bool:
        if self._fetched_at is None:
            return False

        if self.key_version is not None:
            return True  # a pinned version's public key never changes

        age = current_time_source().monotonic() - self._fetched_at
        return age < self.public_key_ttl_seconds

    # ....................... #

    async def _held_key(self) -> tuple[str, int]:
        """The public key the signer holds and its version, re-read from Vault once stale.

        Signing and verification both resolve through here, so they always use the same
        key version.
        """

        held = self._held

        # Fast path: a still-fresh cache needs no lock.
        if held is not None and self._is_fresh():
            return held

        async with self._refresh_lock:
            held = self._held

            # Double-checked: another caller may have refreshed while we waited.
            if held is None or not self._is_fresh():
                held = await self.client.transit_public_key_versioned(
                    self.key_name,
                    key_version=self.key_version,
                )
                self._held = held
                self._public_key_obj = None  # parsed key must track the re-fetched one
                self._fetched_at = current_time_source().monotonic()

            return held

    # ....................... #

    async def sign(self, signing_input: bytes) -> bytes:
        # Sign with the version whose public key is held, never Vault's latest: after a
        # rotation the latest may be a version this process cannot yet verify.
        _, key_version = await self._held_key()

        if self.algorithm == "ES256":
            return await self.client.transit_sign(
                self.key_name,
                signing_input,
                signature_algorithm=None,
                marshaling_algorithm="jws",
                key_version=key_version,
            )

        if self.algorithm == "EdDSA":
            return await self.client.transit_sign(
                self.key_name,
                signing_input,
                signature_algorithm=None,
                hash_algorithm=None,
                key_version=key_version,
            )

        return await self.client.transit_sign(
            self.key_name,
            signing_input,
            key_version=key_version,
        )

    # ....................... #

    async def _public_key(self) -> Any:
        # Resolve the held key first so the TTL check runs on every call; a re-fetch
        # resets the parsed key, forcing a re-parse below.
        pem, _ = await self._held_key()

        if self._public_key_obj is None:
            self._public_key_obj = (
                # Vault holds an ed25519 public key as its base64 raw bytes, not PEM.
                Ed25519PublicKey.from_public_bytes(base64.b64decode(pem))
                if self.algorithm == "EdDSA"
                else serialization.load_pem_public_key(pem.encode())
            )

        return self._public_key_obj

    # ....................... #

    async def verification_key(self) -> Any:
        return await self._public_key()

    # ....................... #

    async def public_jwk(self) -> JsonDict:
        public_key = await self._public_key()
        algo: RSAAlgorithm | ECAlgorithm | OKPAlgorithm

        if self.algorithm == "EdDSA":
            algo = OKPAlgorithm()

        elif self.algorithm == "ES256":
            algo = ECAlgorithm(ECAlgorithm.SHA256)

        else:
            algo = RSAAlgorithm(RSAAlgorithm.SHA256)
        jwk: JsonDict = json.loads(algo.to_jwk(public_key))
        jwk["use"] = "sig"
        jwk["alg"] = self.algorithm

        if self.kid is not None:
            jwk["kid"] = self.kid

        return jwk
