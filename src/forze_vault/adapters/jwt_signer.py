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
    Vault, so a Transit key rotation is picked up (for verification and the published
    JWKS) without a process restart. The private key never leaves Vault regardless."""

    _public_pem: str | None = attrs.field(default=None, init=False, repr=False)
    """Cached PEM public key (re-fetched from Vault once the TTL elapses)."""

    _public_key_obj: Any = attrs.field(default=None, init=False, repr=False)
    """Cached parsed public key, so local verification (per token) does not re-parse
    the PEM on every call. Reset whenever the PEM is re-fetched."""

    _fetched_at: float | None = attrs.field(default=None, init=False, repr=False)
    """Monotonic time the cached PEM was fetched, for TTL expiry."""

    _refresh_lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False, repr=False)
    """Serializes the re-fetch so a concurrent TTL expiry doesn't stampede Vault."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.algorithm not in _SUPPORTED_ALGORITHMS:
            raise exc.configuration(
                f"VaultTransitSigner supports {sorted(_SUPPORTED_ALGORITHMS)}, "
                f"got {self.algorithm!r}.",
            )

    # ....................... #

    def _is_fresh(self) -> bool:
        if self._public_pem is None or self._fetched_at is None:
            return False

        age = current_time_source().monotonic() - self._fetched_at
        return age < self.public_key_ttl_seconds

    # ....................... #

    async def _public_key_pem(self) -> str:
        # Fast path: a still-fresh cache needs no lock.
        if self._is_fresh():
            return self._public_pem  # type: ignore[return-value]  # fresh ⇒ non-None

        async with self._refresh_lock:
            # Double-checked: another caller may have refreshed while we waited.
            if not self._is_fresh():
                self._public_pem = await self.client.transit_public_key(self.key_name)
                self._public_key_obj = None  # parsed key must track the re-fetched PEM
                self._fetched_at = current_time_source().monotonic()

            return self._public_pem  # type: ignore[return-value]  # set above

    # ....................... #

    async def sign(self, signing_input: bytes) -> bytes:
        if self.algorithm == "ES256":
            return await self.client.transit_sign(
                self.key_name,
                signing_input,
                signature_algorithm=None,
                marshaling_algorithm="jws",
            )

        if self.algorithm == "EdDSA":
            return await self.client.transit_sign(
                self.key_name,
                signing_input,
                signature_algorithm=None,
                hash_algorithm=None,
            )

        return await self.client.transit_sign(self.key_name, signing_input)

    # ....................... #

    async def _public_key(self) -> Any:
        # Resolve the PEM first so the TTL check runs on every call; a re-fetch resets
        # the parsed key, forcing a re-parse below.
        pem = await self._public_key_pem()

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
