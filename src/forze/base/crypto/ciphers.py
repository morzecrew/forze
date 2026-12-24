"""Production AEAD implementations backed by ``cryptography`` (OpenSSL + Rust).

These are the default local ciphers for envelope encryption. AES-256-GCM runs
through OpenSSL with AES-NI hardware acceleration; ChaCha20-Poly1305 is the
software-friendly alternative for hosts without AES-NI. Both are authenticated:
:meth:`open` rejects any tampered ciphertext, nonce, or associated data.

The :class:`~forze.base.crypto.Aead` protocol stays the seam — a deployment can
substitute a FIPS module or HSM-backed cipher — but unless there is a specific
reason, :class:`AesGcmAead` is the right default.
"""

from typing import final

import attrs
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM, ChaCha20Poly1305

from ..exceptions import exc
from ..primitives.entropy_source import secure_random_bytes
from .aead import KeyedAead

# ----------------------- #

_NONCE_SIZE = 12
"""96-bit nonce — the standard size for both GCM and ChaCha20-Poly1305."""

_AES_256_KEY_SIZE = 32
"""The only data-key size :class:`AesGcmAead` seals under — the size its label names."""

_AUTH_FAILED_CODE = "core.crypto.aead_auth_failed"
_KEY_INVALID_CODE = "core.crypto.aead_key_invalid"
_DEK_LENGTH_CODE = "core.crypto.dek_length_unsupported"


# ....................... #


def _auth_failed() -> Exception:
    return exc.validation(
        "AEAD authentication failed (tampered ciphertext, wrong key, or aad)",
        code=_AUTH_FAILED_CODE,
    )


# ....................... #


def _key_invalid() -> Exception:
    # Wrong-size key or nonce — a misconfigured Transit key type or a corrupted
    # envelope, distinct from an authentication failure (tamper).
    return exc.validation(
        "AEAD key or nonce has wrong size (check Transit key type or envelope integrity)",
        code=_KEY_INVALID_CODE,
    )


# ....................... #


def _seal_key_unsupported(size: int) -> Exception:
    return exc.configuration(
        f"AES-256-GCM seals only under a {_AES_256_KEY_SIZE}-byte data key, got {size} "
        "bytes; configure the key manager for 256-bit data keys",
        code=_DEK_LENGTH_CODE,
    )


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class _KeyedCipher:
    """One data key's ``cryptography`` cipher, built once and reused for every seal/open.

    Returned by :meth:`AesGcmAead.bind` / :meth:`ChaCha20Poly1305Aead.bind` (a
    :class:`~forze.base.crypto.KeyedAead`). Seal and open behave exactly like the owning
    AEAD's ``seal`` / ``open`` — a fresh random nonce, the same error codes. Safe to share
    across threads: the underlying object keeps no per-call state.
    """

    _cipher: AESGCM | ChaCha20Poly1305 = attrs.field(repr=False, alias="cipher")
    """The keyed ``cryptography`` primitive (holds the key schedule — ``repr`` suppressed)."""

    # ....................... #

    def seal(
        self,
        *,
        plaintext: bytes,
        aad: bytes = b"",
        nonce: bytes | None = None,
    ) -> tuple[bytes, bytes]:
        if nonce is None:
            nonce = secure_random_bytes(_NONCE_SIZE)

        return nonce, self._cipher.encrypt(nonce, plaintext, aad)

    # ....................... #

    def open(self, *, nonce: bytes, ciphertext: bytes, aad: bytes = b"") -> bytes:
        try:
            return self._cipher.decrypt(nonce, ciphertext, aad)

        except InvalidTag as error:
            raise _auth_failed() from error

        # ValueError: a nonce of the wrong size (the key was checked when bound) — a
        # corrupted envelope; mapped like the unbound ``open`` does.
        except ValueError as error:
            raise _key_invalid() from error


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class AesGcmAead:
    """AES-256-GCM via ``cryptography`` — the default local cipher.

    Seals only under a 32-byte data key (AES-256), the key size its label names. Opens
    under a 16-, 24- or 32-byte key, so values already written under a shorter data key
    keep decrypting. The 16-byte GCM tag is appended to the
    ciphertext, matching the :class:`~forze.base.crypto.Aead` contract.
    """

    @property
    def algorithm(self) -> str:
        return "AES-256-GCM"

    # ....................... #

    @staticmethod
    def bind(key: bytes) -> KeyedAead | None:
        """Build the cipher for *key* once, for reuse across many seals and opens.

        Returns ``None`` for any key that is not 32 bytes, so the caller falls back to
        :meth:`seal` / :meth:`open`: sealing refuses it, and opening still accepts a
        16- or 24-byte key.
        """

        if len(key) != _AES_256_KEY_SIZE:
            return None

        try:
            return _KeyedCipher(AESGCM(key))

        except (TypeError, ValueError):
            return None

    # ....................... #

    @staticmethod
    def seal(
        *,
        key: bytes,
        plaintext: bytes,
        aad: bytes = b"",
        nonce: bytes | None = None,
    ) -> tuple[bytes, bytes]:
        if len(key) != _AES_256_KEY_SIZE:
            raise _seal_key_unsupported(len(key))

        if nonce is None:
            nonce = secure_random_bytes(_NONCE_SIZE)
        ciphertext = AESGCM(key).encrypt(nonce, plaintext, aad)

        return nonce, ciphertext

    # ....................... #

    @staticmethod
    def open(
        *,
        key: bytes,
        nonce: bytes,
        ciphertext: bytes,
        aad: bytes = b"",
    ) -> bytes:
        try:
            return AESGCM(key).decrypt(nonce, ciphertext, aad)

        except InvalidTag as error:
            raise _auth_failed() from error

        # ValueError: a key that is not 16, 24 or 32 bytes, or a nonce of unsupported
        # length — a corrupted envelope or unusable key material from the key manager.
        # A 16- or 24-byte key opens here, so values sealed under one keep decrypting. A
        # distinct code separates key misconfiguration from genuine tampering.
        except ValueError as error:
            raise _key_invalid() from error


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class ChaCha20Poly1305Aead:
    """ChaCha20-Poly1305 via ``cryptography`` — alternative for non-AES-NI hosts.

    Expects a 32-byte data key. The 16-byte Poly1305 tag is appended to the
    ciphertext.
    """

    @property
    def algorithm(self) -> str:
        return "ChaCha20-Poly1305"

    # ....................... #

    @staticmethod
    def bind(key: bytes) -> KeyedAead | None:
        """Build the cipher for *key* once, for reuse across many seals and opens.

        Returns ``None`` when *key* is unusable (wrong size), so the caller falls back
        to :meth:`seal` / :meth:`open`, which raise for it exactly as before.
        """

        try:
            return _KeyedCipher(ChaCha20Poly1305(key))

        except (TypeError, ValueError):
            return None

    # ....................... #

    @staticmethod
    def seal(
        *,
        key: bytes,
        plaintext: bytes,
        aad: bytes = b"",
        nonce: bytes | None = None,
    ) -> tuple[bytes, bytes]:
        if nonce is None:
            nonce = secure_random_bytes(_NONCE_SIZE)
        ciphertext = ChaCha20Poly1305(key).encrypt(nonce, plaintext, aad)

        return nonce, ciphertext

    # ....................... #

    @staticmethod
    def open(
        *,
        key: bytes,
        nonce: bytes,
        ciphertext: bytes,
        aad: bytes = b"",
    ) -> bytes:
        try:
            return ChaCha20Poly1305(key).decrypt(nonce, ciphertext, aad)

        except InvalidTag as error:
            raise _auth_failed() from error

        # ValueError: wrong-size key or non-12-byte nonce — a misconfigured Transit key
        # type or a corrupted envelope (ChaCha20 requires exactly 12 bytes; GCM tolerates
        # other lengths). A distinct code separates misconfiguration from tampering.
        except ValueError as error:
            raise _key_invalid() from error
