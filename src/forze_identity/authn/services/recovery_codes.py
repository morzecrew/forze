"""Recovery codes: ten 50-bit Crockford base32 codes, stored as peppered HMACs."""

import hashlib
import hmac
from typing import Final

import attrs

from forze.base.primitives import secure_random_bytes

from ._hmac_token import PepperRing, as_pepper_ring

# ----------------------- #

RECOVERY_CODE_COUNT: Final = 10
"""Codes in a set."""

_ALPHABET: Final = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
"""Crockford base32: no I, L, O or U."""

_LENGTH: Final = 10
"""Characters per code: 50 bits."""

_READ_AS: Final = str.maketrans({"O": "0", "I": "1", "L": "1", "-": None, " ": None})
"""Input folding: letters people mistake for digits, and the separators they type."""

# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class RecoveryCodeService:
    """Mint recovery codes and compute the keyed digests they are stored as."""

    pepper: PepperRing = attrs.field(repr=False, converter=as_pepper_ring)
    """HMAC keys of the stored digests; a bare ``bytes`` is one unnamed pepper, whose digests are
    the bare hex earlier releases stored."""

    # ....................... #

    def generate(self) -> list[str]:
        """A fresh set of codes, shown as ``XXXXX-XXXXX``."""

        codes: list[str] = []

        for _ in range(RECOVERY_CODE_COUNT):
            # 256 is a multiple of 32, so each byte's low five bits are uniform.
            raw = "".join(_ALPHABET[b & 31] for b in secure_random_bytes(_LENGTH))
            codes.append(f"{raw[:5]}-{raw[5:]}")

        return codes

    # ....................... #

    @staticmethod
    def _normalized(code: str) -> str | None:
        """*code* with case, separators and ``O``/``I``/``L`` typed for ``0``/``1``/``1``
        folded, or ``None`` when it cannot be a code."""

        normalized = code.upper().translate(_READ_AS)

        if len(normalized) != _LENGTH or any(c not in _ALPHABET for c in normalized):
            return None

        return normalized

    def _mac(self, secret: bytes, normalized: str) -> bytes:
        return hmac.new(secret, normalized.encode("ascii"), hashlib.sha256).digest()

    def digest(self, code: str) -> str | None:
        """The digest *code* is stored as, under the active pepper, or ``None`` when it cannot be
        a code."""

        normalized = self._normalized(code)

        if normalized is None:
            return None

        active = self.pepper.active

        return active.stored(self._mac(active.secret, normalized))

    def verify(self, code: str, digest: str) -> bool:
        """Whether *digest* is *code*'s, under the pepper its tag names, compared in constant
        time."""

        normalized = self._normalized(code)

        return normalized is not None and self.pepper.verify(
            digest, lambda secret: self._mac(secret, normalized)
        )
