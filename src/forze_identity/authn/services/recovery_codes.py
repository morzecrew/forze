"""Recovery codes: ten 50-bit Crockford base32 codes, stored as peppered HMACs."""

import hashlib
import hmac
from typing import Final

import attrs

from forze.base.primitives import secure_random_bytes

from .constants import MIN_SECRET_BYTES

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

    pepper: bytes = attrs.field(repr=False, validator=attrs.validators.min_len(MIN_SECRET_BYTES))
    """HMAC key of the stored digests."""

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

    def digest(self, code: str) -> str | None:
        """The stored digest of *code*, or ``None`` when it cannot be a code.

        Case, separators and ``O``/``I``/``L`` typed for ``0``/``1``/``1`` are folded first.
        """

        normalized = code.upper().translate(_READ_AS)

        if len(normalized) != _LENGTH or any(c not in _ALPHABET for c in normalized):
            return None

        return hmac.new(self.pepper, normalized.encode("ascii"), hashlib.sha256).hexdigest()
