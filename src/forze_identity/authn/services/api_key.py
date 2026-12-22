import base64
import hashlib
import hmac
from datetime import timedelta

import attrs

from forze.base.exceptions import exc
from forze.base.primitives import secure_random_bytes

from ._hmac_token import PepperRing, _warn_short_token_length, as_pepper_ring, check_token_length

# ----------------------- #


def _validate_prefix(prefix: str) -> None:
    """Reject prefixes that would not survive header transport.

    Ingress parses ``prefix:key`` by splitting on the first ``:``, so a prefix
    that is empty or contains whitespace or a ``:`` would corrupt the presented
    credentials.
    """

    if not prefix or any(ch.isspace() for ch in prefix) or ":" in prefix:
        raise exc.configuration(
            "API key prefix must be non-empty and contain no whitespace or ':'",
        )


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class ApiKeyConfig:
    """API key configuration."""

    prefix: str | None = attrs.field(default=None)
    """Optional API key prefix (e.g. ``"sk"``); validated non-empty, no whitespace."""

    length: int = 32
    """Bytes of random key material, at least 16."""

    expires_in: timedelta | None = attrs.field(default=None)
    """Time until issued API keys expire, if applicable."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        check_token_length("ApiKeyConfig", self.length)

        if self.expires_in is not None and self.expires_in.total_seconds() <= 0:
            raise exc.configuration("Expires in must be positive")

        if self.prefix is not None:
            _validate_prefix(self.prefix)


# ....................... #


@attrs.define(slots=True, kw_only=True)
class ApiKeyService:
    """API key generation and verification service."""

    pepper: PepperRing = attrs.field(repr=False, converter=as_pepper_ring)
    """The peppers key digests are keyed by; a bare ``bytes`` is one unnamed pepper, whose
    digests are the bare hex earlier releases stored."""

    config: ApiKeyConfig = attrs.field(factory=ApiKeyConfig)

    # ....................... #

    def generate_key(self, *, prefix: str | None = None) -> str | tuple[str, str]:
        length = self.config.length
        _warn_short_token_length("ApiKeyConfig.length", length)
        raw = secure_random_bytes(length)
        key = base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

        actual_prefix = self.config.prefix if prefix is None else prefix

        if actual_prefix is None:
            return key

        _validate_prefix(actual_prefix)

        return actual_prefix, key

    # ....................... #

    def _mac(self, secret: bytes, key: str) -> bytes:
        # ``surrogatepass``: a key with a lone surrogate digests to nothing stored, not an error.
        return hmac.new(secret, key.encode("utf-8", "surrogatepass"), hashlib.sha256).digest()

    def calculate_key_digest(self, key: str) -> str:
        """The digest *key* is stored as, under the active pepper."""

        active = self.pepper.active

        return active.stored(self._mac(active.secret, key))

    def candidate_digests(self, key: str) -> tuple[str, ...]:
        """The digests *key* may be stored as, one per pepper, active first."""

        return tuple(pepper.stored(self._mac(pepper.secret, key)) for pepper in self.pepper.peppers)

    # ....................... #

    def verify_key(self, key: str, expected_digest: str) -> bool:
        """Whether *expected_digest* is *key*'s, under the pepper its tag names."""

        try:
            return self.pepper.verify(expected_digest, lambda secret: self._mac(secret, key))

        except Exception:
            return False
