"""Shared peppered-HMAC opaque-token base for refresh and invite token services, and the
versioned peppers every stored credential digest is keyed by."""

import base64
import hashlib
import hmac
import re
from collections.abc import Callable, Iterable, Sequence
from typing import Final, Protocol, final

import attrs

from forze.base.exceptions import exc
from forze.base.primitives import secure_random_bytes

from .._logger import logger
from .constants import MIN_SECRET_BYTES

# ----------------------- #


MIN_TOKEN_BYTES = 16
"""Fewest random bytes a minted token or key may carry: 128 bits, past guessing."""

_NEXT_MIN_TOKEN_BYTES: Final = 32
"""The floor ``MIN_TOKEN_BYTES`` moves to in the release after the warning."""

MAX_PREVIOUS_PEPPERS: Final = 2
"""Most peppers a :class:`PepperRing` keeps reading besides its active one."""

_PEPPER_ID: Final = re.compile(r"[a-z0-9][a-z0-9-]{0,15}")


def _warn_short_token_length(config: str, length: int) -> None:
    """Warn that *length* is under the floor a later release raises ``MIN_TOKEN_BYTES`` to."""

    if not MIN_TOKEN_BYTES <= length < _NEXT_MIN_TOKEN_BYTES:
        return

    logger.warning(
        "authn.token_length.min_token_bytes_raising",
        config=config,
        length=length,
        detail=(
            f"MIN_TOKEN_BYTES moves from {MIN_TOKEN_BYTES} to {_NEXT_MIN_TOKEN_BYTES} bytes by "
            "warn-then-raise: this release warns and still accepts the length, and a later "
            f"release raises the floor and refuses lengths under {_NEXT_MIN_TOKEN_BYTES}. The "
            f"shipped defaults are already {_NEXT_MIN_TOKEN_BYTES}; configure a length of at "
            f"least {_NEXT_MIN_TOKEN_BYTES} now."
        ),
    )


def check_token_length(config: str, length: int) -> None:
    """Refuse a token length under :data:`MIN_TOKEN_BYTES`, or one that is not an integer.

    A length from :data:`MIN_TOKEN_BYTES` up to 31 warns that the floor moves to 32 in a
    later release; this release still accepts it.

    :raises CoreException: ``configuration``.
    """

    if type(length) is not int:
        raise exc.configuration(f"{config}.length must be an integer")

    if length < MIN_TOKEN_BYTES:
        raise exc.configuration(f"{config}.length must be at least {MIN_TOKEN_BYTES} bytes")

    _warn_short_token_length(config, length)


# ....................... #


def _frozen_bytes(value: bytes | bytearray | memoryview) -> bytes:
    # A mutable buffer worked as a pepper before rings; it is copied, so the ring stays frozen.
    return bytes(value) if isinstance(value, (bytearray, memoryview)) else value


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Pepper:
    """One HMAC key of a :class:`PepperRing`, and the id the digests made with it are stored
    under.

    A digest under a named pepper is stored as ``<id>:<hex>``. A digest under the unnamed pepper,
    the one every configuration had before peppers were named, stays the bare hex it always was.
    A colon never occurs in hex, so the two forms cannot be confused.
    """

    secret: bytes = attrs.field(repr=False, converter=_frozen_bytes)
    """The HMAC key, at least :data:`MIN_SECRET_BYTES`."""

    id: str | None = None
    """``[a-z0-9][a-z0-9-]{0,15}``, or ``None`` for the unnamed pepper, whose digests stay bare
    hex. A new MAC algorithm would take a new id, never an old one."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not isinstance(self.secret, bytes) or len(self.secret) < MIN_SECRET_BYTES:
            raise exc.configuration(f"A pepper's secret must be at least {MIN_SECRET_BYTES} bytes")

        if self.id is not None and (
            not isinstance(self.id, str) or _PEPPER_ID.fullmatch(self.id) is None
        ):
            raise exc.configuration("A pepper's id must match [a-z0-9][a-z0-9-]{0,15}")

    # ....................... #

    def stored(self, mac: bytes) -> str:
        """*mac*, made with this pepper's secret, in the form it is stored in."""

        return mac.hex() if self.id is None else f"{self.id}:{mac.hex()}"


def _peppers(value: Iterable[Pepper]) -> tuple[Pepper, ...]:
    # Typed, unlike ``converter=tuple``, so a caller's tuple of peppers type-checks.
    return tuple(value)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class PepperRing:
    """The peppers of one kind of stored digest: one that writes, and up to two still read.

    New digests are written under :attr:`active`. A lookup computes the digest under each pepper,
    active first, and a comparison takes the pepper the stored digest's tag names. To rotate, make
    a new named pepper active and keep the old one in :attr:`previous` until nothing stored under
    it is still wanted; then drop it.
    """

    active: Pepper
    """Keys every digest written from now on."""

    previous: tuple[Pepper, ...] = attrs.field(factory=tuple, converter=_peppers)
    """At most two, read only. Ids are unique across the ring, and at most one pepper is unnamed.
    No two named peppers share a secret; the unnamed pepper may share its secret with one named
    pepper, so naming the secret in use needs no new secret and no reissue."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        peppers = self.peppers

        if not all(isinstance(pepper, Pepper) for pepper in peppers):
            raise exc.configuration("A pepper ring holds Pepper values only")

        if len(self.previous) > MAX_PREVIOUS_PEPPERS:
            raise exc.configuration(
                f"A pepper ring keeps at most {MAX_PREVIOUS_PEPPERS} previous peppers"
            )

        names = [pepper.id for pepper in peppers if pepper.id is not None]

        if len(peppers) - len(names) > 1:
            raise exc.configuration("A pepper ring holds at most one unnamed pepper")

        if len(set(names)) != len(names):
            raise exc.configuration("A pepper ring's ids must be unique")

        if len({pepper.secret for pepper in peppers if pepper.id is not None}) != len(names):
            raise exc.configuration("Two named peppers of a ring share a secret: give each its own")

    # ....................... #

    @property
    def peppers(self) -> tuple[Pepper, ...]:
        """Every pepper, active first: the order a lookup tries them in."""

        return (self.active, *self.previous)

    def pepper_for(self, digest: str) -> Pepper | None:
        """The pepper *digest* is stored under: the one its tag names, the unnamed one for a bare
        digest, ``None`` when no configured pepper is that one."""

        tag, colon, _ = digest.partition(":")
        wanted = tag if colon else None

        return next((pepper for pepper in self.peppers if pepper.id == wanted), None)

    def verify(self, digest: str, mac: Callable[[bytes], bytes]) -> bool:
        """Whether *digest* is what *mac* makes under the pepper *digest*'s tag names, compared
        in constant time. ``False`` when that pepper is not configured.

        :param digest: A stored digest.
        :param mac: Makes the MAC of the presented value under the secret it is given.
        """

        pepper = self.pepper_for(digest)

        if pepper is None:
            return False

        # Compared as bytes: a stored value that is not ASCII is a mismatch, not a TypeError.
        expected = pepper.stored(mac(pepper.secret)).encode()

        return hmac.compare_digest(expected, digest.encode("utf-8", "surrogatepass"))


def match_digests(digests: Sequence[str]) -> str | list[str]:
    """The ``$values`` match of a lookup by candidate *digests*: equality for one, so a single
    pepper queries as it always did, and membership for more."""

    return digests[0] if len(digests) == 1 else list(digests)


def as_pepper_ring(value: bytes | PepperRing) -> PepperRing:
    """*value* as a ring: a bare ``bytes`` is the one unnamed pepper, whose digests stay the bare
    hex earlier releases stored."""

    return value if isinstance(value, PepperRing) else PepperRing(active=Pepper(secret=value))


# ....................... #


class TokenConfigLike(Protocol):
    """Config shape required by :class:`HmacTokenService` (random-material length)."""

    @property
    def length(self) -> int: ...


# ....................... #


@attrs.define(slots=True, kw_only=True)
class HmacTokenService:
    """Mint opaque URL-safe tokens and verify them via peppered HMAC-SHA256 digests.

    Digests of live tokens are persisted (e.g. in session or invite stores), so a digest must
    stay byte-identical across releases for a given ``(pepper, token)`` pair. A bare ``bytes``
    pepper is a ring of one unnamed pepper, whose digests are the bare hex earlier releases
    stored.
    """

    pepper: PepperRing = attrs.field(repr=False, converter=as_pepper_ring)
    """The peppers digests are keyed by; a bare ``bytes`` is one unnamed pepper."""

    config: TokenConfigLike

    # ....................... #

    def generate_token(self) -> str:
        length = self.config.length
        check_token_length(f"{type(self.config).__name__}.length", length)
        raw = secure_random_bytes(length)

        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    # ....................... #

    def _mac(self, secret: bytes, token: str) -> bytes:
        """The HMAC of *token*'s decoded bytes under *secret*.

        :raises ValueError: a token that does not decode.
        """

        return hmac.new(secret, self._b64url_decode(token), hashlib.sha256).digest()

    def calculate_token_digest(self, token: str) -> str:
        """The digest *token* is stored as, under the active pepper.

        :raises ValueError: a token that does not decode.
        """

        active = self.pepper.active

        return active.stored(self._mac(active.secret, token))

    def candidate_digests(self, token: str) -> tuple[str, ...]:
        """The digests *token* may be stored as, one per pepper, active first.

        :raises ValueError: a token that does not decode.
        """

        return tuple(
            pepper.stored(self._mac(pepper.secret, token)) for pepper in self.pepper.peppers
        )

    # ....................... #

    def verify_token(self, token: str, expected_digest: str) -> bool:
        """Whether *expected_digest* is *token*'s, under the pepper its tag names."""

        try:
            return self.pepper.verify(expected_digest, lambda secret: self._mac(secret, token))

        except ValueError:
            # Covers binascii.Error (malformed base64) and UnicodeEncodeError
            # (non-ASCII token); anything else is a programming error and raises.
            return False

    # ....................... #

    @staticmethod
    def _b64url_decode(token: str) -> bytes:
        pad = "=" * (-len(token) % 4)

        return base64.urlsafe_b64decode((token + pad).encode("ascii"))
