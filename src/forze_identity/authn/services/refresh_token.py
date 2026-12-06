import base64
import hashlib
import hmac
from datetime import timedelta
from typing import Any, ClassVar, Final

import attrs
import orjson

from forze.application.contracts.authn import AuthnContext
from forze.base.exceptions import exc

from ._authn_context import read_authn_context, written_context
from ._hmac_token import HmacTokenService, TokenConfigLike, check_token_length

# ----------------------- #

_CONTEXT_DIGEST_LABEL: Final = b"forze:refresh-token:context"
"""Derives the key a token with a context segment is digested under, apart from the pepper's."""

# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class RefreshTokenConfig(TokenConfigLike):
    """Refresh token configuration."""

    length: int = 32  # type: ignore[override]
    """Bytes of random token material, at least 16."""

    expires_in: timedelta = timedelta(days=7)
    """Expiration time of the token."""

    reuse_grace: timedelta = timedelta(0)
    """How long after a rotation presenting the rotated token is an overlapping refresh, not
    reuse: refused as ``refresh_superseded`` without revoking the family, while its successor
    is unused. ``0`` treats every presentation as reuse. Keep it to seconds: a stolen token
    replayed within it raises no theft signal (it still mints nothing)."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        check_token_length("RefreshTokenConfig", self.length)

        if self.expires_in.total_seconds() <= 0:
            raise exc.configuration("Expires in must be positive")

        if self.reuse_grace < timedelta(0) or self.reuse_grace >= self.expires_in:
            raise exc.configuration("Reuse grace must be non-negative and shorter than expires in")


# ....................... #


@attrs.define(slots=True, kw_only=True)
class RefreshTokenService(HmacTokenService):
    """Refresh token service.

    A token whose context records a check (methods or an authentication time) carries it in a
    second segment, ``<random>.<b64url(compact JSON {"amr": [...], "at": <unix s>})>``, and its
    digest is ``HMAC-SHA-256(K, random || b"." || JSON)`` under ``K = HMAC-SHA-256(pepper,
    b"forze:refresh-token:context")``. A token without one, a session-only context included, is
    dotless, with the digest ``HMAC-SHA-256(pepper, random)``, as before the segment existed.
    The session is found by
    the digest, so an altered, stripped or appended segment finds none, and so does the same
    bytes spelled as one dotless token, which the key keeps apart. A session is stored under
    :meth:`calculate_bound_token_digest`, which binds this digest to an audience. Each key is
    derived from the secret of the pepper the stored digest is made with, and only the stored
    value carries that pepper's tag.
    """

    AUDIENCE_BOUND_LABEL: ClassVar[bytes] = b"forze/refresh-token/audience-bound/v1"
    """Derives the key of :meth:`calculate_bound_token_digest` from the pepper."""

    config: RefreshTokenConfig = attrs.field(factory=RefreshTokenConfig)  # type: ignore[assignment]

    # ....................... #

    def _bound_mac(self, secret: bytes, token: str, audience: str | None) -> bytes:
        key = hmac.new(secret, self.AUDIENCE_BOUND_LABEL, hashlib.sha256).digest()

        if audience is None:
            framed = b"\x00"

        else:
            encoded = audience.encode("utf-8")
            framed = b"\x01" + len(encoded).to_bytes(4, "big") + encoded

        return hmac.new(key, framed + self._mac(secret, token), hashlib.sha256).digest()

    def calculate_bound_token_digest(self, token: str, audience: str | None) -> str:
        """Digest *token* bound to the access-token *audience* it refreshes under, under the
        active pepper.

        An HMAC of the length-framed audience (``None`` framed apart from every string) and the
        bytes of the unbound digest, under a key derived from the pepper. The key keeps it apart
        from every unbound digest, the framing keeps any two audience and token pairs apart, and
        the unbound digest keeps a context segment bound to its token. Persisted: it must stay
        byte-identical across releases.

        :param token: The opaque refresh token.
        :param audience: The access-token audience, or ``None`` for none.
        :returns: The digest as stored: bare hex under the unnamed pepper, ``<id>:<hex>`` under
            a named one.
        :raises ValueError: a token with a context segment that is not canonical.
        """

        active = self.pepper.active

        return active.stored(self._bound_mac(active.secret, token, audience))

    def candidate_session_digests(self, token: str, audience: str | None) -> tuple[str, ...]:
        """The digests a session for *token* may be stored under, in the order a lookup tries
        them: under each pepper, active first, the digest bound to *audience*, and under the
        unnamed pepper also the unbound digest a session stored before digests bound the
        audience carries. No release wrote an unbound digest under a named pepper.

        :raises ValueError: a token with a context segment that is not canonical.
        """

        digests: list[str] = []

        for pepper in self.pepper.peppers:
            digests.append(pepper.stored(self._bound_mac(pepper.secret, token, audience)))

            if pepper.id is None:
                digests.append(pepper.stored(self._mac(pepper.secret, token)))

        return tuple(digests)

    # ....................... #

    def generate_token(self, context: AuthnContext | None = None) -> str:
        """Mint a token, carrying *context* (its methods and time, not its session) if given.

        A context recording no check (a session id alone) is carried as none.
        """

        token = super().generate_token()
        context = written_context(context)

        if context is None:
            return token

        body: dict[str, Any] = {"amr": sorted(context.amr)}

        if context.auth_time is not None:
            body["at"] = int(context.auth_time.timestamp())

        return f"{token}.{_b64url(orjson.dumps(body))}"

    # ....................... #

    def _mac(self, secret: bytes, token: str) -> bytes:
        random, dot, segment = token.partition(".")

        if not dot:
            return super()._mac(secret, token)

        # A dotless token decodes to any bytes, these ones included: under the pepper itself, the
        # same bytes re-spelled without the dot would find this session and drop its context.
        key = hmac.new(secret, _CONTEXT_DIGEST_LABEL, hashlib.sha256).digest()
        raw = _canonical_b64url(random) + b"." + _canonical_b64url(segment)

        return hmac.new(key, raw, hashlib.sha256).digest()

    # ....................... #

    @staticmethod
    def token_context(token: str) -> AuthnContext | None:
        """The context *token* carries, ``None`` for a token without a segment.

        Read only from a token whose digest found its session, so the segment is one this
        service minted.

        :raises CoreException: ``authentication`` (``Invalid refresh token``) for a segment
            that does not parse.
        """

        _, dot, segment = token.partition(".")

        if not dot:
            return None

        try:
            body = orjson.loads(_canonical_b64url(segment))

            if not isinstance(body, dict):
                raise ValueError("context segment is not an object")

            return read_authn_context(body["amr"], body.get("at"))  # pyright: ignore[reportUnknownMemberType]

        except (ValueError, KeyError) as e:
            raise exc.authentication("Invalid refresh token") from e


# ....................... #


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _canonical_b64url(part: str) -> bytes:
    """Decode a part of a token with a context segment, refusing any spelling but the one it
    was minted in.

    A lenient decode skips characters outside the alphabet, so ``seg.`` or ``seg=`` would decode
    to the same bytes, hash to the same digest and refresh like the genuine token. A token
    without a segment keeps the lenient decode, so its digest stays what it always was.

    :raises ValueError: a part that is not canonical unpadded base64url.
    """

    raw = HmacTokenService._b64url_decode(part)  # pyright: ignore[reportPrivateUsage]

    if _b64url(raw) != part:
        raise ValueError("non-canonical token part")

    return raw
