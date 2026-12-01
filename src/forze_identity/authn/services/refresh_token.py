import base64
import hashlib
import hmac
from datetime import timedelta
from typing import Any, Final

import attrs
import orjson

from forze.application.contracts.authn import AuthnContext
from forze.base.exceptions import exc

from ._authn_context import read_authn_context, written_context
from ._hmac_token import HmacTokenService, TokenConfigLike

# ----------------------- #

_CONTEXT_DIGEST_LABEL: Final = b"forze:refresh-token:context"
"""Derives the key a token with a context segment is digested under, apart from the pepper's."""

# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class RefreshTokenConfig(TokenConfigLike):
    """Refresh token configuration."""

    length: int = 32  # type: ignore[override]
    """Length of the token."""

    expires_in: timedelta = timedelta(days=7)
    """Expiration time of the token."""

    reuse_grace: timedelta = timedelta(0)
    """How long after a rotation presenting the rotated token is an overlapping refresh, not
    reuse: refused as ``refresh_superseded`` without revoking the family, while its successor
    is unused. ``0`` treats every presentation as reuse. Keep it to seconds: a stolen token
    replayed within it raises no theft signal (it still mints nothing)."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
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
    bytes spelled as one dotless token, which the key keeps apart.
    """

    config: RefreshTokenConfig = attrs.field(factory=RefreshTokenConfig)  # type: ignore[assignment]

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

    def calculate_token_digest(self, token: str) -> str:
        random, dot, segment = token.partition(".")

        if not dot:
            return super().calculate_token_digest(token)

        # A dotless token decodes to any bytes, these ones included: under the pepper itself, the
        # same bytes re-spelled without the dot would find this session and drop its context.
        key = hmac.new(self.pepper, _CONTEXT_DIGEST_LABEL, hashlib.sha256).digest()
        raw = _canonical_b64url(random) + b"." + _canonical_b64url(segment)

        return hmac.new(key, raw, hashlib.sha256).hexdigest()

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
