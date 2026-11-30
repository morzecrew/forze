import hashlib
import hmac
from datetime import timedelta
from typing import ClassVar

import attrs

from forze.base.exceptions import exc

from ._hmac_token import HmacTokenService, TokenConfigLike

# ----------------------- #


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
    """Refresh token service."""

    AUDIENCE_BOUND_LABEL: ClassVar[bytes] = b"forze/refresh-token/audience-bound/v1"
    """Derives the key of :meth:`calculate_bound_token_digest` from the pepper."""

    config: RefreshTokenConfig = attrs.field(factory=RefreshTokenConfig)  # type: ignore[assignment]

    # ....................... #

    def calculate_bound_token_digest(self, token: str, audience: str | None) -> str:
        """Digest *token* bound to the access-token *audience* it refreshes under.

        Keyed by a key derived from the pepper, so it never equals the unbound
        :meth:`calculate_token_digest` of any token, and over the length-framed audience
        (``None`` framed apart from every string), so no two audience and token pairs share one.
        Persisted like the unbound digest: it must stay byte-identical across releases.

        :param token: The opaque refresh token.
        :param audience: The access-token audience, or ``None`` for none.
        :returns: The hex digest.
        """

        key = hmac.new(self.pepper, self.AUDIENCE_BOUND_LABEL, hashlib.sha256).digest()

        if audience is None:
            framed = b"\x00"

        else:
            encoded = audience.encode("utf-8")
            framed = b"\x01" + len(encoded).to_bytes(4, "big") + encoded

        return hmac.new(key, framed + self._b64url_decode(token), hashlib.sha256).hexdigest()
