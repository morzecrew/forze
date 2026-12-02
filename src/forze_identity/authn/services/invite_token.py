from datetime import timedelta

import attrs

from forze.base.exceptions import exc

from ._hmac_token import HmacTokenService, TokenConfigLike, check_token_length

# ----------------------- #


@attrs.define(slots=True, kw_only=True, frozen=True)
class InviteTokenConfig(TokenConfigLike):
    """Password invite token configuration."""

    length: int = 32  # type: ignore[override]
    """Bytes of random token material, at least 16."""

    expires_in: timedelta = timedelta(days=7)
    """Time until issued invites expire."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        check_token_length("InviteTokenConfig", self.length)

        if self.expires_in.total_seconds() <= 0:
            raise exc.configuration("Expires in must be positive")


# ....................... #


@attrs.define(slots=True, kw_only=True)
class InviteTokenService(HmacTokenService):
    """Password invite token generation and verification service."""

    config: InviteTokenConfig = attrs.field(factory=InviteTokenConfig)  # type: ignore[assignment]
