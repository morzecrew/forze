import attrs

from forze.base.exceptions import exc

from ._hmac_token import HmacTokenService, TokenConfigLike

# ----------------------- #


@attrs.define(slots=True, kw_only=True, frozen=True)
class ChallengeTokenConfig(TokenConfigLike):
    """Challenge token configuration."""

    length: int = 32  # type: ignore[override]
    """Bytes of random token material, at least 16."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.length < 16:
            raise exc.configuration("ChallengeTokenConfig.length must be at least 16 bytes")


# ....................... #


@attrs.define(slots=True, kw_only=True)
class ChallengeTokenService(HmacTokenService):
    """Tokens naming single-use challenges: pending enrolments, login tickets, ceremonies."""

    config: ChallengeTokenConfig = attrs.field(factory=ChallengeTokenConfig)  # type: ignore[assignment]
