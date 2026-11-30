import attrs

from ._hmac_token import HmacTokenService, TokenConfigLike

# ----------------------- #


@attrs.define(slots=True, kw_only=True, frozen=True)
class ChallengeTokenConfig(TokenConfigLike):
    """Challenge token configuration."""

    length: int = 32  # type: ignore[override]
    """Length of the random token material."""


# ....................... #


@attrs.define(slots=True, kw_only=True)
class ChallengeTokenService(HmacTokenService):
    """Tokens naming single-use challenges: pending enrolments, login tickets, ceremonies."""

    config: ChallengeTokenConfig = attrs.field(factory=ChallengeTokenConfig)  # type: ignore[assignment]
