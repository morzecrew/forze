import attrs

from ._hmac_token import HmacTokenService, TokenConfigLike, check_token_length

# ----------------------- #


@attrs.define(slots=True, kw_only=True, frozen=True)
class ChallengeTokenConfig(TokenConfigLike):
    """Challenge token configuration."""

    length: int = 32  # type: ignore[override]
    """Bytes of random token material, at least 16."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        check_token_length("ChallengeTokenConfig", self.length)


# ....................... #


@attrs.define(slots=True, kw_only=True)
class ChallengeTokenService(HmacTokenService):
    """Tokens naming single-use challenges: pending enrolments, login tickets, ceremonies."""

    config: ChallengeTokenConfig = attrs.field(factory=ChallengeTokenConfig)  # type: ignore[assignment]
