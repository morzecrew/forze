from ._compat import require_oidc

require_oidc()

# ....................... #

import asyncio
from collections.abc import Sequence
from datetime import timedelta
from typing import final

import attrs
from jwt import ExpiredSignatureError, InvalidTokenError
from jwt import decode as jwt_decode

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    TokenVerifierPort,
    VerifiedAssertion,
)
from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

from .claims import OidcClaimMapper
from .keys import SigningKeyProviderPort

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class OidcTokenVerifier(TokenVerifierPort):
    """Verify an OIDC-style JWT (RS256/ES256/HS256) and emit a :class:`VerifiedAssertion`.

    Pluggable signing-key resolution (:class:`SigningKeyProviderPort`) keeps the verifier
    testable without network access. Pluggable :class:`OidcClaimMapper` lets each IdP map
    its idiosyncratic tenant/audience claims onto the canonical assertion shape without
    branching here.

    Pair this verifier with :class:`forze_authn.MappingTableResolver` to map external
    subjects to internal Forze :class:`UUID`-shaped principals (good for SSO with admin
    overrides), or with :class:`forze_authn.DeterministicUuidResolver` for stateless
    deterministic mapping.

    JWKS resolution runs in a worker thread so cache misses do not block the event loop.
    """

    key_provider: SigningKeyProviderPort
    """Provider that returns the verification key for an inbound token."""

    algorithms: Sequence[str] = attrs.field(factory=lambda: ("RS256",))
    """Allowed JWS algorithms; rejects anything outside this allowlist."""

    audience: str | Sequence[str] | None = attrs.field(default=None)
    """Required ``aud`` value(s); when ``None``, audience is not enforced."""

    issuer: str | None = attrs.field(default=None)
    """Required ``iss`` value; when ``None``, issuer is not enforced."""

    enforce_issuer_and_audience: bool = True
    """When ``True`` (default), ``issuer`` and ``audience`` must be set at construction time."""

    leeway: timedelta = attrs.field(default=timedelta(seconds=10))
    """Clock-skew leeway for ``iat``/``exp``/``nbf`` validation."""

    require_nonce: bool = False
    """When ``True``, reject tokens missing a ``nonce`` claim.

    Presence-only. Binding the ``nonce`` *value* to the per-request nonce remains the
    responsibility of the redirect/callback handler, because this stateless verifier
    holds no per-authentication-request state. Enabling this forces the IdP to issue
    the token through an interactive flow that carried a nonce, which blocks replaying
    a nonce-less token (e.g. minted via a non-interactive grant) into a login slot.

    For value binding, the callback handler calls
    :func:`forze_identity.oidc.verify_id_token_nonce` with the nonce it stored in the
    session (the VK/Telegram exchange helpers accept ``expected_nonce`` directly).
    """

    claim_mapper: OidcClaimMapper = attrs.field(factory=OidcClaimMapper)
    """Maps the verified claim payload onto the canonical assertion shape."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "enforce_issuer_and_audience", "require_nonce")

        if self.enforce_issuer_and_audience and (self.issuer is None or self.audience is None):
            raise exc.configuration(
                "enforce_issuer_and_audience requires both issuer and audience",
            )

        if self.leeway.total_seconds() <= 0:
            raise exc.configuration("Leeway must be positive")

    # ....................... #

    async def verify_token(
        self,
        credentials: AccessTokenCredentials,
    ) -> VerifiedAssertion:
        # A compact JWS is ASCII; anything else is refused before PyJWT encodes it.
        if not credentials.token.isascii():
            raise exc.authentication("Invalid OIDC token", code="invalid_oidc_token")

        try:
            key = await asyncio.to_thread(
                self.key_provider.get_signing_key,
                credentials.token,
            )

            required_claims = ["iss", "sub", "exp"]

            if self.require_nonce:
                required_claims.append("nonce")

            claims = jwt_decode(  # pyright: ignore[reportUnknownMemberType]
                jwt=credentials.token,
                key=key,
                algorithms=list(self.algorithms),
                audience=self.audience,
                issuer=self.issuer,
                leeway=self.leeway,
                options={"require": required_claims},
            )

        except ExpiredSignatureError as e:
            raise exc.authentication(
                "OIDC token expired",
                code="oidc_token_expired",
            ) from e

        except InvalidTokenError as e:
            raise exc.authentication(
                "Invalid OIDC token",
                code="invalid_oidc_token",
            ) from e

        try:
            return self.claim_mapper.map(
                claims,
                validated_audience=self._validated_audience(claims.get("aud")),
            )

        except ValueError as e:  # an empty iss/sub, or a custom claim the mapper requires
            raise exc.authentication(
                "Invalid OIDC token",
                code="invalid_oidc_token",
            ) from e

    # ....................... #

    def _validated_audience(self, token_aud: object) -> str | None:
        """The configured audience that the token actually presented, or ``None``.

        ``jwt_decode`` has already verified that at least one configured audience is
        among the token's ``aud`` — this returns that matched entry so the assertion
        records the audience that was validated rather than an arbitrary ``aud[0]``.
        Returns ``None`` when no audience is enforced (leaving the mapper's own default).
        """

        if self.audience is None:
            return None

        configured = (self.audience,) if isinstance(self.audience, str) else tuple(self.audience)

        if isinstance(token_aud, str):
            presented: set[str] = {token_aud}

        elif isinstance(token_aud, (list, tuple)):
            presented = {
                aud
                for aud in token_aud  # pyright: ignore[reportUnknownVariableType]
                if isinstance(aud, str)
            }

        else:
            presented = set()

        return next((aud for aud in configured if aud in presented), None)
