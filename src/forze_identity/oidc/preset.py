"""OIDC IdP preset configuration and verifier factory."""

from collections.abc import Iterable, Sequence
from datetime import timedelta
from typing import Any, Self, final
from urllib.parse import urlsplit

import attrs
import httpx

from forze.application.contracts.authn import AuthnSpec, TokenVerifierPort
from forze.application.contracts.crypto import CryptoEvidence, CryptoPurpose, Limitation, SuiteId
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    transport_guard_of,
)
from forze.application.execution import ExecutionContext
from forze.base.crypto import SUITE_CATALOGUE
from forze.base.exceptions import exc
from forze.base.primitives import str_tuple
from forze.base.validators import require_bool_flags

from .claims import OidcClaimMapper
from .discovery import OidcProviderMetadata, fetch_oidc_configuration, require_https
from .keys import JwksKeyProvider
from .verifier import OidcTokenVerifier

# ----------------------- #


def _hosts(value: Iterable[str] | None) -> frozenset[str] | str | None:
    """A collection of host names as a lowercase set; a bare string is kept, for
    :meth:`OidcIdpPreset.__attrs_post_init__` to refuse as one host spelled wrong."""

    if value is None or isinstance(value, str):
        return value

    return frozenset(h.lower() if isinstance(h, str) else h for h in value)  # pyright: ignore[reportUnnecessaryIsInstance]


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class OidcIdpPreset:
    """Frozen OIDC discovery parameters for a single IdP."""

    issuer: str
    """Required ``iss`` claim value."""

    jwks_uri: str
    """JWKS URL for signature verification: ``https``, or ``http`` on a loopback host."""

    audience: str | Sequence[str]
    """Required ``aud`` value(s) — typically your OAuth client id."""

    algorithms: Sequence[str] = attrs.field(factory=lambda: ("RS256",), converter=str_tuple)
    """Allowed JWS algorithms, copied when the preset is built, so the verifiers and the crypto
    evidence read one list."""

    tenant_claim: str | None = attrs.field(default=None)
    """Optional claim mapped to ``issuer_tenant_hint``."""

    leeway: timedelta = attrs.field(default=timedelta(seconds=10))
    """Clock-skew leeway for JWT validation."""

    require_nonce: bool = attrs.field(default=False)
    """When ``True``, reject an ``id_token`` with no ``nonce`` claim (presence-only).

    Off by default. Forwarded to :attr:`OidcTokenVerifier.require_nonce`; value binding
    to the per-request nonce stays the callback handler's job (see that field's docs)."""

    claim_mapper: OidcClaimMapper | None = attrs.field(default=None)
    """Claim mapper for the verifier, for ``email`` / ``roles`` / ``groups`` extraction. When
    set, put the tenant claim on it rather than on :attr:`tenant_claim`."""

    metadata: OidcProviderMetadata | None = attrs.field(default=None)
    """The discovery document this preset was built from (see :meth:`from_issuer`), kept for
    the introspection and token endpoints it advertises."""

    allowed_endpoint_hosts: frozenset[str] | None = attrs.field(default=None, converter=_hosts)
    """The hosts the preset's endpoints may sit on: :attr:`jwks_uri` and every endpoint in
    :attr:`metadata`, whether configured or discovered. Compared without case and without the
    port; a subdomain is another host. ``None``, the default, allows any host, since IdPs
    commonly serve keys from another host than the issuer."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "require_nonce")

        require_https(self.jwks_uri, what="JWKS URI")

        if self.leeway.total_seconds() <= 0:
            raise exc.configuration("Leeway must be positive")

        if self.claim_mapper is not None and self.tenant_claim is not None:
            raise exc.configuration(
                "Set tenant_claim on the claim_mapper, not on the preset: with both set, "
                "one would be silently ignored",
            )

        if self.metadata is not None and self.metadata.issuer != self.issuer:
            raise exc.configuration("Preset metadata belongs to a different issuer")

        self._check_endpoint_hosts()

    def _check_endpoint_hosts(self) -> None:
        allowed = self.allowed_endpoint_hosts

        if allowed is None:
            return

        if isinstance(allowed, str) or not all(isinstance(h, str) and h for h in allowed):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise exc.configuration(
                "allowed_endpoint_hosts takes a collection of host names, not one string",
            )

        endpoints: list[tuple[str, str | None]] = [("jwks_uri", self.jwks_uri)]

        if self.metadata is not None:
            endpoints += [
                ("jwks_uri", self.metadata.jwks_uri),
                ("introspection_endpoint", self.metadata.introspection_endpoint),
                ("token_endpoint", self.metadata.token_endpoint),
                ("userinfo_endpoint", self.metadata.userinfo_endpoint),
            ]

        # A URL is never echoed, as require_https does not: it is named by its field.
        for name, url in endpoints:
            if url is None:
                continue

            try:
                parts = urlsplit(url)
                host = parts.hostname
                _ = parts.port  # read lazily: a malformed port raises only here

            except ValueError as error:
                raise exc.configuration(f"The OIDC {name} is not a parseable URL") from error

            if host not in allowed:
                raise exc.configuration(
                    f"The OIDC {name} is on a host outside allowed_endpoint_hosts",
                )

    # ....................... #

    @classmethod
    async def from_issuer(
        cls,
        issuer: str,
        *,
        audience: str | Sequence[str],
        timeout: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,
        transport_guard: TransportGuard | None = None,
        **overrides: Any,
    ) -> Self:
        """Build a preset from the issuer's discovery document.

        A construction-time call — run it at startup, never per request. Fills
        :attr:`jwks_uri` and :attr:`metadata`; the remaining fields come from *overrides*
        (``algorithms``, ``claim_mapper``, ``leeway``, …). See
        :func:`~forze_identity.oidc.fetch_oidc_configuration` for what is validated.

        :param issuer: The issuer URL exactly as tokens carry it in ``iss``.
        :param audience: Required ``aud`` value(s).
        :param timeout: Discovery request timeout in seconds.
        :param transport: Optional httpx transport (inject a mock in tests).
        :param transport_guard: The guard the discovery leg is admitted with; ``None`` reports.
        :param overrides: Further preset fields.
        :returns: The preset.
        :raises CoreException: When discovery fails or the document is refused.
        """

        metadata = await fetch_oidc_configuration(
            issuer, timeout=timeout, transport=transport, transport_guard=transport_guard
        )

        return cls(
            issuer=metadata.issuer,
            jwks_uri=metadata.jwks_uri,
            audience=audience,
            metadata=metadata,
            **overrides,
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ConfigurableOidcIdpVerifier:
    """Build :class:`OidcTokenVerifier` from a frozen :class:`OidcIdpPreset`.

    The verifier — and its :class:`JwksKeyProvider` — is built **once** per scope guard and
    reused for every call under it, so the JWKS cache (and its ``PyJWKClient``) spans requests,
    while each guard admits and configures a key-set client of its own. Rebuilding it per
    verification would discard the cache and turn every token-auth'd request into an outbound
    JWKS fetch (an amplifier against the IdP). Wire this factory once (the
    ``TokenVerifierPort`` provider); do not reconstruct it per request.
    """

    preset: OidcIdpPreset
    """Issuer, JWKS URI, and audience policy."""

    # ....................... #

    _verifiers: dict[TransportGuard, OidcTokenVerifier] = attrs.field(
        init=False,
        repr=False,
        default=attrs.Factory(
            lambda self: {DEFAULT_TRANSPORT_GUARD: self._build_verifier(DEFAULT_TRANSPORT_GUARD)},
            takes_self=True,
        ),
    )
    """The verifier built from :attr:`preset` for each scope guard, reused across its calls.
    The default guard's is built at construction, so a bad preset fails at wiring."""

    # ....................... #

    def _build_verifier(  # pyright: ignore[reportUnusedFunction]
        self, guard: TransportGuard
    ) -> OidcTokenVerifier:
        return OidcTokenVerifier(
            key_provider=JwksKeyProvider(jwks_uri=self.preset.jwks_uri, transport_guard=guard),
            algorithms=tuple(self.preset.algorithms),
            audience=self.preset.audience,
            issuer=self.preset.issuer,
            enforce_issuer_and_audience=True,
            leeway=self.preset.leeway,
            require_nonce=self.preset.require_nonce,
            claim_mapper=(
                self.preset.claim_mapper
                if self.preset.claim_mapper is not None
                else OidcClaimMapper(tenant_claim=self.preset.tenant_claim)
            ),
        )

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """Crypto evidence for the IdP's tokens, ``oidc.<issuer>``, one record per configured
        algorithm: what this verifier accepts, never what the IdP signs with, which it alone
        chooses.

        An asymmetric algorithm is ``signature`` under its ``jws/`` suite when catalogued. An
        HMAC one is ``mac`` and ``unobservable``, since its key is not seen here. Every record
        carries ``not_enforced`` while :attr:`OidcIdpPreset.allowed_endpoint_hosts` is unset,
        as nothing then bounds where the keys are fetched from.
        """

        unbounded: frozenset[Limitation] = (
            frozenset({"not_enforced"})
            if self.preset.allowed_endpoint_hosts is None
            else frozenset()
        )
        records: list[CryptoEvidence] = []

        for algorithm in self.preset.algorithms:
            suite = SuiteId(f"jws/{algorithm.lower()}")
            mac = algorithm.startswith("HS")
            hidden: frozenset[Limitation] = frozenset({"unobservable"}) if mac else frozenset()
            records.append(
                CryptoEvidence(
                    component=f"oidc.{self.preset.issuer}",
                    purpose=CryptoPurpose.MAC if mac else CryptoPurpose.SIGNATURE,
                    implementation=OidcTokenVerifier.__qualname__,
                    configured_suite=suite if suite in SUITE_CATALOGUE and not mac else None,
                    parameters={"algorithm": suite},
                    limitations=unbounded | hidden,
                )
            )

        return tuple(records)

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: AuthnSpec,
    ) -> TokenVerifierPort:
        _ = spec
        guard = transport_guard_of(ctx.deps)
        verifier = self._verifiers.get(guard)

        if verifier is None:
            verifier = self._verifiers.setdefault(guard, self._build_verifier(guard))

        return verifier
