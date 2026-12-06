from ._compat import require_oidc

require_oidc()

# ....................... #

import ssl
import warnings
from datetime import timedelta
from typing import Any, Final, Protocol, final

import attrs
from jwt import InvalidTokenError, PyJWKClientConnectionError, PyJWKClientError, PyJWTError
from jwt.jwks_client import PyJWKClient

from forze.application.contracts.transport import TransportGuard
from forze.base.exceptions import exc
from forze.base.primitives import monotonic

from .._transport import admit_url
from ._cache import MAX_CACHE_TTL
from .discovery import require_https

# ----------------------- #


class SigningKeyProviderPort(Protocol):
    """Resolve a signing key for a JWT, optionally keyed by ``kid`` from the header.

    Allows the verifier to be unit-tested with an in-memory key without touching the
    network. Production deployments wire :class:`JwksKeyProvider` for IdPs that publish a
    standard ``jwks_uri`` (Firebase, Casdoor, generic OIDC).
    """

    def get_signing_key(self, token: str) -> Any: ...  # pragma: no cover


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class StaticKeyProvider(SigningKeyProviderPort):
    """Return the same key for every token (handy for HS256 tests / single-tenant setups)."""

    key: Any
    """The verification key (bytes for HMAC, PEM for RSA/EC)."""

    # ....................... #

    def get_signing_key(self, token: str) -> Any:
        _ = token
        return self.key


# ....................... #

_FETCH_RETRY_INTERVAL: Final = 30.0
"""The longest a failed JWKS fetch holds off the next one, in seconds."""


class _JwksClient(PyJWKClient):
    """A :class:`PyJWKClient` that waits after a failed fetch before it fetches again.

    Meanwhile a lookup the cached key set answers still succeeds, and one that needs a fetch
    fails at once. An expired key set is never served.
    """

    def __init__(self, *, retry_interval: float, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._retry_interval = retry_interval
        self._retry_after: float | None = None

    # ....................... #

    def fetch_data(self) -> Any:
        # PyJWKClient calls this under its client lock, which guards the retry time too.
        if self._retry_after is not None and monotonic() < self._retry_after:
            raise PyJWKClientConnectionError("JWKS fetch is waiting after a failed attempt")

        try:
            return super().fetch_data()

        except (PyJWTError, ValueError) as e:  # unreachable, or a body that is no key set
            self._retry_after = monotonic() + self._retry_interval
            raise PyJWKClientConnectionError("JWKS fetch failed") from e


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class JwksKeyProvider(SigningKeyProviderPort):
    """Fetch and cache JWKS from a URL using :class:`jwt.PyJWKClient`.

    Reads the ``kid`` from the JWT header to pick the right key. Caches on the underlying
    client; instantiate once per IdP issuer. The validated fields cannot be reassigned.
    """

    jwks_uri: str = attrs.field(on_setattr=attrs.setters.frozen)
    """The JWKS URI to fetch the signing keys from: ``https``, or ``http`` on a loopback host."""

    cache_keys: bool | None = None
    """Deprecated, and has no effect: signing keys are always served from the key-set cache,
    which :attr:`cache_ttl` bounds. Passing it warns."""

    cache_ttl: timedelta = attrs.field(
        default=timedelta(seconds=300),
        on_setattr=attrs.setters.frozen,
    )
    """How long a fetched key set is served before it is fetched again, from 1 second to 5
    minutes. A key removed from the JWKS stops resolving within this time. Past it, a JWKS that
    cannot be fetched fails every lookup, and the fetch is retried at most every 30 seconds (or
    every ``cache_ttl``, when shorter)."""

    timeout: timedelta = attrs.field(
        default=timedelta(seconds=10),
        on_setattr=attrs.setters.frozen,
    )
    """HTTP timeout for JWKS fetches."""

    transport_guard: TransportGuard | None = None
    """The guard the key-set leg is admitted with when the client is created, under
    ``forze_identity:jwks``. ``None`` reports and never refuses; the OIDC verifier factory builds
    a provider per scope guard."""

    # Non-init field to lazily create the client.
    _client: PyJWKClient | None = attrs.field(default=None, init=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_https(self.jwks_uri, what="JWKS URI")

        if self.cache_keys is not None:
            warnings.warn(
                "JwksKeyProvider(cache_keys=...) is deprecated and has no effect: signing keys "
                "come from the key-set cache, which cache_ttl bounds; drop the argument",
                DeprecationWarning,
                stacklevel=3,
            )

        if not timedelta(seconds=1) <= self.cache_ttl <= MAX_CACHE_TTL:
            raise exc.configuration(f"Cache TTL must be between 1 second and {MAX_CACHE_TTL}")

        if self.timeout.total_seconds() < 1:
            raise exc.configuration("Timeout must be at least 1 second")

    # ....................... #

    def _require_client(self) -> PyJWKClient:
        if self._client is not None:
            return self._client

        # urllib verifies against the system store, so a policy-built context keeps it.
        context = admit_url(
            self.jwks_uri,
            target="forze_identity:jwks",
            guard=self.transport_guard,
            injected=False,
            driver_default=ssl.create_default_context,
        )
        self._client = _JwksClient(
            ssl_context=context,
            retry_interval=min(self.cache_ttl.total_seconds(), _FETCH_RETRY_INTERVAL),
            uri=self.jwks_uri,
            # Keys come from the key-set cache alone, so `lifespan` bounds every lookup.
            cache_keys=False,
            lifespan=max(1, int(self.cache_ttl.total_seconds())),
            timeout=max(1, int(self.timeout.total_seconds())),
        )

        return self._client

    # ....................... #

    def get_signing_key(self, token: str) -> Any:
        """Get the signing key for the given token."""

        c = self._require_client()

        try:
            return c.get_signing_key_from_jwt(token).key

        except (PyJWKClientError, InvalidTokenError) as e:
            raise exc.authentication(
                "Could not resolve OIDC signing key",
                code="invalid_oidc_signing_key",
            ) from e
