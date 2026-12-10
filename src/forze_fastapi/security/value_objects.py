"""Auth requirement value object for HTTP transport policies."""

import re
from collections.abc import Iterable
from typing import Any, final
from urllib.parse import urlsplit

import attrs

from forze.application.contracts.authn import AuthnSpec
from forze.base.exceptions import exc
from forze.base.primitives import str_frozenset
from forze.base.validators import require_bool_flags

# ----------------------- #

_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE"})
_SECURE_SCHEMES = frozenset({"https", "wss"})
"""RFC 9110 safe methods — no server state change, so no cross-site forgery target."""

OpenApiSecurityScheme = tuple[str, dict[str, Any]]
"""A named OpenAPI ``securityScheme``: ``(scheme name, scheme object)``."""


def _sanitize_scheme_name(value: str) -> str:
    """Coerce a header/cookie name into an OpenAPI security-scheme key.

    Scheme keys are referenced from ``security`` requirements and must match
    ``^[a-zA-Z0-9._-]+$``; header names already mostly do, but anything else
    (whitespace, separators) is replaced so the key stays valid.
    """

    return re.sub(r"[^A-Za-z0-9._-]+", "_", value)


def _with_description(scheme: dict[str, Any], description: str | None) -> dict[str, Any]:
    """Attach the ingress description to a scheme object when one is set."""

    if description:
        scheme["description"] = description

    return scheme


# ....................... #


_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
"""Hosts on which an allowlist entry may name a port range or ``*``."""

_PORT_PATTERN = re.compile(
    r"^(?P<scheme>https?)://(?P<host>\[[^\]]+\]|[^:/\[\]]+):(?P<ports>\*|\d{1,5}-\d{1,5})/?$",
    re.IGNORECASE,
)

_DEFAULT_PORTS = {"http": 80, "https": 443}


@final
@attrs.define(slots=True, frozen=True)
class OriginAllowlist:
    """Browser origins allowed to call with ambient credentials, normalized once.

    An entry is an exact ``scheme://host[:port]`` origin, or — on a loopback host only
    (``localhost``, ``127.0.0.1``, ``::1``) — a port range or any port:
    ``http://localhost:5173-5199``, ``http://localhost:*``. A dev server picks a free port
    from a range; a public host never needs one, and a pattern there would admit every
    service on the machine. Any other wildcard, such as ``https://*.example.com``, is refused.

    A scheme's default port is dropped on both sides, from an entry and from the origin it is
    compared with: ``https://app.example.com:443`` and ``https://app.example.com`` are one
    origin, and a browser sends the second.
    """

    exact: frozenset[str]
    """Normalized exact origins."""

    ranges: tuple[tuple[str, str, int, int], ...]
    """``(scheme, host, first port, last port)`` per loopback pattern."""

    # ....................... #

    @classmethod
    def parse(
        cls, entries: Iterable[str], *, setting: str = "allowed_origins"
    ) -> "OriginAllowlist":
        """Validate and normalize *entries*.

        :raises CoreException: ``configuration`` for an entry that is not an origin, a pattern
            on a non-loopback host, a port range that is empty or out of bounds, or any other
            wildcard (``https://*.example.com``).
        """

        exact: set[str] = set()
        ranges: list[tuple[str, str, int, int]] = []

        for entry in entries:
            if (match := _PORT_PATTERN.match(entry.strip())) is not None:
                host = match["host"].strip("[]").lower()

                if host not in _LOOPBACK_HOSTS:
                    raise exc.configuration(
                        f"{setting} entry {entry!r} names a port pattern on {host!r}; a port "
                        "range or '*' is allowed on a loopback host only",
                    )

                first, last = (
                    (1, 65535)
                    if match["ports"] == "*"
                    else tuple(int(port) for port in match["ports"].split("-"))
                )

                if not 1 <= first <= last <= 65535:
                    raise exc.configuration(
                        f"{setting} entry {entry!r} names an empty or out-of-range port range",
                    )

                ranges.append((match["scheme"].lower(), host, first, last))
                continue

            # `urlsplit` takes `*` as a host character, so `https://*.example` would parse as an
            # exact origin that no browser sends.
            if "*" in entry:
                raise exc.configuration(
                    f"{setting} entry {entry!r} names a wildcard, which is not supported "
                    "outside a loopback port: list each origin",
                )

            normalized = _normalize_origin(entry)
            # Split only once normalization has parsed it: an unmatched bracket raises here.
            parts = urlsplit(entry.strip()) if normalized is not None else None

            # Only scheme and authority: a path, query, fragment or userinfo would be dropped
            # by normalization and silently admit a different origin than the one written.
            if (
                normalized is None
                or parts is None
                or not parts.scheme
                or parts.path not in ("", "/")
                or parts.query
                or parts.fragment
                or "@" in parts.netloc
                or parts.netloc.endswith(":")
            ):
                raise exc.configuration(
                    f"{setting} entry {entry!r} is not a valid scheme://host[:port] origin",
                )

            exact.add(normalized)

        return cls(exact=frozenset(exact), ranges=tuple(ranges))

    # ....................... #

    def allows(self, origin: str) -> bool:
        """Whether *origin* (an ``Origin`` header, or a ``Referer`` URL) is on the list."""

        if _normalize_origin(origin) in self.exact:
            return True

        if not self.ranges or (authority := origin_authority(origin)) is None:
            return False

        scheme = urlsplit(origin.strip()).scheme.lower()
        hostname, port = authority
        port = port if port is not None else _DEFAULT_PORTS.get(scheme)

        return port is not None and any(
            scheme == allowed_scheme and hostname == host and first <= port <= last
            for allowed_scheme, host, first, last in self.ranges
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class CookieCsrf:
    """Server-side CSRF gate for a cookie ingress: origin proof on unsafe methods.

    The outbound carrier's ``SameSite`` is a browser default, not a server guarantee —
    a ``SameSite=None`` deployment, a proxy that strips the attribute, or a
    state-changing route on a nominally safe method reopens the cross-site path. This
    gate runs **before the cookie is read**: on an unsafe method the request must
    prove its origin via the ``Origin`` header (falling back to ``Referer`` for the
    browsers that omit ``Origin`` on same-origin form posts), and that origin must be
    the request's own host or an allowlisted one. Non-browser clients that send
    neither header should authenticate via a header ingress instead — or the
    deployment opts them in with :attr:`allow_missing_origin`.

    Safe methods (GET/HEAD/OPTIONS/TRACE) pass without proof by default: browsers do
    not send ``Origin`` on top-level same-origin navigation, so gating them would
    break every page load that carries the cookie. A route that mutates state on a
    safe method has no browser-compatible CSRF defense — fix the method.
    """

    allowed_origins: frozenset[str] = attrs.field(default=frozenset(), converter=str_frozenset)
    """Cross-origin callers allowed to use the cookie, as exact ``scheme://host[:port]``
    origins (e.g. a SPA on ``https://app.example.com`` calling this API's host), or a port
    range on a loopback host for a dev server (``http://localhost:5173-5199``,
    ``http://localhost:*``; see :class:`OriginAllowlist`). The request's own host passes
    without being listed (see :func:`same_host_origin`), except when the browser marks the
    request ``Sec-Fetch-Site: cross-site``, or the request arrived over ``https`` and the
    origin is not ``https``; an origin listed here passes in those cases too. Entries are
    validated at construction — a malformed origin here would otherwise silently never
    match."""

    allow_missing_origin: bool = False
    """Accept an unsafe request that carries neither ``Origin`` nor ``Referer``.

    Off (default) rejects it: a browser that can be CSRF'd sends at least one of the
    two, so the only callers this refuses are non-browser clients using the cookie —
    which a forged cross-site request cannot distinguish itself from."""

    _allowlist: OriginAllowlist = attrs.field(
        init=False,
        default=attrs.Factory(
            lambda self: OriginAllowlist.parse(self.allowed_origins), takes_self=True
        ),
    )

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_missing_origin")

    # ....................... #

    def rejection(
        self,
        *,
        method: str,
        host: str | None,
        origin: str | None,
        referer: str | None,
        scheme: str | None = None,
        fetch_site: str | None = None,
    ) -> str | None:
        """Why the request fails the gate, or ``None`` when it passes.

        Pure (headers in, verdict out) so the policy is testable without a request.
        *host* is the request's own host header value (``host[:port]``), *scheme* the
        scheme it arrived over and *fetch_site* its ``Sec-Fetch-Site`` header.

        The same-host pass is :func:`same_host_origin`: hostname and port as in ``Host``,
        and the scheme wherever the request shows it.
        """

        if method.upper() in _SAFE_METHODS:
            return None

        source = origin if origin is not None else referer

        if source is None or not source.strip():
            if self.allow_missing_origin:
                return None

            return "the request carries neither an Origin nor a Referer header"

        # A present-but-opaque or malformed origin ("null" from a sandboxed iframe,
        # a nonsense port) is attacker-adjacent input — never treated as missing,
        # never allowed to error out of the gate.
        source_authority = origin_authority(source)

        if source_authority is None:
            return f"the request origin {source.strip()!r} is opaque or malformed"

        if same_host_origin(source, host, scheme=scheme, fetch_site=fetch_site):
            return None

        if self._allowlist.allows(source):
            return None

        return f"the request origin {source.strip()!r} is not this host or an allowed origin"


def same_host_origin(
    source: str,
    host: str | None,
    *,
    scheme: str | None = None,
    fetch_site: str | None = None,
) -> bool:
    """Whether *source*, an ``Origin`` or ``Referer``, names the request's own host.

    Hostname and port must match *host* (the ``Host`` header), with the source scheme's default
    port dropped on both sides: ``Host: app.example:443`` is ``https://app.example``, never
    ``http://app.example``, and any other port matches exactly. The scheme counts wherever the
    request shows it: a browser's ``Sec-Fetch-Site: cross-site`` is never same-host, and a
    request that arrived over ``https`` or ``wss`` takes only an ``https`` source. Behind a
    TLS-terminating proxy the request may read as ``http``, and an ``https`` source still
    passes there.

    The shared same-host contract of the cookie CSRF gate and the realtime WebSocket origin
    check, so the two cannot drift.
    """

    if host is None or (fetch_site or "").strip().lower() == "cross-site":
        return False

    source_scheme = _scheme_of(source)

    if (scheme or "").lower() in _SECURE_SCHEMES and source_scheme != "https":
        return False

    # The source's scheme decides the default port on both sides: the request's own scheme
    # may read `http` behind a TLS-terminating proxy, which may also rewrite `Host` to
    # `app.example:443`.
    default_port = _DEFAULT_PORTS.get(source_scheme)
    authority = _without_port(origin_authority(source), default_port)

    return authority is not None and authority == _without_port(
        origin_authority(f"//{host}"), default_port
    )


def _without_port(
    authority: tuple[str, int | None] | None, port: int | None
) -> tuple[str, int | None] | None:
    """*authority* with its port dropped when it is *port*."""

    if authority is None or authority[1] != port:
        return authority

    return authority[0], None


def _scheme_of(value: str) -> str:
    """The lowercased scheme of *value*, or ``""`` when it does not parse."""

    try:
        return urlsplit(value.strip()).scheme.lower()
    except ValueError:
        return ""


def origin_authority(value: str) -> tuple[str, int | None] | None:
    """``(hostname, port)`` of an origin/URL/authority string, lowercased — or ``None``
    when the string does not parse (unmatched ``[`` brackets fail ``urlsplit`` itself),
    there is no hostname, or the port is malformed/out-of-range (``urlsplit``'s
    ``port`` raises ``ValueError`` there; a forged header must read as non-matching,
    never as a server error).

    The authority half of :func:`same_host_origin`."""

    try:
        parts = urlsplit(value.strip())
        hostname, port = parts.hostname, parts.port
    except ValueError:
        return None

    if hostname is None:
        return None

    return hostname, port


def _normalize_origin(value: str) -> str | None:
    """``scheme://host[:port]`` with the scheme/host lowercased, any path dropped
    (a ``Referer`` carries a full URL; comparing origins must ignore its path) and the
    scheme's default port dropped (a browser serializes an origin without it), or
    ``None`` for an unparseable value — which then matches nothing."""

    authority = origin_authority(value)

    if authority is None:
        return None

    hostname, port = authority
    scheme = urlsplit(value.strip()).scheme.lower()

    # An IPv6 host keeps its brackets: without them `[a::5:1]` and `[a::5]:1` read the same.
    host = f"[{hostname}]" if ":" in hostname else hostname

    return f"{scheme}://{host}" + (
        f":{port}" if port is not None and port != _DEFAULT_PORTS.get(scheme) else ""
    )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True, repr=False)
class CookieTokenAuthn:
    """Authentication ingress method for cookie-based token authentication."""

    authn_spec: AuthnSpec
    """Authentication spec to dispatch through."""

    cookie_name: str
    """Cookie name carrying the access token."""

    scheme: str = "Bearer"
    """Scheme label stored on :class:`AccessTokenCredentials`."""

    required: bool = False
    """Whether a missing cookie should raise :class:`AuthenticationError`, even when another
    ingress would authenticate the request. To require *some* credential, use
    :attr:`AuthnRequirement.required` instead."""

    csrf: CookieCsrf | None = attrs.field(factory=CookieCsrf)
    """Server-side CSRF gate, **on by default** (see :class:`CookieCsrf`): an unsafe
    method must prove a same-host or allowlisted origin before the cookie is read.
    Cookie-mode ``/refresh`` applies the same gate to the refresh cookie when this
    ingress reads the carrier's access cookie. ``None`` disables it for both — a
    declared decision that the deployment brings its own CSRF defense (a
    double-submit token), not just the carrier's ``SameSite``. Under
    :class:`~forze_fastapi.middlewares.SecurityContextMiddleware`, the cookie stays gated,
    on ``/refresh`` too, when another ingress reading the same cookie declares a gate."""

    description: str | None = None
    """Human-readable description of the ingress method (informational only)."""

    # ....................... #

    def openapi_scheme(self) -> OpenApiSecurityScheme:
        """Project this ingress onto an OpenAPI ``securityScheme``.

        A cookie-borne token has no native OpenAPI bearer shape, so it is
        represented as an ``apiKey`` carried ``in: cookie`` (the conventional
        encoding).
        """

        name = f"cookieToken_{_sanitize_scheme_name(self.cookie_name)}"

        return name, _with_description(
            {"type": "apiKey", "in": "cookie", "name": self.cookie_name},
            self.description,
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True, repr=False)
class HeaderTokenAuthn:
    """Authentication ingress method for header-based token authentication."""

    authn_spec: AuthnSpec
    """Authentication spec to dispatch through."""

    header_name: str
    """Header name carrying the bearer token."""

    required: bool = False
    """Whether a missing header should raise :class:`AuthenticationError`, even when another
    ingress would authenticate the request. To require *some* credential, use
    :attr:`AuthnRequirement.required` instead."""

    description: str | None = None
    """Human-readable description of the ingress method (informational only)."""

    # ....................... #

    def openapi_scheme(self) -> OpenApiSecurityScheme:
        """Project this ingress onto an OpenAPI ``securityScheme``.

        A token on the ``Authorization`` header is the standard HTTP ``bearer``
        scheme; a token on any other header is an ``apiKey`` carried in that
        header.
        """

        if self.header_name.lower() == "authorization":
            return "bearerAuth", _with_description(
                {"type": "http", "scheme": "bearer"},
                self.description,
            )

        name = f"tokenHeader_{_sanitize_scheme_name(self.header_name)}"

        return name, _with_description(
            {"type": "apiKey", "in": "header", "name": self.header_name},
            self.description,
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True, repr=False)
class HeaderApiKeyAuthn:
    """Authentication ingress method for header-based API key authentication."""

    authn_spec: AuthnSpec
    """Authentication spec to dispatch through."""

    header_name: str
    """Header name carrying the API key."""

    required: bool = False
    """Whether a missing header should raise :class:`AuthenticationError`, even when another
    ingress would authenticate the request. To require *some* credential, use
    :attr:`AuthnRequirement.required` instead."""

    description: str | None = None
    """Human-readable description of the ingress method (informational only)."""

    # ....................... #

    def openapi_scheme(self) -> OpenApiSecurityScheme:
        """Project this ingress onto an OpenAPI ``apiKey`` security scheme."""

        name = f"apiKey_{_sanitize_scheme_name(self.header_name)}"

        return name, _with_description(
            {"type": "apiKey", "in": "header", "name": self.header_name},
            self.description,
        )


# ....................... #

AuthnIngress = CookieTokenAuthn | HeaderTokenAuthn | HeaderApiKeyAuthn
"""Authentication ingress methods."""

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True, repr=False)
class AuthnRequirement:
    """Authentication requirements."""

    ingress: tuple[AuthnIngress, ...]
    """Authentication ingress methods."""

    required: bool = True
    """Refuse a request that no ingress authenticates (``401 auth_required``) — on by default.

    Otherwise such a request binds no identity, and a route with no ``AuthnRequired`` hook (a
    hand-written route, say) serves it anonymously. List the routes that exist without an
    identity — login, refresh, a public page — in the middleware's ``anonymous_paths``, and
    probes in its ``bypass_paths``. A CORS preflight (``OPTIONS`` with ``Origin`` and
    ``Access-Control-Request-Method``) carries no credential and is not refused; it is a CORS
    layer's to answer — without one, it reaches a hand-written ``OPTIONS`` route with no
    identity bound. ``False`` binds an identity when one is presented and leaves enforcement
    to the operation hooks.

    Unlike an ingress's own ``required``, which refuses when *that* ingress's credential is
    missing even if another ingress would authenticate the request, this asks only that one
    of them does."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "required")

        if not self.ingress:
            raise exc.internal("At least one ingress method should be provided")
