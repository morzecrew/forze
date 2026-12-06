"""Cookie carrier for authn tokens — the Set-Cookie half of cookie-mode sessions.

:class:`CookieTokenAuthn` reads an access token *inbound*; this is its outbound
twin: one declared policy object that **sets** the cookies on login/refresh,
**clears** them on logout, **reads** the refresh token back on refresh, and strips
token strings from response bodies (the OAuth2-shaped body keeps scheme + lifetime,
so cookie clients still learn how long the credential is valid — exactly the split
:class:`~forze_kits.aggregates.authn.AuthnTokenResponseDTO` documents).

Wire it into :func:`~forze_fastapi.routes.attach_authn_routes` via ``cookies=`` (and
into :func:`~forze_fastapi.routes.attach_tenancy_routes`, whose tenant switch re-mints the
session) and point :class:`CookieTokenAuthn`'s ``cookie_name`` at :attr:`access_cookie`. Scope
the two cookies with :attr:`access_path` / :attr:`refresh_path` (e.g. access →
``/api``, refresh → ``/api/auth``, every authn route) so the refresh token never rides
ordinary API requests — and pair the login, refresh and logout paths with the security
middleware's ``anonymous_paths``, or a stale access cookie 401s the very route that
replaces or ends it. Logout revokes the session from the access cookie or, without one,
the refresh cookie, so the refresh cookie's path must cover the logout route;
:func:`~forze_fastapi.middlewares.check_authn_cookie_paths` refuses either mistake at
startup.

Both cookies are refused, loudly, when a browser would drop them: a name and value over
:data:`MAX_COOKIE_BYTES`, or an ML-DSA access token at any size.
"""

from forze_fastapi._compat import require_fastapi

require_fastapi()

# ....................... #

import base64
import json
from typing import Final, Literal, final

import attrs
from fastapi import Request, Response

from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags
from forze_kits.aggregates.authn import AuthnTokenResponseDTO

# ----------------------- #

__all__ = ["MAX_COOKIE_BYTES", "AuthnCookieCarrier"]

MAX_COOKIE_BYTES: Final = 4096
"""The longest name plus value a cookie may have, in bytes. A browser drops a longer cookie
without telling the server, and every request after it is anonymous."""


def _check_size(name: str, value: str) -> None:
    if len(name.encode()) + len(value.encode()) > MAX_COOKIE_BYTES:
        raise exc.configuration(
            f"The {name!r} cookie is longer than {MAX_COOKIE_BYTES} bytes with its name, so a "
            "browser would drop it",
            code="authn_cookie_too_large",
        )


def _check_suite(name: str, value: str) -> None:
    """Refuse an ML-DSA access token, which does not fit a cookie at ML-DSA-65 and leaves too
    little room for claims at ML-DSA-44, and a compact JWS whose header cannot be read. A value
    that is not three dot-separated segments carries no header and is not read."""

    segments = value.split(".")

    if len(segments) != 3:
        return

    try:
        head = segments[0]
        header = json.loads(base64.urlsafe_b64decode(head + "=" * (-len(head) % 4)))

    except (ValueError, RecursionError):  # binascii.Error and UnicodeDecodeError included
        header = None

    alg = header.get("alg") if isinstance(header, dict) else None  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]

    if not isinstance(alg, str) or alg.startswith("ML-DSA"):
        raise exc.configuration(
            f"The {name!r} cookie would carry an access token whose suite cannot ride a "
            "cookie: send ML-DSA tokens in the Authorization header, and browsers a "
            "classical one",
            code="authn_cookie_suite_refused",
        )


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class AuthnCookieCarrier:
    """Set / rotate / clear authn token cookies, and strip tokens from bodies.

    Cookies are ``HttpOnly`` always (a script-readable session token defeats the
    point of cookie mode) and ``Secure`` by default. ``Max-Age`` comes from the
    token response's own lifetimes (``access_expires_in`` / ``refresh_expires_in``);
    a token without a known lifetime becomes a session cookie.

    **CSRF posture.** Two independent layers. Outbound, the default
    ``samesite="lax"`` (or ``"strict"``) keeps browsers from attaching these
    cookies to cross-site requests. Inbound, a
    :class:`~forze_fastapi.security.CookieCsrf` gate (on by default) requires an
    unsafe request using either cookie to prove a same-host or allowlisted origin:
    :class:`CookieTokenAuthn` applies it when the access cookie is read,
    and ``/login``, ``/logout``, ``/refresh`` and the tenant switch apply the same
    ingress's gate to every request (the default gate when no ``CookieTokenAuthn`` reads
    :attr:`access_cookie`).
    It is the server-side check that still holds when a proxy strips ``SameSite``
    or a ``samesite="none"`` deployment relies on it; list your cross-origin
    frontends in its ``allowed_origins``. ``csrf=None`` opts out of all of them only
    when every ``CookieTokenAuthn`` reading the access cookie declares it. The carrier
    still ships no double-submit token: a token needs an issuance surface (a page or
    bootstrap route) that the authn routes do not own.
    """

    access_cookie: str = "forze_access"
    """Access-token cookie name — point :class:`CookieTokenAuthn` at the same name."""

    refresh_cookie: str = "forze_refresh"
    """Refresh-token cookie name."""

    access_path: str = "/"
    """Path scope of the access cookie (e.g. ``/api``)."""

    refresh_path: str = "/"
    """Path scope of the refresh cookie. Scope it to the authn routes (e.g. ``/auth``) so
    the long-lived credential never rides ordinary API calls, and covers logout, which
    revokes from it once the access cookie has expired. The browser then sends it to every
    authn route under that path; only refresh and logout read it."""

    domain: str | None = None
    """Cookie ``Domain``; ``None`` = host-only."""

    secure: bool = True
    """``Secure`` flag — HTTPS-only cookies. Disable only for local development."""

    samesite: Literal["lax", "strict", "none"] = "lax"
    """``SameSite`` policy. ``"none"`` requires ``secure=True`` (browsers enforce it)."""

    strip_body_tokens: bool = True
    """Remove token strings from the response body once they ride cookies. The body
    keeps ``access_token_type`` and the ``*_expires_in`` lifetimes."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "secure", "strip_body_tokens")

        if self.samesite == "none" and not self.secure:
            raise exc.configuration(
                "SameSite=None cookies require secure=True — browsers refuse them "
                "over plain HTTP, which would silently drop the session.",
            )

    # ....................... #

    def apply(self, response: Response, tokens: AuthnTokenResponseDTO) -> AuthnTokenResponseDTO:
        """Set (or rotate) both cookies from a token response; return the body to send.

        Called on login, refresh **and** the tenant switch — a rotated refresh token
        overwrites its cookie, which is what makes single-use rotation work in cookie mode.

        :raises CoreException: ``configuration``, before either cookie is set, naming the
            cookie and never its value: ``authn_cookie_suite_refused`` for an access token
            whose header names an ML-DSA ``alg`` or cannot be read; ``authn_cookie_too_large``
            for a cookie whose name and value pass :data:`MAX_COOKIE_BYTES`.
        """

        if tokens.access_token is not None:
            _check_suite(self.access_cookie, tokens.access_token)
            _check_size(self.access_cookie, tokens.access_token)

        if tokens.refresh_token is not None:
            _check_size(self.refresh_cookie, tokens.refresh_token)

        if tokens.access_token is not None:
            response.set_cookie(
                key=self.access_cookie,
                value=tokens.access_token,
                max_age=tokens.access_expires_in,
                path=self.access_path,
                domain=self.domain,
                secure=self.secure,
                httponly=True,
                samesite=self.samesite,
            )

        if tokens.refresh_token is not None:
            response.set_cookie(
                key=self.refresh_cookie,
                value=tokens.refresh_token,
                max_age=tokens.refresh_expires_in,
                path=self.refresh_path,
                domain=self.domain,
                secure=self.secure,
                httponly=True,
                samesite=self.samesite,
            )

        if not self.strip_body_tokens:
            return tokens

        # nosec B105 — these are field NAMES being cleared to None (the opposite of a
        # hardcoded credential: the tokens are REMOVED from the body).
        return tokens.model_copy(
            update={"access_token": None, "refresh_token": None}  # nosec B105
        )

    # ....................... #

    def clear(self, response: Response) -> None:
        """Expire both cookies — the logout half of the carrier.

        The delete must repeat the scoping attributes (path/domain) or browsers
        treat it as a *different* cookie and keep the credential alive.
        """

        response.delete_cookie(
            key=self.access_cookie,
            path=self.access_path,
            domain=self.domain,
            secure=self.secure,
            httponly=True,
            samesite=self.samesite,
        )
        response.delete_cookie(
            key=self.refresh_cookie,
            path=self.refresh_path,
            domain=self.domain,
            secure=self.secure,
            httponly=True,
            samesite=self.samesite,
        )

    # ....................... #

    def read_refresh(self, request: Request) -> str | None:
        """The refresh token from its cookie, or ``None`` when absent."""

        return request.cookies.get(self.refresh_cookie) or None
