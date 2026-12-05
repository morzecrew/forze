"""The cookie ingress's server-side CSRF gate (:class:`CookieCsrf`).

The contract: an unsafe request may authenticate with the ambient cookie only after
proving a same-host or allowlisted origin — independent of the outbound carrier's
``SameSite``, which a proxy or a ``SameSite=None`` deployment can void. The gate fires
only when the cookie is present, so header-authenticated non-browser clients are never
refused by it.
"""

from __future__ import annotations

from uuid import NAMESPACE_URL, uuid5

import pytest
from fastapi import Request

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnIdentity,
    AuthnResult,
    AuthnSpec,
)
from forze.application.execution import Deps, ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind
from forze_fastapi.security import CookieCsrf, CookieTokenAuthn, resolve_authn_ingress
from forze_fastapi.security.resolvers import COOKIE_CSRF_SCOPE_KEY, cookie_csrf_gates
from forze_fastapi.security.value_objects import same_host_origin
from tests.support.execution_context import context_from_deps

# ----------------------- #

_TOKEN_SPEC = AuthnSpec(name="auth", enabled_methods=frozenset({"token"}))


class _TokenAuthPort:
    async def authenticate_with_password(self, credentials: object) -> AuthnResult | None:
        return None

    async def authenticate_with_token(
        self,
        credentials: AccessTokenCredentials,
    ) -> AuthnResult | None:
        return AuthnResult(
            identity=AuthnIdentity(principal_id=uuid5(NAMESPACE_URL, credentials.token))
        )

    async def authenticate_with_api_key(self, credentials: object) -> AuthnResult | None:
        return None


class _TokenAuthFactory:
    def __call__(self, ctx: ExecutionContext, spec: AuthnSpec) -> _TokenAuthPort:
        return _TokenAuthPort()


def _ctx() -> ExecutionContext:
    from forze.application.contracts.authn import AuthnDepKey

    return context_from_deps(Deps.plain({AuthnDepKey: _TokenAuthFactory()}))


def _request(
    *,
    method: str = "POST",
    cookie: str | None = "sid=cookie-token",
    host: str | None = "app.example.com",
    origin: str | None = None,
    referer: str | None = None,
    scheme: str = "http",
    fetch_site: str | None = None,
) -> Request:
    headers: list[tuple[bytes, bytes]] = []

    if fetch_site is not None:
        headers.append((b"sec-fetch-site", fetch_site.encode()))

    if cookie is not None:
        headers.append((b"cookie", cookie.encode()))
    if host is not None:
        headers.append((b"host", host.encode()))
    if origin is not None:
        headers.append((b"origin", origin.encode()))
    if referer is not None:
        headers.append((b"referer", referer.encode()))

    return Request(
        {"type": "http", "scheme": scheme, "path": "/", "method": method, "headers": headers}
    )


_DEFAULT_GATE = CookieCsrf()


def _ingress(csrf: CookieCsrf | None = _DEFAULT_GATE) -> CookieTokenAuthn:
    return CookieTokenAuthn(authn_spec=_TOKEN_SPEC, cookie_name="sid", csrf=csrf)


# ....................... #


class TestCookieCsrfPolicy:
    """The pure verdict: headers in, refusal (or None) out."""

    def test_safe_methods_never_require_proof(self) -> None:
        policy = CookieCsrf()

        for method in ("GET", "HEAD", "OPTIONS", "TRACE", "get"):
            assert (
                policy.rejection(method=method, host="a.example", origin=None, referer=None)
                is None
            )

    def test_unsafe_cross_origin_is_refused(self) -> None:
        refusal = CookieCsrf().rejection(
            method="POST",
            host="app.example.com",
            origin="https://evil.example.net",
            referer=None,
        )

        assert refusal is not None and "evil.example.net" in refusal

    def test_unsafe_same_host_origin_passes(self) -> None:
        policy = CookieCsrf()

        assert (
            policy.rejection(
                method="POST",
                host="app.example.com",
                origin="https://app.example.com",
                referer=None,
            )
            is None
        )
        # A same-origin request serializes host AND port identically in Origin and
        # Host; the scheme is not compared (unknowable behind a TLS-terminating proxy).
        assert (
            policy.rejection(
                method="DELETE",
                host="app.example.com:8443",
                origin="https://app.example.com:8443",
                referer=None,
            )
            is None
        )

    def test_same_hostname_different_port_is_not_same_origin(self) -> None:
        # An attacker page on another port of the same hostname must not ride the
        # cookie: the same-host comparison is (hostname, port), not hostname alone.
        policy = CookieCsrf()

        assert (
            policy.rejection(
                method="POST",
                host="app.example.com",
                origin="https://app.example.com:8080",
                referer=None,
            )
            is not None
        )
        assert (
            policy.rejection(
                method="POST",
                host="app.example.com:8443",
                origin="https://app.example.com",
                referer=None,
            )
            is not None
        )

    def test_subdomain_is_not_same_host(self) -> None:
        assert (
            CookieCsrf().rejection(
                method="POST",
                host="app.example.com",
                origin="https://evil.app.example.com",
                referer=None,
            )
            is not None
        )

    def test_malformed_origin_port_is_refused_not_a_server_error(self) -> None:
        # ``urlsplit(...).port`` raises ValueError on the port forms, and
        # ``urlsplit`` itself raises on an unmatched bracket — a forged header
        # must come back as a 403 refusal either way, never propagate as a 500.
        policy = CookieCsrf(allow_missing_origin=True)

        for source in (
            "https://app.example.com:abc",
            "https://app.example.com:99999999",
            "https://[::1",  # unmatched bracket fails urlsplit itself
            "https://[evil",
        ):
            refusal = policy.rejection(
                method="POST", host="app.example.com", origin=source, referer=None
            )
            assert refusal is not None and "malformed" in refusal

    def test_malformed_allowlist_entry_fails_at_construction(self) -> None:
        for bad in (
            "app.example.com",  # no scheme, parses as a path — no hostname
            "//spa.example.com",  # authority without a scheme
            "https://spa.example.com:abc",  # malformed port
            "https://[::1",  # unmatched bracket — urlsplit itself raises
            "null",
        ):
            with pytest.raises(CoreException, match="allowed_origins"):
                CookieCsrf(allowed_origins={bad})

    def test_referer_falls_back_when_origin_absent(self) -> None:
        policy = CookieCsrf()

        assert (
            policy.rejection(
                method="POST",
                host="app.example.com",
                origin=None,
                referer="https://app.example.com/account/settings",
            )
            is None
        )
        assert (
            policy.rejection(
                method="POST",
                host="app.example.com",
                origin=None,
                referer="https://evil.example.net/attack.html",
            )
            is not None
        )

    def test_origin_present_wins_over_referer(self) -> None:
        # A cross-site Origin with a spoofed-looking Referer must still be refused.
        assert (
            CookieCsrf().rejection(
                method="POST",
                host="app.example.com",
                origin="https://evil.example.net",
                referer="https://app.example.com/",
            )
            is not None
        )

    def test_allowlisted_origin_passes_exactly(self) -> None:
        policy = CookieCsrf(allowed_origins={"https://spa.example.com"})

        assert (
            policy.rejection(
                method="POST",
                host="api.example.com",
                origin="https://spa.example.com",
                referer=None,
            )
            is None
        )
        # The allowlist is exact full origins — scheme and port count.
        assert (
            policy.rejection(
                method="POST",
                host="api.example.com",
                origin="http://spa.example.com",
                referer=None,
            )
            is not None
        )

    def test_missing_origin_refused_by_default_and_optable(self) -> None:
        strict = CookieCsrf()
        lenient = CookieCsrf(allow_missing_origin=True)

        assert (
            strict.rejection(method="POST", host="a.example", origin=None, referer=None)
            is not None
        )
        assert (
            lenient.rejection(method="POST", host="a.example", origin=None, referer=None) is None
        )

    def test_null_origin_is_refused_not_treated_as_missing(self) -> None:
        # "Origin: null" (sandboxed iframe, data: redirect) is attacker-adjacent —
        # allow_missing_origin must NOT wave it through.
        assert (
            CookieCsrf(allow_missing_origin=True).rejection(
                method="POST", host="a.example", origin="null", referer=None
            )
            is not None
        )


# ....................... #


class TestSameHostScheme:
    """The same-host pass counts the scheme wherever the request shows it."""

    def test_a_secure_request_refuses_a_plain_origin_from_its_own_host(self) -> None:
        policy = CookieCsrf()

        for origin, referer in (("http://app.example.com", None), (None, "http://app.example.com/p")):
            assert (
                policy.rejection(
                    method="POST",
                    host="app.example.com",
                    origin=origin,
                    referer=referer,
                    scheme="https",
                )
                is not None
            )

    def test_an_unparseable_origin_on_a_secure_request_is_refused_not_raised(self) -> None:
        assert not same_host_origin("https://[app.example.com", "app.example.com", scheme="https")

    def test_a_cross_site_fetch_is_never_same_host(self) -> None:
        policy = CookieCsrf()
        verdicts = {
            site: policy.rejection(
                method="POST",
                host="app.example.com",
                origin="http://app.example.com",
                referer=None,
                fetch_site=site,
            )
            for site in ("cross-site", "Cross-Site", "same-origin", None)
        }

        assert verdicts["cross-site"] is not None
        assert verdicts["Cross-Site"] is not None
        assert verdicts["same-origin"] is None
        assert verdicts[None] is None

    def test_a_secure_origin_behind_a_plain_proxy_hop_still_passes(self) -> None:
        assert (
            CookieCsrf().rejection(
                method="POST",
                host="app.example.com",
                origin="https://app.example.com",
                referer=None,
                scheme="http",
                fetch_site="same-origin",
            )
            is None
        )

    def test_a_listed_plain_origin_passes_a_secure_request(self) -> None:
        assert (
            CookieCsrf(allowed_origins=["http://app.example.com"]).rejection(
                method="POST",
                host="app.example.com",
                origin="http://app.example.com",
                referer=None,
                scheme="https",
            )
            is None
        )

    @pytest.mark.parametrize(
        ("source", "host", "scheme"),
        [
            ("https://app.example.com", "app.example.com:443", None),
            ("https://app.example.com", "app.example.com:443", "https"),
            ("https://app.example.com", "app.example.com:443", "http"),
            ("http://app.example.com", "app.example.com:80", None),
            ("http://app.example.com", "app.example.com:80", "http"),
            ("https://app.example.com:443/p", "app.example.com", "https"),
            ("https://[::1]", "[::1]:443", "https"),
            ("https://app.example.com:8443", "app.example.com:8443", "https"),
        ],
    )
    def test_a_default_port_on_either_side_is_the_same_host(
        self, source: str, host: str, scheme: str | None
    ) -> None:
        assert same_host_origin(source, host, scheme=scheme)

    @pytest.mark.parametrize(
        ("source", "host", "scheme"),
        [
            # Another scheme's default port is a port like any other.
            ("http://app.example.com", "app.example.com:443", None),
            ("http://app.example.com", "app.example.com:443", "http"),
            ("https://app.example.com", "app.example.com:80", None),
            ("http://app.example.com:443", "app.example.com", None),
            ("http://app.example.com:443", "app.example.com", "https"),
            # A port that is no scheme's default still matches exactly.
            ("https://app.example.com:8443", "app.example.com", "https"),
            ("https://app.example.com", "app.example.com:8443", "https"),
            ("https://app.example.com:8443", "app.example.com:9443", "https"),
            ("http://[::1]", "[::1]:443", None),
            ("https://[::1]", "[::1]:4430", None),
            ("https://[::1]:443", "[::1]:80", None),
        ],
    )
    def test_another_port_or_scheme_is_not_the_same_host(
        self, source: str, host: str, scheme: str | None
    ) -> None:
        assert not same_host_origin(source, host, scheme=scheme)

    def test_the_gate_takes_a_host_that_names_the_default_port(self) -> None:
        assert (
            CookieCsrf().rejection(
                method="POST",
                host="app.example.com:443",
                origin="https://app.example.com",
                referer=None,
                scheme="https",
            )
            is None
        )

    @pytest.mark.asyncio
    async def test_the_cookie_ingress_reads_the_scheme_and_fetch_site(self) -> None:
        for request in (
            _request(origin="http://app.example.com", scheme="https"),
            _request(origin="https://app.example.com", fetch_site="cross-site"),
        ):
            with pytest.raises(CoreException) as ei:
                await resolve_authn_ingress(_ingress(), request=request, ctx=_ctx())

            assert ei.value.code == "csrf_rejected"


class TestCookieIngressCsrfGate:
    """The gate wired into the cookie resolver."""

    @pytest.mark.asyncio
    async def test_cross_origin_post_with_cookie_is_refused(self) -> None:
        with pytest.raises(CoreException) as ei:
            await resolve_authn_ingress(
                _ingress(),
                request=_request(origin="https://evil.example.net"),
                ctx=_ctx(),
            )

        assert ei.value.kind is ExceptionKind.AUTHORIZATION
        assert ei.value.code == "csrf_rejected"

    @pytest.mark.asyncio
    async def test_same_origin_post_authenticates(self) -> None:
        authn = await resolve_authn_ingress(
            _ingress(),
            request=_request(origin="https://app.example.com"),
            ctx=_ctx(),
        )

        assert authn is not None
        assert authn.identity.principal_id == uuid5(NAMESPACE_URL, "cookie-token")

    @pytest.mark.asyncio
    async def test_missing_origin_post_with_cookie_is_refused(self) -> None:
        with pytest.raises(CoreException) as ei:
            await resolve_authn_ingress(_ingress(), request=_request(), ctx=_ctx())

        assert ei.value.kind is ExceptionKind.AUTHORIZATION

    @pytest.mark.asyncio
    async def test_cookieless_post_is_not_gated(self) -> None:
        # A header-authenticated non-browser client (no cookie, no Origin) must not
        # be refused by the cookie ingress: no ambient credential, no forgery.
        assert (
            await resolve_authn_ingress(
                _ingress(),
                request=_request(cookie=None),
                ctx=_ctx(),
            )
            is None
        )

    @pytest.mark.asyncio
    async def test_safe_method_with_cross_origin_still_authenticates(self) -> None:
        authn = await resolve_authn_ingress(
            _ingress(),
            request=_request(method="GET", origin="https://evil.example.net"),
            ctx=_ctx(),
        )

        assert authn is not None

    @pytest.mark.asyncio
    async def test_required_ingress_still_401s_on_missing_cookie(self) -> None:
        # The gate never runs without the cookie: a required ingress keeps its
        # authentication-kind refusal (401, downgradable on anonymous_paths).
        ingress = CookieTokenAuthn(authn_spec=_TOKEN_SPEC, cookie_name="sid", required=True)

        with pytest.raises(CoreException) as ei:
            await resolve_authn_ingress(ingress, request=_request(cookie=None), ctx=_ctx())

        assert ei.value.kind is ExceptionKind.AUTHENTICATION

    @pytest.mark.asyncio
    async def test_declared_opt_out_disables_the_gate(self) -> None:
        authn = await resolve_authn_ingress(
            _ingress(csrf=None),
            request=_request(origin="https://evil.example.net"),
            ctx=_ctx(),
        )

        assert authn is not None

    @pytest.mark.asyncio
    async def test_an_opt_out_never_drops_another_ingress_gate(self) -> None:
        # Resolved first, the opted-out ingress still applies the gate another ingress
        # declares for the same cookie, as the security middleware publishes it.
        request = _request(origin="https://evil.example.net")
        request.scope[COOKIE_CSRF_SCOPE_KEY] = cookie_csrf_gates(
            [_ingress(csrf=None), _ingress()]
        )

        with pytest.raises(CoreException) as ei:
            await resolve_authn_ingress(_ingress(csrf=None), request=request, ctx=_ctx())

        assert ei.value.code == "csrf_rejected"

    @pytest.mark.asyncio
    async def test_a_cookie_every_ingress_opts_out_of_is_ungated(self) -> None:
        request = _request(origin="https://evil.example.net")
        request.scope[COOKIE_CSRF_SCOPE_KEY] = cookie_csrf_gates(
            [_ingress(csrf=None), _ingress(csrf=None)]
        )

        assert await resolve_authn_ingress(_ingress(csrf=None), request=request, ctx=_ctx())
