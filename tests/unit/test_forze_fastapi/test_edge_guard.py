"""The edge guard refuses a request for a host the app does not serve, and an unsafe one from
an origin it does not accept, before any session is resolved; and it sets security headers on
every response it passes or sends.

A loopback app answers a DNS-rebinding page by its ``Host``, and a cookie-less ``POST`` to its
sign-in or setup route carries no cookie for the cookie gate to check: only these two checks
stop them.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
from typing import Any

import httpx
import pytest
import structlog
from fastapi import Depends, FastAPI, Request, Response, WebSocket
from fastapi.security import OAuth2AuthorizationCodeBearer, OAuth2PasswordBearer, OpenIdConnect
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from forze.application.contracts.authn import AuthnDepKey, AuthnSpec
from forze.application.execution import Deps
from forze.base.exceptions import CoreException, ExceptionKind
from forze_fastapi import run_startup_checks
from forze_fastapi.docs import register_scalar_docs
from forze_fastapi.exceptions import (
    ERROR_CODE_HEADER,
    PROBLEM_CONTENT_TYPE,
    ErrorRendering,
    register_exception_handlers,
)
from forze_fastapi.middlewares import (
    AllowlistCORSMiddleware,
    EdgeGuardMiddleware,
    LoggingMiddleware,
    SecureHeaders,
    SecurityContextMiddleware,
    check_edge_guard,
)
from forze_fastapi.middlewares.raw_websocket import WS_POLICY_VIOLATION
from forze_fastapi.security import AuthnRequirement, HeaderTokenAuthn
from tests.support.execution_context import context_from_deps
from tests.unit.test_forze_fastapi.test_middleware_context import _TokenAuthFactory

pytestmark = pytest.mark.unit

# ----------------------- #

_ORIGINS = {"https://app.example", "http://localhost:8000"}


async def _inner(scope: Any, receive: Any, send: Any) -> None:
    raise AssertionError("the pure checks never call the app")


def _guard(**options: Any) -> EdgeGuardMiddleware:
    options.setdefault("origins", _ORIGINS)

    return EdgeGuardMiddleware(_inner, **options)


def _refused(**options: Any) -> CoreException:
    with pytest.raises(CoreException) as caught:
        _guard(**options)

    assert caught.value.kind is ExceptionKind.CONFIGURATION

    return caught.value


# ....................... #


class TestHost:
    @pytest.mark.parametrize(
        "host",
        ["app.example", "app.example:443", "APP.Example", "localhost:8000"],
    )
    def test_an_origins_authority_passes_with_or_without_its_default_port(self, host: str) -> None:
        assert not _guard().host_refused([host])

    @pytest.mark.parametrize(
        "hosts",
        [
            [],
            ["app.example", "app.example"],
            ["evil.example"],
            ["user@app.example"],
            ["app.example:"],
            ["app.example/x"],
            ["app.example."],
            ["localhost"],
            ["localhost:80"],
            ["app.example:80"],
        ],
    )
    def test_anything_else_is_refused(self, hosts: list[str]) -> None:
        assert _guard().host_refused(hosts)

    def test_an_extra_host_passes_exactly(self) -> None:
        guard = _guard(extra_hosts={"10.0.0.7:8000", "[::1]:8000"})

        assert not guard.host_refused(["10.0.0.7:8000"])
        assert not guard.host_refused(["[::1]:8000"])
        assert guard.host_refused(["10.0.0.7"])


class TestOrigin:
    def _refused(self, method: str = "POST", *origins: str, path: str = "/x", **kw: Any) -> bool:
        guard = _guard(
            cross_origins={"http://localhost:5173-5199"},
            no_origin_paths={"/api/t/{token}/{rest:path}"},
        )

        return guard.origin_refused(method=method, origins=list(origins), path=path, **kw)

    @pytest.mark.parametrize(
        "origin", ["https://app.example", "http://localhost:8000", "http://localhost:5180"]
    )
    def test_an_own_or_cross_origin_passes(self, origin: str) -> None:
        assert not self._refused("POST", origin)

    @pytest.mark.parametrize(
        "origins",
        [
            [],
            ["https://evil.example"],
            ["null"],
            ["http://app.example"],
            ["https://app.example/"],
            ["https://app.example/path"],
            ["https://user@app.example"],
            ["https://app.example:"],
            ["https://app.example:443"],
            ["HTTPS://APP.EXAMPLE"],
            ["https://app.example", "https://app.example"],
            ["http://localhost:5200"],
            ["http://localhost:5180/path"],
            ["http://user@localhost:5180"],
            ["not an origin"],
        ],
    )
    def test_anything_else_is_refused(self, origins: list[str]) -> None:
        assert self._refused("DELETE", *origins)

    def test_a_cross_origin_with_its_default_port_admits_the_browsers_origin(self) -> None:
        guard = _guard(cross_origins={"https://front.example:443"})

        assert not guard.origin_refused(method="POST", origins=["https://front.example"], path="/x")

    @pytest.mark.parametrize("method", ["GET", "HEAD", "OPTIONS", "TRACE", "get"])
    def test_a_safe_method_passes_from_anywhere(self, method: str) -> None:
        assert not self._refused(method, "https://evil.example")

    def test_an_exempt_path_admits_a_missing_origin_only(self) -> None:
        assert not self._refused("POST", path="/api/t/abc/rest/of/it")
        assert self._refused("POST", "https://evil.example", path="/api/t/abc/x")
        assert self._refused("POST", "null", path="/api/t/abc/x")
        assert self._refused("POST", path="/api/t/abc")

    def test_an_exempt_template_reads_the_path_relative_to_the_root_path(self) -> None:
        assert not self._refused("POST", path="/v1/api/t/abc/x", root_path="/v1")
        assert self._refused("POST", path="/v1/api/t/abc/x")


# ....................... #


class TestConfiguration:
    @pytest.mark.parametrize(
        "origins",
        [
            set(),
            {"app.example"},
            {"https://app.example/path"},
            {"null"},
            {"http://localhost:*"},
            {"http://localhost:5173-5199"},
            {"ws://app.example"},
            {"https://app.example:443"},
            {"http://app.example:80"},
            {"https://*.app.example"},
            {"https://app.example", "http://app.example"},
        ],
    )
    def test_origins_must_be_exact_distinct_web_origins(self, origins: set[str]) -> None:
        _refused(origins=origins)

    @pytest.mark.parametrize("entry", ["https://app.example:443", "HTTP://App.Example:80"])
    def test_an_origin_with_its_default_port_is_still_refused(self, entry: str) -> None:
        # The allowlist drops a default port when it parses; the guard reads the entry as written.
        assert "default port" in str(_refused(origins={entry}))

    def test_the_same_host_on_two_ports_is_two_origins(self) -> None:
        _guard(origins={"https://app.example", "http://app.example:8080"})

    @pytest.mark.parametrize(
        "entry", ["null", "https://evil.example/path", "https://evil.example:*"]
    )
    def test_cross_origins_are_allowlist_entries(self, entry: str) -> None:
        _refused(cross_origins={entry})

    @pytest.mark.parametrize(
        "entry", ["", "a@b", "a:", "a/b", "a b", "a:99999", "[::1", "http://a", "*.example"]
    )
    def test_an_extra_host_is_host_or_host_port(self, entry: str) -> None:
        _refused(extra_hosts={entry})

    @pytest.mark.parametrize("entry", ["api/x", "/x/{a}/{a}", "/x/{a:nope}", ""])
    def test_an_exempt_path_is_a_route_template(self, entry: str) -> None:
        _refused(no_origin_paths={entry})

    @pytest.mark.parametrize(
        "options",
        [
            {"content_security_policy": "default-src 'self'\r\nSet-Cookie: x=1"},
            {"content_security_policy": "default-src 'self' ☃"},
            {"referrer_policy": "no-referrer"},
            {"referrer_policy": "No-Referrer"},
            {"referrer_policy": "strict-origin, no-referrer"},
            {"referrer_policy": "same-origin\n"},
            {"no_store_prefixes": ("api",)},
            {"no_store_prefixes": ("/api/",)},
        ],
    )
    def test_header_settings_are_checked(self, options: dict[str, Any]) -> None:
        with pytest.raises(CoreException) as caught:
            SecureHeaders(**options)

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    def test_the_root_is_a_no_store_prefix(self) -> None:
        assert (b"cache-control", b"no-store") in SecureHeaders(no_store_prefixes=("/",)).for_paths(
            ["/anything"]
        )


# ....................... #


class _Recorder:
    def __init__(self) -> None:
        self.calls = 0
        self.ctx = context_from_deps(Deps.plain({AuthnDepKey: _TokenAuthFactory()}))

    def __call__(self) -> Any:
        self.calls += 1

        return self.ctx


def _app(*, security: _Recorder | None = None, **guard: Any) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/ok")
    @app.post("/ok")
    async def ok() -> dict[str, int]:
        return {"ok": 1}

    @app.post("/api/t/{token}/{rest:path}")
    async def hook(token: str, rest: str) -> dict[str, str]:
        return {"token": token}

    @app.get("/api/jwks")
    async def jwks(response: Response) -> dict[str, int]:
        response.headers["Cache-Control"] = "public, max-age=60"
        response.headers["Content-Security-Policy"] = "default-src 'none'"
        return {}

    @app.get("/apix")
    async def apix() -> dict[str, int]:
        return {}

    @app.get("/boom")
    async def boom() -> None:
        raise RuntimeError("boom")

    @app.websocket("/ws")
    async def ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("hi")
        await websocket.close()

    if security is not None:
        app.add_middleware(
            SecurityContextMiddleware,  # type: ignore[arg-type]
            ctx_dep=security,
            authn=AuthnRequirement(
                ingress=(
                    HeaderTokenAuthn(
                        authn_spec=AuthnSpec(name="main", enabled_methods=frozenset({"token"})),
                        header_name="Authorization",
                    ),
                )
            ),
            when_multiple_credentials="first_in_order",
            allow_raw_websockets=True,
        )

    app.add_middleware(LoggingMiddleware)  # type: ignore[arg-type]
    guard.setdefault("origins", {"http://testserver"})
    guard.setdefault("no_origin_paths", {"/api/t/{token}/{rest:path}"})
    guard.setdefault(
        "headers",
        SecureHeaders(content_security_policy="default-src 'self'", no_store_prefixes=("/api",)),
    )
    app.add_middleware(EdgeGuardMiddleware, **guard)  # type: ignore[arg-type]

    return app


def _client(app: FastAPI) -> TestClient:
    return TestClient(app, raise_server_exceptions=False)


def _has_guard_headers(response: Any) -> bool:
    return (
        response.headers.get("x-content-type-options") == "nosniff"
        and response.headers.get("referrer-policy") == "same-origin"
        and response.headers.get("content-security-policy") == "default-src 'self'"
    )


_FOREIGN = {"Origin": "https://evil.example"}


class TestThroughAnApp:
    def test_a_cookieless_foreign_post_is_refused_before_a_session_is_resolved(self) -> None:
        security = _Recorder()

        response = _client(_app(security=security)).post("/ok", headers=_FOREIGN)

        assert (response.status_code, response.headers[ERROR_CODE_HEADER]) == (
            403,
            "edge_origin_refused",
        )
        assert response.json()["kind"] == "authorization"
        assert security.calls == 0

        # The same request from the app's own origin does reach the security middleware.
        _client(_app(security=security)).post("/ok", headers={"Origin": "http://testserver"})
        assert security.calls > 0

    def test_a_wrong_host_is_refused_with_421(self) -> None:
        response = _client(_app()).get("/ok", headers={"Host": "evil.example"})

        assert (response.status_code, response.headers[ERROR_CODE_HEADER]) == (
            421,
            "edge_host_refused",
        )
        assert response.json()["kind"] == "precondition"

    def test_a_refusal_is_logged_once_with_the_refused_value_cut_short(self) -> None:
        origin = "https://" + "e" * 300 + ".example"

        with structlog.testing.capture_logs() as logs:
            _client(_app()).post("/ok?q=1", headers={"Origin": origin})

        (record,) = [log for log in logs if log.get("code") == "edge_origin_refused"]

        assert (record["log_level"], record["method"], record["path"]) == ("info", "POST", "/ok")
        assert record["value"] == repr(origin)[:200]

    def test_a_refusal_never_echoes_the_value_it_refused(self) -> None:
        client = _client(_app())

        for response in (
            client.get("/ok", headers={"Host": "evil.example"}),
            client.post("/ok", headers=_FOREIGN),
        ):
            assert "evil" not in response.text

    def test_an_own_origin_and_an_exempt_path_pass(self) -> None:
        client = _client(_app())

        assert client.post("/ok", headers={"Origin": "http://testserver"}).status_code == 200
        assert client.post("/api/t/abc/x").status_code == 200
        assert client.post("/ok").status_code == 403

    def test_a_refusal_is_a_problem_document_under_the_apps_rendering(self) -> None:
        app = _app()
        register_exception_handlers(app, ErrorRendering(problem_documents=True))

        response = _client(app).post("/ok", headers=_FOREIGN)

        assert response.headers["content-type"] == PROBLEM_CONTENT_TYPE
        assert (response.json()["status"], response.json()["code"]) == (
            403,
            "edge_origin_refused",
        )

    def test_status_by_code_sets_a_refusals_status(self) -> None:
        app = _app()
        register_exception_handlers(app, ErrorRendering(status_by_code={"edge_host_refused": 400}))

        response = _client(app).get("/ok", headers={"Host": "evil.example"})

        assert response.status_code == 400

    def test_every_refusal_carries_the_headers_and_no_store(self) -> None:
        client = _client(_app())

        for response in (
            client.get("/ok", headers={"Host": "evil.example"}),
            client.post("/ok", headers=_FOREIGN),
        ):
            assert _has_guard_headers(response)
            assert response.headers["cache-control"] == "no-store"

    def test_a_refusal_carries_no_store_without_the_header_wrapper(self) -> None:
        response = _client(_app(headers=None)).post("/ok", headers=_FOREIGN)

        assert response.headers["cache-control"] == "no-store"
        assert "x-content-type-options" not in response.headers

    def test_the_headers_ride_a_success(self) -> None:
        response = _client(_app()).get("/ok")

        assert response.status_code == 200
        assert _has_guard_headers(response)
        assert "cache-control" not in response.headers

    def test_the_headers_ride_a_401_from_the_security_middleware(self) -> None:
        response = _client(_app(security=_Recorder())).get("/ok")

        assert response.status_code == 401
        assert _has_guard_headers(response)

    def test_the_headers_ride_a_500_from_the_logging_middleware(self) -> None:
        response = _client(_app()).get("/boom")

        assert response.status_code == 500
        assert _has_guard_headers(response)

    def test_a_routes_own_cache_control_and_policy_are_kept(self) -> None:
        response = _client(_app()).get("/api/jwks")

        assert response.headers["cache-control"] == "public, max-age=60"
        assert response.headers["content-security-policy"] == "default-src 'none'"
        assert response.headers.get_list("content-security-policy") == ["default-src 'none'"]

    def test_no_store_stops_at_a_segment_boundary(self) -> None:
        client = _client(_app())

        assert client.post("/api/t/abc/x").headers["cache-control"] == "no-store"
        assert "cache-control" not in client.get("/apix").headers

    def test_no_store_reads_the_path_relative_to_the_mount(self) -> None:
        outer = FastAPI()
        outer.mount("/v1", _app())

        response = _client(outer).get("/v1/api/jwks")
        assert response.headers["cache-control"] == "public, max-age=60"

        response = _client(outer).post("/v1/api/t/abc/x")
        assert (response.status_code, response.headers["cache-control"]) == (200, "no-store")

    def test_a_preflight_is_answered_by_cors_outside_the_guard(self) -> None:
        app = _app()
        app.add_middleware(
            AllowlistCORSMiddleware,  # type: ignore[arg-type]
            allowed_origins=["http://localhost:5173-5199"],
            allow_methods=["*"],
        )

        response = _client(app).options(
            "/ok",
            headers={"Origin": "http://localhost:5173", "Access-Control-Request-Method": "POST"},
        )

        assert response.status_code == 200
        assert "x-content-type-options" not in response.headers

    def test_a_refusal_to_an_allowed_front_end_carries_cors_headers(self) -> None:
        app = _app(cross_origins={"http://localhost:5173-5199"})
        app.add_middleware(
            AllowlistCORSMiddleware,  # type: ignore[arg-type]
            allowed_origins=["http://localhost:5173-5199"],
        )

        response = _client(app).get(
            "/ok", headers={"Host": "evil.example", "Origin": "http://localhost:5173"}
        )

        assert response.status_code == 421
        assert response.headers["access-control-allow-origin"] == "http://localhost:5173"


class TestWebSocket:
    def test_an_upgrade_without_an_origin_passes(self) -> None:
        with _client(_app()).websocket_connect("/ws") as websocket:
            assert websocket.receive_text() == "hi"

    def test_an_upgrade_from_an_own_origin_passes(self) -> None:
        client = _client(_app())

        with client.websocket_connect("/ws", headers={"Origin": "http://testserver"}) as ws:
            assert ws.receive_text() == "hi"

    @pytest.mark.parametrize("headers", [{"Host": "evil.example"}, _FOREIGN, {"Origin": "null"}])
    def test_a_wrong_host_or_a_foreign_origin_is_closed_before_accept(
        self, headers: dict[str, str]
    ) -> None:
        client = _client(_app())

        with (
            pytest.raises(WebSocketDisconnect) as caught,
            client.websocket_connect("/ws", headers=headers),
        ):
            pass

        assert caught.value.code == WS_POLICY_VIOLATION


# ....................... #


class TestTheDocsPage:
    def test_it_keeps_its_own_policy_under_the_apps_strict_one(self) -> None:
        app = FastAPI(docs_url=None, redoc_url=None)
        register_scalar_docs(app)
        app.add_middleware(
            EdgeGuardMiddleware,  # type: ignore[arg-type]
            origins={"http://testserver"},
            headers=SecureHeaders(content_security_policy="default-src 'self'"),
        )

        response = _client(app).get("/docs")
        policy = response.headers["content-security-policy"]
        inline = re.findall(
            r"<script>(.*?)</script[^>]*>", response.text, re.DOTALL | re.IGNORECASE
        )
        digest = base64.b64encode(hashlib.sha256(inline[0].encode()).digest()).decode()

        assert response.headers.get_list("content-security-policy") == [policy]
        assert "script-src 'self' https://cdn.jsdelivr.net/npm/@scalar/ " in policy
        assert f"'sha256-{digest}'" in policy
        assert response.headers["x-content-type-options"] == "nosniff"

    def test_an_absolute_document_url_is_allowed_to_connect(self) -> None:
        app = FastAPI(docs_url=None, redoc_url=None)
        register_scalar_docs(app, openapi_url="https://specs.example/openapi.json")

        policy = _client(app).get("/docs").headers["content-security-policy"]

        assert policy.endswith("connect-src 'self' https://specs.example")

    def test_the_apps_api_servers_are_allowed_to_connect(self) -> None:
        app = FastAPI(
            docs_url=None,
            redoc_url=None,
            servers=[
                {"url": "https://api.example/v1"},
                {"url": "/relative"},
                {"url": "https://{region}.example"},
                {"url": "https://bad.example; script-src *"},
                {"url": "https://[::1"},
            ],
        )
        register_scalar_docs(app)

        policy = _client(app).get("/docs").headers["content-security-policy"]

        assert policy.endswith("connect-src 'self' https://api.example")

    def test_the_token_endpoints_of_the_documents_oauth_schemes_are_allowed_to_connect(
        self,
    ) -> None:
        app = FastAPI(docs_url=None, redoc_url=None)
        password = OAuth2PasswordBearer(tokenUrl="https://auth.example/token")
        code = OAuth2AuthorizationCodeBearer(
            authorizationUrl="https://login.example/authorize",
            tokenUrl="/token",
            refreshUrl="https://refresh.example/token",
        )
        oidc = OpenIdConnect(
            openIdConnectUrl="https://idp.example/.well-known/openid-configuration"
        )

        @app.get("/me")
        async def me(
            a: str = Depends(password), b: str = Depends(code), c: str = Depends(oidc)
        ) -> None:
            return None

        register_scalar_docs(app)

        policy = _client(app).get("/docs").headers["content-security-policy"]

        assert policy.endswith(
            "connect-src 'self' https://auth.example https://refresh.example https://idp.example"
        )

    def test_origins_named_for_another_document_are_allowed_to_connect(self) -> None:
        app = FastAPI(docs_url=None, redoc_url=None)
        register_scalar_docs(
            app,
            openapi_url="https://specs.example/openapi.json",
            connect_origins=["https://auth.example", "https://idp.example:8443"],
        )

        policy = _client(app).get("/docs").headers["content-security-policy"]

        assert policy.endswith(
            "connect-src 'self' https://specs.example https://auth.example https://idp.example:8443"
        )

    @pytest.mark.parametrize(
        "origin",
        [
            "https://auth.example/token",
            "auth.example",
            "ftp://auth.example",
            "https://{tenant}.example",
            "https://auth.example; script-src *",
            "*",
        ],
    )
    def test_a_connect_origin_that_is_not_a_plain_origin_is_refused(self, origin: str) -> None:
        with pytest.raises(CoreException) as caught:
            register_scalar_docs(FastAPI(), connect_origins=[origin])

        assert caught.value.kind is ExceptionKind.CONFIGURATION
        assert caught.value.code == "scalar_docs_connect_origin"


# ....................... #


def _ordered(*middlewares: Any, **guard: Any) -> FastAPI:
    """An app whose middlewares are added in this order (the last one outermost)."""

    app = FastAPI()

    @app.post("/api/hook/{token}")
    async def hook(token: str) -> None:
        return None

    for middleware in middlewares:
        if middleware is EdgeGuardMiddleware:
            guard.setdefault("origins", {"http://testserver"})
            app.add_middleware(EdgeGuardMiddleware, **guard)  # type: ignore[arg-type]

        elif middleware is AllowlistCORSMiddleware:
            app.add_middleware(middleware, allowed_origins=["http://localhost:5173"])

        elif middleware is SecurityContextMiddleware:
            app.add_middleware(
                middleware,
                ctx_dep=_Recorder(),
                authn=AuthnRequirement(
                    ingress=(
                        HeaderTokenAuthn(
                            authn_spec=AuthnSpec(name="m", enabled_methods=frozenset({"token"})),
                            header_name="Authorization",
                        ),
                    )
                ),
                when_multiple_credentials="first_in_order",
            )

        else:
            app.add_middleware(middleware)

    return app


def _boot_refused(app: Any) -> str:
    with pytest.raises(CoreException) as caught:
        check_edge_guard(app)

    assert caught.value.kind is ExceptionKind.CONFIGURATION

    return caught.value.summary


class _ThirdParty:
    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        await self.app(scope, receive, send)


class TestStartupCheck:
    def test_the_recommended_order_passes(self) -> None:
        check_edge_guard(
            _ordered(
                SecurityContextMiddleware,
                LoggingMiddleware,
                EdgeGuardMiddleware,
                AllowlistCORSMiddleware,
            )
        )

    def test_a_third_party_middleware_outside_is_the_apps_call(self) -> None:
        check_edge_guard(_ordered(EdgeGuardMiddleware, _ThirdParty))

    @pytest.mark.parametrize("outside", [SecurityContextMiddleware, LoggingMiddleware])
    def test_a_forze_middleware_outside_the_guard_is_refused(self, outside: Any) -> None:
        summary = _boot_refused(_ordered(EdgeGuardMiddleware, outside))

        assert outside.__name__ in summary

    def test_two_guards_are_refused(self) -> None:
        _boot_refused(_ordered(EdgeGuardMiddleware, EdgeGuardMiddleware))

    def test_an_exempt_template_must_match_a_route(self) -> None:
        check_edge_guard(_ordered(EdgeGuardMiddleware, no_origin_paths={"/api/hook/{t}"}))
        check_edge_guard(_ordered(EdgeGuardMiddleware, no_origin_paths={"/{rest:path}"}))

        summary = _boot_refused(_ordered(EdgeGuardMiddleware, no_origin_paths={"/hook/{t}"}))

        assert "/hook/{t}" in summary

    def test_a_mounted_app_is_checked_at_its_own_level(self) -> None:
        outer = FastAPI()
        outer.mount("/v1", _ordered(EdgeGuardMiddleware, no_origin_paths={"/api/hook/{t}"}))
        check_edge_guard(outer)

        outer = FastAPI()
        outer.mount("/v1", _ordered(EdgeGuardMiddleware, LoggingMiddleware))
        _boot_refused(outer)

        outer = FastAPI()
        outer.mount("/v1", _ordered(EdgeGuardMiddleware, no_origin_paths={"/hook/{t}"}))
        _boot_refused(outer)

    def test_run_startup_checks_runs_it(self) -> None:
        with pytest.raises(CoreException):
            run_startup_checks(_ordered(EdgeGuardMiddleware, EdgeGuardMiddleware))

    def test_a_body_limit_template_must_match_a_route(self) -> None:
        check_edge_guard(_ordered(EdgeGuardMiddleware, body_limits={"/api/hook/{t}": 10}))

        summary = _boot_refused(_ordered(EdgeGuardMiddleware, body_limits={"/hook/{t}": 10}))

        assert "body_limits" in summary
        assert "/hook/{t}" in summary


# ....................... #


class TestBodyCap:
    def test_without_a_default_or_an_entry_nothing_is_capped(self) -> None:
        assert _guard().body_cap(path="/x") is None
        assert _guard(body_limits={"/up": 10}).body_cap(path="/x") is None

    def test_the_default_caps_every_path(self) -> None:
        assert _guard(max_body=100).body_cap(path="/x") == 100

    def test_an_entry_raises_or_lowers_the_default(self) -> None:
        guard = _guard(max_body=100, body_limits={"/up/{rest:path}": 1000, "/small": 10})

        assert guard.body_cap(path="/up/a/b") == 1000
        assert guard.body_cap(path="/small") == 10
        assert guard.body_cap(path="/other") == 100

    def test_the_smallest_matching_entry_wins(self) -> None:
        guard = _guard(max_body=5, body_limits={"/up/{rest:path}": 1000, "/up/{name}": 50})

        assert guard.body_cap(path="/up/x") == 50
        assert guard.body_cap(path="/up/x/y") == 1000

    def test_an_entry_reads_the_path_relative_to_the_root_path(self) -> None:
        guard = _guard(body_limits={"/up": 10})

        assert guard.body_cap(path="/v1/up", root_path="/v1") == 10
        assert guard.body_cap(path="/v1/up") is None

    @pytest.mark.parametrize("cap", [0, -1, True, 1.5, "10"])
    def test_a_cap_is_a_positive_int(self, cap: Any) -> None:
        _refused(max_body=cap)
        _refused(body_limits={"/x": cap})

    @pytest.mark.parametrize("entry", ["x", "", "/x/{a:nope}"])
    def test_a_body_limit_key_is_a_route_template(self, entry: str) -> None:
        _refused(body_limits={entry: 10})


_POST: dict[str, Any] = {
    "type": "http",
    "http_version": "1.1",
    "method": "POST",
    "path": "/up",
    "root_path": "",
    "query_string": b"",
    "headers": [(b"host", b"app.example"), (b"origin", b"https://app.example")],
}


def _post(*headers: tuple[bytes, bytes], http_version: str = "1.1") -> dict[str, Any]:
    return {**_POST, "http_version": http_version, "headers": [*_POST["headers"], *headers]}


def _chunks(size: int, *, total: int | None = None) -> Any:
    """``receive`` handing out *size*-byte bodies: *total* bytes in all, or without end (a
    stream nothing cuts off fails after 100 reads, rather than hanging)."""

    sent = 0

    async def receive() -> dict[str, Any]:
        nonlocal sent

        if total is None and sent >= 100 * size:
            raise AssertionError("the body was never cut off")

        body = b"x" * (size if total is None else min(size, total - sent))
        sent += len(body)

        return {"type": "http.request", "body": body, "more_body": total is None or sent < total}

    return receive


async def _never(*_: Any) -> Any:
    raise AssertionError("receive was awaited")


class _Reader:
    """An app that reads the body to its end or to a disconnect, then answers 200."""

    def __init__(self, *, start_first: bool = False) -> None:
        self.start_first = start_first
        self.bodies: list[bytes] = []
        self.last: dict[str, Any] | None = None

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if self.start_first:
            await send({"type": "http.response.start", "status": 200, "headers": []})

        while True:
            message = await receive()
            self.last = message

            if message["type"] == "http.disconnect":
                break

            self.bodies.append(message.get("body", b""))

            if not message.get("more_body"):
                break

        if not self.start_first:
            await send({"type": "http.response.start", "status": 200, "headers": []})

        await send({"type": "http.response.body", "body": b"done"})


async def _drive(app: Any, scope: dict[str, Any], receive: Any, **guard: Any) -> list[Any]:
    sent: list[Any] = []

    async def send(message: Any) -> None:
        sent.append(message)

    guard.setdefault("origins", _ORIGINS)
    await EdgeGuardMiddleware(app, **guard)(scope, receive, send)

    return sent


def _headers(message: Any) -> dict[bytes, bytes]:
    return {bytes(name).lower(): bytes(value) for name, value in message["headers"]}


def _assert_413(sent: list[Any], *, cap: int, close: bool = True) -> None:
    start, body = sent

    assert start["status"] == 413
    assert _headers(start)[b"cache-control"] == b"no-store"
    assert (b"connection" in _headers(start)) is close
    assert _headers(start).get(b"connection", b"close") == b"close"
    assert json.loads(body["body"]) == {
        "detail": "The request body is larger than this route accepts",
        "code": "edge_body_too_large",
        "kind": "validation",
        "context": {"max_body": cap},
    }


class TestBodyCapsAtTheGuard:
    async def test_a_declared_length_over_the_cap_is_refused_before_the_app_runs(self) -> None:
        reader = _Reader()

        with structlog.testing.capture_logs() as logs:
            sent = await _drive(reader, _post((b"content-length", b"101")), _never, max_body=100)

        _assert_413(sent, cap=100)
        assert reader.last is None
        assert [log["value"] for log in logs if log.get("code") == "edge_body_too_large"] == ["101"]

    async def test_a_declared_length_at_the_cap_passes(self) -> None:
        reader = _Reader()

        sent = await _drive(
            reader, _post((b"content-length", b"100")), _chunks(100, total=100), max_body=100
        )

        assert sent[0]["status"] == 200
        assert reader.bodies == [b"x" * 100]

    @pytest.mark.parametrize("declared", [b"abc", b"1_000", b"+101", b"\xb2", b"9" * 5000])
    async def test_an_unreadable_declared_length_is_left_to_the_count(
        self, declared: bytes
    ) -> None:
        reader = _Reader()

        sent = await _drive(
            reader, _post((b"content-length", declared)), _chunks(40, total=80), max_body=100
        )

        assert sent[0]["status"] == 200
        assert reader.bodies == [b"x" * 40, b"x" * 40]

    async def test_a_streamed_body_past_the_cap_is_cut_and_refused(self) -> None:
        reader = _Reader()

        sent = await _drive(reader, _post(), _chunks(40), max_body=100)

        # The third body would pass the cap: the app never sees it, only a disconnect.
        assert reader.bodies == [b"x" * 40, b"x" * 40]
        assert reader.last == {"type": "http.disconnect"}
        # Its 200 after the cut never leaves: the client gets the guard's 413 alone.
        _assert_413(sent, cap=100)

    async def test_every_receive_after_the_cut_is_a_disconnect(self) -> None:
        seen: list[Any] = []

        async def app(scope: Any, receive: Any, send: Any) -> None:
            for _ in range(5):
                seen.append((await receive())["type"])

        await _drive(app, _post(), _chunks(60), max_body=100)

        assert seen == ["http.request"] + ["http.disconnect"] * 4

    async def test_an_http2_refusal_carries_no_connection_header(self) -> None:
        sent = await _drive(_Reader(), _post(http_version="2"), _chunks(40), max_body=100)

        _assert_413(sent, cap=100, close=False)

    async def test_a_response_started_before_the_cut_ends_without_a_413(self) -> None:
        reader = _Reader(start_first=True)

        with structlog.testing.capture_logs() as logs:
            sent = await _drive(reader, _post(), _chunks(40), max_body=100)

        # No 413 can be sent, but the cut is still logged: the one trace of why it ended.
        assert [log["value"] for log in logs if log.get("code") == "edge_body_too_large"] == ["120"]
        assert reader.last == {"type": "http.disconnect"}
        # The app's own start went out; its body after the cut did not, nor any 413.
        assert [message["type"] for message in sent] == ["http.response.start"]
        assert sent[0]["status"] == 200

    async def test_a_body_within_the_cap_passes_untouched(self) -> None:
        reader = _Reader()

        sent = await _drive(reader, _post(), _chunks(50, total=100), max_body=100)

        assert reader.bodies == [b"x" * 50, b"x" * 50]
        assert [message.get("status") for message in sent] == [200, None]

    async def test_a_body_limit_caps_its_route_without_a_default(self) -> None:
        sent = await _drive(_Reader(), _post(), _chunks(40), body_limits={"/up": 100})

        _assert_413(sent, cap=100)

    async def test_a_lower_body_limit_wins_over_the_default(self) -> None:
        sent = await _drive(
            _Reader(),
            _post((b"content-length", b"60")),
            _never,
            max_body=1000,
            body_limits={"/up": 50},
        )

        _assert_413(sent, cap=50)

    async def test_an_uncapped_path_is_not_counted(self) -> None:
        reader = _Reader()

        await _drive(reader, _post(), _chunks(1000, total=10_000), body_limits={"/other": 10})

        assert sum(map(len, reader.bodies)) == 10_000

    async def test_the_cut_is_logged_once_with_the_count(self) -> None:
        with structlog.testing.capture_logs() as logs:
            await _drive(_Reader(), _post(), _chunks(40), max_body=100)

        (record,) = [log for log in logs if log.get("code") == "edge_body_too_large"]

        assert (record["log_level"], record["method"], record["path"]) == ("info", "POST", "/up")
        assert record["value"] == "120"


class TestBodyCapsThroughAnApp:
    def test_an_oversized_body_is_refused_in_the_apps_rendering(self) -> None:
        app = _app(max_body=10)
        register_exception_handlers(app, ErrorRendering(problem_documents=True))

        response = _client(app).post(
            "/ok", content=b"x" * 11, headers={"Origin": "http://testserver"}
        )

        assert response.status_code == 413
        assert response.headers[ERROR_CODE_HEADER] == "edge_body_too_large"
        assert response.headers["content-type"] == PROBLEM_CONTENT_TYPE
        assert response.headers["connection"] == "close"
        assert response.json()["context"] == {"max_body": 10}
        assert _has_guard_headers(response)

    async def test_a_route_reading_the_stream_sees_a_disconnect_logged_as_such(self) -> None:
        app = _app(max_body=100)

        @app.post("/stream")
        async def stream(request: Request) -> dict[str, int]:
            total = 0

            async for chunk in request.stream():
                total += len(chunk)

            return {"total": total}

        async def body() -> Any:
            for _ in range(10):
                yield b"x" * 40

        transport = httpx.ASGITransport(app=app)

        with structlog.testing.capture_logs() as logs:
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
                response = await c.post(
                    "/stream", content=body(), headers={"Origin": "http://testserver"}
                )

        assert response.status_code == 413
        assert not [log for log in logs if log["log_level"] == "critical"]
        (record,) = [log for log in logs if log["event"] == "Client disconnected"]
        assert record["log_level"] == "info"
