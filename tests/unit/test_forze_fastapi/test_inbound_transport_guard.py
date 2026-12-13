"""The inbound transport guard refuses a request that did not arrive over TLS by the app's
declaration, in production under an enforcing floor, and one whose credential header is over its
cap, before anything it wraps runs; it sends HSTS only where the app terminates TLS.

Whether it refuses or reports a plaintext request comes from the runtime's posture, read through
the app's context factory, so the floor has one source.
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import MagicMock

import pytest
import socketio
from fastapi import FastAPI, Response, WebSocket
from fastmcp import FastMCP
from pydantic import BaseModel
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from forze.application.contracts.deps import Deps
from forze.application.contracts.transport import (
    PLAINTEXT,
    TransportGuard,
    TransportGuardDepKey,
    TransportPolicy,
)
from forze.application.contracts.transport import guard as guard_module
from forze.application.execution import Exempt, ProductionPosture, build_runtime
from forze.application.execution.context import ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind
from forze.testing import context_from_deps
from forze_fastapi import runtime_lifespan
from forze_fastapi.exceptions import (
    PROBLEM_CONTENT_TYPE,
    ErrorRendering,
    register_exception_handlers,
)
from forze_fastapi.middlewares import (
    DEFAULT_MAX_CREDENTIAL_BYTES,
    INBOUND_TARGET,
    AllowlistCORSMiddleware,
    Direct,
    EdgeGuardMiddleware,
    Gateway,
    InboundTransportGuard,
    LoggingMiddleware,
    TrustedProxies,
    check_edge_guard,
)
from forze_fastapi.middlewares.raw_websocket import WS_POLICY_VIOLATION
from forze_socketio import build_socketio_asgi_app

pytestmark = pytest.mark.unit

# ----------------------- #

_HTTPS = "https://testserver"
_HTTP = "http://testserver"
_ENFORCED = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_SECRET = "Bearer s3cr3t-canary"


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    # Findings are logged once per process, and every test here judges the one target.
    monkeypatch.setattr(guard_module, "_REPORTED", set())
    logger = MagicMock()
    monkeypatch.setattr(guard_module, "logger", logger)

    return logger


class _Ctx:
    """A context factory that counts its calls."""

    def __init__(self, guard: TransportGuard | None = _ENFORCED) -> None:
        deps = Deps() if guard is None else Deps.plain({TransportGuardDepKey: guard})
        self.ctx = context_from_deps(deps)
        self.calls = 0

    def __call__(self) -> ExecutionContext:
        self.calls += 1

        return self.ctx


def _app(**options: Any) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.state.seen = []

    @app.get("/ok")
    async def ok() -> dict[str, int]:
        app.state.seen.append("ok")
        return {"ok": 1}

    @app.get("/own-hsts")
    async def own_hsts(response: Response) -> dict[str, int]:
        response.headers["Strict-Transport-Security"] = "max-age=1"
        return {}

    @app.websocket("/ws")
    async def ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("hi")
        await websocket.close()

    options.setdefault("termination", Direct())
    options.setdefault("ctx_dep", _Ctx())
    app.add_middleware(InboundTransportGuard, **options)  # type: ignore[arg-type]

    return app


def _client(app: Any, base_url: str = _HTTPS, **kwargs: Any) -> TestClient:
    return TestClient(app, base_url=base_url, raise_server_exceptions=False, **kwargs)


def _gateway(*trusted: str, **options: Any) -> Gateway:
    return Gateway(trusted=TrustedProxies.parse(trusted), **options)


# ....................... #


class TestDirect:
    def test_a_plaintext_request_is_refused_before_the_app_runs(self, spy: MagicMock) -> None:
        app = _app()
        response = _client(app, _HTTP).get("/ok")

        assert (response.status_code, response.json()["code"]) == (403, "inbound_plaintext_refused")
        assert response.headers["cache-control"] == "no-store"
        assert app.state.seen == []
        spy.warning.assert_not_called()

    def test_a_tls_request_passes_and_never_reads_the_context(self) -> None:
        ctx = _Ctx()
        app = _app(ctx_dep=ctx)

        assert _client(app).get("/ok").status_code == 200
        assert ctx.calls == 0

    def test_a_plaintext_upgrade_is_closed_before_accept(self) -> None:
        client = _client(_app())

        with (
            pytest.raises(WebSocketDisconnect) as closed,
            client.websocket_connect("ws://testserver/ws"),
        ):
            pass

        assert closed.value.code == WS_POLICY_VIOLATION

    def test_a_tls_upgrade_passes(self) -> None:
        with _client(_app()).websocket_connect("wss://testserver/ws") as websocket:
            assert websocket.receive_text() == "hi"

    def test_the_lifespan_passes_through(self) -> None:
        entered: list[str] = []

        async def inner(scope: Any, receive: Any, send: Any) -> None:
            entered.append(scope["type"])
            await receive()
            await send({"type": "lifespan.startup.complete"})
            await receive()
            await send({"type": "lifespan.shutdown.complete"})

        with _client(InboundTransportGuard(inner, termination=Direct(), ctx_dep=_Ctx())):
            pass

        assert entered == ["lifespan"]


class TestTheFloorDecides:
    @pytest.mark.parametrize("enforce", [False, True], ids=["report", "enforce"])
    @pytest.mark.parametrize("production", [False, True], ids=["non-production", "production"])
    @pytest.mark.parametrize("exempt", [False, True], ids=["not-exempt", "exempt"])
    def test_only_enforce_in_production_without_an_exemption_refuses(
        self, spy: MagicMock, enforce: bool, production: bool, exempt: bool
    ) -> None:
        guard = TransportGuard(
            policy=TransportPolicy(enforce=enforce),
            production=production,
            exempt=frozenset({INBOUND_TARGET}) if exempt else frozenset(),
        )
        client = _client(_app(ctx_dep=_Ctx(guard)), _HTTP)
        refused = enforce and production and not exempt

        for _ in range(2):
            assert client.get("/ok").status_code == (403 if refused else 200)

        if refused:
            spy.warning.assert_not_called()

        else:
            spy.warning.assert_called_once()
            assert spy.warning.call_args.args == ("transport.leg.below_floor",)
            assert spy.warning.call_args.kwargs["target"] == INBOUND_TARGET
            assert spy.warning.call_args.kwargs["rule"] == PLAINTEXT
            assert spy.warning.call_args.kwargs["exempt"] is exempt

    def test_without_a_posture_it_reports_and_never_refuses(self, spy: MagicMock) -> None:
        assert _client(_app(ctx_dep=_Ctx(None)), _HTTP).get("/ok").status_code == 200

        assert spy.warning.call_args.kwargs["rule"] == PLAINTEXT


class _Settings(BaseModel):
    env: str | None = None


class TestTheRuntimesPosture:
    def _served(self, env: str | None, **posture: Any) -> int:
        lifespan = runtime_lifespan(
            build=lambda: build_runtime(
                posture=ProductionPosture(
                    settings=_Settings(env=env),
                    environment="env",
                    non_production=frozenset({"dev"}),
                    **posture,
                )
            )
        )
        app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

        @app.get("/ok")
        async def ok() -> dict[str, int]:
            return {"ok": 1}

        app.add_middleware(
            InboundTransportGuard,  # type: ignore[arg-type]
            termination=Direct(),
            ctx_dep=lifespan.get_context,
        )

        with _client(app, _HTTP) as client:
            return client.get("/ok").status_code

    def test_production_under_an_enforcing_floor_refuses(self, spy: MagicMock) -> None:
        assert self._served(None, transport=TransportPolicy(enforce=True)) == 403

    def test_a_non_production_environment_passes(self, spy: MagicMock) -> None:
        assert self._served("dev", transport=TransportPolicy(enforce=True)) == 200

    def test_an_exemption_on_the_posture_passes(self, spy: MagicMock) -> None:
        exempt = (Exempt(target=INBOUND_TARGET, reason="the mesh terminates TLS"),)

        assert self._served(None, transport=TransportPolicy(enforce=True), exempt=exempt) == 200

    def test_the_default_floor_reports(self, spy: MagicMock) -> None:
        assert self._served(None) == 200
        assert spy.warning.call_args.kwargs["production"] is True


class TestGateway:
    def _status(self, gateway: Gateway, client: tuple[str, int], *headers: tuple[str, str]) -> int:
        app = _app(termination=gateway)

        return _client(app, _HTTP, client=client).get("/ok", headers=list(headers)).status_code

    def test_the_proto_header_of_a_trusted_hop_counts(self) -> None:
        gateway = _gateway("10.0.0.0/8")

        assert self._status(gateway, ("10.0.0.7", 4711), ("X-Forwarded-Proto", "https")) == 200

    def test_the_proto_header_from_an_untrusted_peer_is_ignored(self) -> None:
        gateway = _gateway("10.0.0.0/8")

        assert self._status(gateway, ("198.51.100.7", 4711), ("X-Forwarded-Proto", "https")) == 403

    def test_the_rightmost_value_counts(self) -> None:
        gateway = _gateway("10.0.0.0/8")
        hop = ("10.0.0.7", 4711)

        assert self._status(gateway, hop, ("X-Forwarded-Proto", "https, http")) == 403
        assert (
            self._status(
                gateway, hop, ("X-Forwarded-Proto", "http"), ("X-Forwarded-Proto", "https")
            )
            == 200
        )

    def test_another_forwarded_header_is_ignored(self) -> None:
        gateway = _gateway("10.0.0.0/8")
        forwarded = ("Forwarded", "proto=https")

        assert self._status(gateway, ("10.0.0.7", 4711), forwarded) == 403

    def test_a_unix_peer_trusted_as_unix_sets_a_named_header(self) -> None:
        gateway = _gateway("unix", proto_header="X-Scheme")
        # A server that did not lowercase the name is read the same.
        headers = [(b"X-Scheme", b"https"), (b"x-forwarded-proto", b"http")]

        assert gateway.arrived_over_tls({"type": "http", "client": None, "headers": headers})
        assert not gateway.arrived_over_tls(
            {"type": "http", "client": ("10.0.0.7", 1), "headers": headers}
        )

    def test_a_tls_connection_from_the_gateway_passes(self) -> None:
        app = _app(termination=_gateway("10.0.0.0/8"))

        assert _client(app, client=("10.0.0.7", 4711)).get("/ok").status_code == 200

    def test_a_peer_that_is_not_an_address_is_not_trusted(self) -> None:
        # Not a peer without an address either, which "unix" trusts.
        trusted = TrustedProxies.parse(["10.0.0.0/8", "unix"])

        assert not trusted.trusts_peer({"client": ("testclient", 1)})


class TestHsts:
    def test_direct_sends_it_on_a_tls_response(self) -> None:
        response = _client(_app(termination=Direct(hsts_max_age=31536000))).get("/ok")

        assert response.headers["strict-transport-security"] == "max-age=31536000"

    def test_direct_sends_it_on_a_tls_upgrade(self) -> None:
        app = _app(termination=Direct(hsts_max_age=60))

        with _client(app).websocket_connect("wss://testserver/ws") as websocket:
            headers = websocket.extra_headers or []  # pyright: ignore[reportUnknownMemberType]

            assert (b"strict-transport-security", b"max-age=60") in headers

    def test_a_routes_own_value_is_kept(self) -> None:
        response = _client(_app(termination=Direct(hsts_max_age=60))).get("/own-hsts")

        assert response.headers["strict-transport-security"] == "max-age=1"

    def test_never_on_a_plaintext_response(self, spy: MagicMock) -> None:
        app = _app(termination=Direct(hsts_max_age=60), ctx_dep=_Ctx(TransportGuard()))

        assert "strict-transport-security" not in _client(app, _HTTP).get("/ok").headers

    def test_not_without_a_max_age_nor_under_a_gateway(self) -> None:
        assert "strict-transport-security" not in _client(_app()).get("/ok").headers

        app = _app(termination=_gateway("10.0.0.0/8"))
        response = _client(app, client=("10.0.0.7", 4711)).get("/ok")

        assert "strict-transport-security" not in response.headers


class TestCredentialCap:
    @pytest.mark.parametrize("header", ["Authorization", "Cookie", "Sec-WebSocket-Protocol"])
    def test_a_header_over_the_cap_gives_431_before_the_app_sees_it(self, header: str) -> None:
        app = _app(max_credential_bytes=64)
        response = _client(app).get("/ok", headers={header: "x" * 65})

        assert (response.status_code, response.json()["code"]) == (
            431,
            "inbound_credential_too_large",
        )
        assert response.headers["cache-control"] == "no-store"
        assert app.state.seen == []

    def test_a_header_at_the_cap_passes(self) -> None:
        assert (
            _client(_app(max_credential_bytes=64))
            .get("/ok", headers={"Cookie": "x" * 64})
            .status_code
            == 200
        )

    def test_every_instance_of_a_header_counts_together(self) -> None:
        response = _client(_app(max_credential_bytes=64)).get(
            "/ok", headers=[("Cookie", "a=" + "x" * 31), ("Cookie", "b=" + "x" * 31)]
        )

        assert response.status_code == 431

    def test_a_name_in_any_case_counts(self) -> None:
        guard = InboundTransportGuard(
            _app(), termination=Direct(), ctx_dep=_Ctx(), max_credential_bytes=64
        )

        assert guard.credential_too_large({"headers": [(b"Authorization", b"x" * 65)]})
        assert not guard.credential_too_large({"headers": [(b"X-Other", b"x" * 65)]})

    def test_it_refuses_in_report_mode_and_outside_production(self) -> None:
        app = _app(max_credential_bytes=64, ctx_dep=_Ctx(TransportGuard()))

        assert _client(app).get("/ok", headers={"Authorization": "x" * 65}).status_code == 431

    def test_an_upgrade_over_the_cap_is_closed_before_accept(self) -> None:
        client = _client(_app(max_credential_bytes=64))
        upgrade = client.websocket_connect("wss://testserver/ws", subprotocols=["x" * 65])

        with pytest.raises(WebSocketDisconnect) as closed, upgrade:
            pass

        assert closed.value.code == WS_POLICY_VIOLATION

    def test_a_refusal_never_echoes_the_credential(self) -> None:
        response = _client(_app(max_credential_bytes=8)).get(
            "/ok", headers={"Authorization": _SECRET}
        )

        assert "s3cr3t" not in response.text
        assert response.json()["context"] == {"max_bytes": 8}

    def test_the_default_admits_a_capped_access_token_under_the_servers_head_limit(self) -> None:
        assert 8192 + len("Bearer ") <= DEFAULT_MAX_CREDENTIAL_BYTES < 16 * 1024

        token = "Bearer " + "x" * 8192

        assert _client(_app()).get("/ok", headers={"Authorization": token}).status_code == 200

    def test_a_refusal_renders_in_the_apps_shape(self) -> None:
        app = _app(max_credential_bytes=8)
        register_exception_handlers(app, ErrorRendering(problem_documents=True))

        response = _client(app).get("/ok", headers={"Authorization": _SECRET})

        assert response.headers["content-type"] == PROBLEM_CONTENT_TYPE
        assert response.json()["status"] == 431


class TestOtherAsgiApps:
    def _mcp(self, **options: Any) -> Any:
        options.setdefault("termination", Direct())
        options.setdefault("ctx_dep", _Ctx())

        return InboundTransportGuard(FastMCP("orders").http_app(path="/"), **options)

    def _initialize(self, client: TestClient, **headers: str) -> Any:
        body = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "test", "version": "1"},
            },
        }

        return client.post(
            "/",
            content=json.dumps(body),
            headers={
                "Accept": "application/json, text/event-stream",
                "Content-Type": "application/json",
                **headers,
            },
        )

    def test_the_mcp_app_behaves_the_same(self) -> None:
        with _client(self._mcp(max_credential_bytes=64)) as client:
            assert self._initialize(client).status_code == 200
            assert self._initialize(client, Authorization="x" * 65).status_code == 431

        with _client(self._mcp(), _HTTP) as client:
            assert self._initialize(client).status_code == 403

    def _sio(self, **options: Any) -> Any:
        options.setdefault("termination", Direct())
        options.setdefault("ctx_dep", _Ctx())
        server = socketio.AsyncServer(async_mode="asgi")

        return InboundTransportGuard(build_socketio_asgi_app(server), **options)

    def test_the_socketio_app_behaves_the_same(self) -> None:
        handshake = "/socket.io/?EIO=4&transport=polling"
        client = _client(self._sio(max_credential_bytes=64))

        assert client.get(handshake).text.startswith("0{")
        assert client.get(handshake, headers={"Cookie": "x" * 65}).status_code == 431
        assert _client(self._sio(), _HTTP).get(handshake).status_code == 403


class TestWhereItSits:
    def _ordered(self, *middlewares: Any) -> FastAPI:
        app = FastAPI()

        for middleware in middlewares:
            if middleware is EdgeGuardMiddleware:
                app.add_middleware(middleware, origins={"http://testserver"})  # type: ignore[arg-type]

            elif middleware is InboundTransportGuard:
                app.add_middleware(middleware, termination=Direct(), ctx_dep=_Ctx())  # type: ignore[arg-type]

            elif middleware is AllowlistCORSMiddleware:
                app.add_middleware(middleware, allowed_origins=["http://localhost:5173"])  # type: ignore[arg-type]

            else:
                app.add_middleware(middleware)  # type: ignore[arg-type]

        return app

    def test_inside_the_edge_guard_passes_its_check(self) -> None:
        check_edge_guard(
            self._ordered(
                LoggingMiddleware,
                InboundTransportGuard,
                EdgeGuardMiddleware,
                AllowlistCORSMiddleware,
            )
        )

    def test_outside_the_edge_guard_is_refused(self) -> None:
        with pytest.raises(CoreException) as caught:
            check_edge_guard(self._ordered(EdgeGuardMiddleware, InboundTransportGuard))

        assert "InboundTransportGuard" in caught.value.summary


class TestSettings:
    @pytest.mark.parametrize(
        "options",
        [
            {"termination": "direct"},
            {"max_credential_bytes": 0},
            {"max_credential_bytes": True},
            {"max_credential_bytes": 1.5},
        ],
    )
    def test_a_malformed_setting_is_refused(self, options: dict[str, Any]) -> None:
        options = {"termination": Direct(), "ctx_dep": _Ctx(), **options}

        with pytest.raises(CoreException) as caught:
            InboundTransportGuard(_app(), **options)

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    @pytest.mark.parametrize("age", [-1, True, 1.0])
    def test_a_max_age_is_a_non_negative_int(self, age: Any) -> None:
        with pytest.raises(CoreException):
            Direct(hsts_max_age=age)

    @pytest.mark.parametrize(
        "options",
        [
            {"trusted": TrustedProxies()},
            {"trusted": ["10.0.0.0/8"]},
            {"trusted": TrustedProxies.parse(["10.0.0.0/8"]), "proto_header": " "},
        ],
    )
    def test_a_gateway_names_its_proxy(self, options: dict[str, Any]) -> None:
        with pytest.raises(CoreException):
            Gateway(**options)

    # Each would fail every request from the proxy, or never match a header, rather than boot.
    @pytest.mark.parametrize("name", ["X-Forwarded-Прото", " X-Forwarded-Proto", "X Proto"])
    def test_the_proto_header_is_a_header_name(self, name: str) -> None:
        with pytest.raises(CoreException) as caught:
            _gateway("10.0.0.0/8", proto_header=name)

        assert caught.value.kind is ExceptionKind.CONFIGURATION
