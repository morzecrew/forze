"""Where TLS ends for inbound requests: refuse a request that did not arrive over TLS by the
app's declaration, cap the size of its credential headers, and send HSTS where the app itself
terminates TLS."""

from forze_fastapi._compat import require_fastapi

require_fastapi()

# ....................... #

import re
from collections.abc import Mapping
from typing import Final, final

import attrs
from starlette.types import ASGIApp, Receive, Scope, Send

from forze.application.contracts.transport import PLAINTEXT, transport_guard_of
from forze.application.execution.context import ExecutionContextFactory
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.logging import Logger

from ..exceptions import build_core_exception_response
from .address import TrustedProxies
from .edge import _with_headers  # pyright: ignore[reportPrivateUsage]
from .raw_websocket import WS_POLICY_VIOLATION

# ----------------------- #

_logger = Logger("fastapi.transport")

INBOUND_TARGET: Final[str] = "forze_fastapi:InboundTransportGuard"
"""The target a plaintext request is judged under: an ``Exempt`` naming it lets such requests
through in production."""

PLAINTEXT_REFUSED: Final[str] = "inbound_plaintext_refused"
"""Error code of a request that did not arrive over TLS, refused in production (403)."""

CREDENTIAL_TOO_LARGE: Final[str] = "inbound_credential_too_large"
"""Error code of a request whose credential header is over the cap (431)."""

_REFUSALS: Final[Mapping[str, tuple[int, ExceptionKind, str]]] = {
    PLAINTEXT_REFUSED: (403, ExceptionKind.PRECONDITION, "The request did not arrive over TLS"),
    CREDENTIAL_TOO_LARGE: (
        431,
        ExceptionKind.VALIDATION,
        "A credential header is larger than this application accepts",
    ),
}

DEFAULT_MAX_CREDENTIAL_BYTES: Final[int] = 12 * 1024
"""The default cap on each credential header. It admits an 8,192-byte access token with its
``Bearer`` scheme, and stays under the 16 KiB h11 buffers for a request head that arrives in
parts. uvicorn's httptools parser sets no limit at all, so there the cap is the only bound."""

_CREDENTIAL_HEADERS: Final[frozenset[bytes]] = frozenset(
    {b"authorization", b"cookie", b"sec-websocket-protocol"}
)
_TLS_SCHEMES: Final[frozenset[str]] = frozenset({"https", "wss"})
_HEADER_NAME: Final[re.Pattern[str]] = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")


def _scope_tls(scope: Scope) -> bool:
    return scope.get("scheme") in _TLS_SCHEMES


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Direct:
    """The ASGI server terminates TLS: a request arrived over TLS when its scope's scheme is
    ``https`` or ``wss``."""

    hsts_max_age: int | None = None
    """Seconds for the ``Strict-Transport-Security`` header on every response to a TLS request;
    ``None`` (default) sends none."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        age = self.hsts_max_age

        if age is not None and (isinstance(age, bool) or not isinstance(age, int) or age < 0):
            raise exc.configuration(
                f"Direct.hsts_max_age must be a non-negative int (seconds) or None, not {age!r}"
            )

    # ....................... #

    def arrived_over_tls(self, scope: Scope) -> bool:
        """Whether the request in *scope* arrived over TLS."""

        return _scope_tls(scope)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Gateway:
    """A proxy terminates TLS and forwards to this app.

    A request arrived over TLS when its scope's scheme is ``https`` or ``wss`` (the proxy
    connected over TLS), or when its immediate peer is one of :attr:`trusted` and the rightmost
    :attr:`proto_header` value is ``https`` or ``wss``. Every other forwarded header is ignored,
    and so is :attr:`proto_header` from any other peer.
    """

    trusted: TrustedProxies
    """The proxies whose :attr:`proto_header` counts, as the client-address walk trusts them:
    ``TrustedProxies.parse(["10.0.0.0/8"])``."""

    proto_header: str = "X-Forwarded-Proto"
    """Header the proxy writes the scheme it received into."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not isinstance(self.trusted, TrustedProxies) or not (
            self.trusted.networks or self.trusted.unix
        ):
            raise exc.configuration(
                "Gateway.trusted must be a TrustedProxies naming the proxy that terminates TLS"
            )

        # An HTTP token: anything else fails every request from the proxy, or matches no header.
        if not isinstance(self.proto_header, str) or not _HEADER_NAME.fullmatch(self.proto_header):
            raise exc.configuration("Gateway.proto_header must be a header name")

    # ....................... #

    def arrived_over_tls(self, scope: Scope) -> bool:
        """Whether the request in *scope* arrived over TLS."""

        if _scope_tls(scope):
            return True

        if not self.trusted.trusts_peer(scope):
            return False

        name = self.proto_header.lower().encode("latin-1")
        values = [
            bytes(value).decode("latin-1")
            for key, value in scope.get("headers") or ()
            if bytes(key).lower() == name
        ]

        # The proxy appends its own value last; a client can only add entries before it.
        return bool(values) and ",".join(values).rsplit(",", 1)[-1].strip().lower() in _TLS_SCHEMES


# ....................... #


def _hsts_of(termination: object) -> list[tuple[bytes, bytes]]:
    if not isinstance(termination, Direct) or termination.hsts_max_age is None:
        return []

    return [(b"strict-transport-security", f"max-age={termination.hsts_max_age}".encode())]


@attrs.define(slots=True, frozen=True)
class InboundTransportGuard:
    """Refuses a request that did not arrive over TLS by :attr:`termination`, and one whose
    credential header is over :attr:`max_credential_bytes`, before anything else it wraps runs.

    - **TLS.** A request that did not arrive over TLS is judged by the runtime's transport floor
      (``ProductionPosture.transport``), read through :attr:`ctx_dep`, under the target
      :data:`INBOUND_TARGET` and the rule ``plaintext transport``. With ``enforce=True`` in
      production, and no ``Exempt`` naming the target, it answers ``403
      inbound_plaintext_refused``. Otherwise the finding is logged once per process, under
      ``transport.leg.below_floor``, and the request passes.
    - **Credential headers.** ``Authorization``, ``Cookie`` and ``Sec-WebSocket-Protocol`` are
      each capped at :attr:`max_credential_bytes`, every instance of one header counted
      together. A request over the cap answers ``431 inbound_credential_too_large``, in every
      environment.
    - **HSTS.** Under :class:`Direct` with ``hsts_max_age``, every response to a TLS request gets
      ``Strict-Transport-Security``, unless it already carries one. Under :class:`Gateway` the
      header is the gateway's to send.
    - **WebSocket.** A refused upgrade is closed with 1008 before it is accepted.

    Refusals render in the app's ``ErrorRendering`` and carry ``Cache-Control: no-store``. On a
    FastAPI app, add it with ``app.add_middleware`` after every other forze middleware but the
    edge guard and the CORS one, so it runs inside the edge guard and before anything reads a
    credential. A Socket.IO or MCP ASGI app served on its own is wrapped:
    ``InboundTransportGuard(asgi_app, termination=..., ctx_dep=...)``.

    :raises CoreException: ``configuration`` for a malformed setting.
    """

    app: ASGIApp
    """The next ASGI application."""

    termination: Direct | Gateway = attrs.field(kw_only=True)
    """Where TLS ends for this app."""

    ctx_dep: ExecutionContextFactory = attrs.field(kw_only=True)
    """The execution context factory, such as ``runtime.get_context``; the runtime's transport
    guard is read through it when a request did not arrive over TLS."""

    max_credential_bytes: int = attrs.field(kw_only=True, default=DEFAULT_MAX_CREDENTIAL_BYTES)
    """The cap on each credential header, in bytes."""

    _hsts: list[tuple[bytes, bytes]] = attrs.field(
        init=False,
        default=attrs.Factory(lambda self: _hsts_of(self.termination), takes_self=True),
    )

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not isinstance(self.termination, (Direct, Gateway)):
            raise exc.configuration("InboundTransportGuard.termination must be Direct or Gateway")

        cap = self.max_credential_bytes

        if isinstance(cap, bool) or not isinstance(cap, int) or cap <= 0:
            raise exc.configuration(
                "InboundTransportGuard.max_credential_bytes must be a positive int (bytes), "
                f"not {cap!r}"
            )

    # ....................... #

    def credential_too_large(self, scope: Scope) -> bool:
        """Whether a credential header of the request in *scope* is over the cap. Pure."""

        sizes: dict[bytes, int] = {}

        for key, value in scope.get("headers") or ():
            name = bytes(key).lower()

            if name in _CREDENTIAL_HEADERS:
                sizes[name] = sizes.get(name, 0) + len(value)

        return any(size > self.max_credential_bytes for size in sizes.values())

    # ....................... #

    def _plaintext_refused(self) -> bool:
        guard = transport_guard_of(self.ctx_dep().deps)

        if guard.refuses(INBOUND_TARGET):
            return True

        guard.report(INBOUND_TARGET, (PLAINTEXT,))

        return False

    # ....................... #

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return

        tls = self.termination.arrived_over_tls(scope)

        if tls and self._hsts and scope["type"] == "http":
            send = _with_headers(send, self._hsts)

        if not tls and self._plaintext_refused():
            await _refuse(PLAINTEXT_REFUSED, scope, receive, send)

        elif self.credential_too_large(scope):
            await _refuse(CREDENTIAL_TOO_LARGE, scope, receive, send, cap=self.max_credential_bytes)

        else:
            await self.app(scope, receive, send)


# ....................... #


async def _refuse(
    code: str,
    scope: Scope,
    receive: Receive,
    send: Send,
    *,
    cap: int | None = None,
) -> None:
    _logger.info(
        "Inbound transport guard refused a request",
        code=code,
        method=scope.get("method", "GET"),
        path=scope.get("path", ""),
    )

    if scope["type"] == "websocket":
        # Sent before ``websocket.accept``: the server rejects the upgrade handshake.
        await send({"type": "websocket.close", "code": WS_POLICY_VIOLATION, "reason": code})
        return

    status, kind, message = _REFUSALS[code]
    details = None if cap is None else {"max_bytes": cap}
    error = CoreException.of(kind, message, code=code, details=details)
    response = build_core_exception_response(error, scope, status=status)
    response.headers["Cache-Control"] = "no-store"

    await response(scope, receive, send)
