from forze_fastapi._compat import require_fastapi

require_fastapi()

# ....................... #

from collections.abc import Sequence
from typing import Final
from uuid import UUID

import attrs
from fastapi import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from forze.application.contracts.envelope import HTTP_HEADER_DEADLINE_BUDGET
from forze.application.execution.context import (
    ExecutionContextFactory,
    InvocationMetadata,
    InvocationSurface,
)
from forze.application.execution.ingress import mint_invocation_metadata
from forze.base.primitives import str_frozenset, str_tuple
from forze.base.validators import require_bool_flags

from ._routes import path_is_listed
from .address import FORWARDED_FOR_HEADER, TrustedProxies, client_address
from .raw_websocket import refuse_raw_websocket, websocket_scope_refused

# ----------------------- #

IDEMPOTENCY_KEY_HEADER: Final[str] = "Idempotency-Key"
"""Canonical idempotency key header name (per the IETF httpapi draft).

Default for :attr:`InvocationMetadataMiddleware.idem_header` and the name the
generated route OpenAPI documents for idempotency-capable operations. If an app
overrides ``idem_header``, the documented header name will not match — making
the projection follow the override is a follow-up."""


@attrs.define(slots=True, frozen=True)
class InvocationMetadataMiddleware:
    """Middleware that binds invocation metadata and the request's client address"""

    app: ASGIApp
    """The next ASGI application."""

    ctx_dep: ExecutionContextFactory = attrs.field(kw_only=True)
    """The dependency to resolve the execution context."""

    exec_header: str = attrs.field(default="X-Request-ID", kw_only=True)
    """Header name for the execution id. Only for injection purposes."""

    corr_header: str = attrs.field(default="X-Correlation-ID", kw_only=True)
    """Header name for the correlation id."""

    caus_header: str = attrs.field(default="X-Causation-ID", kw_only=True)
    """Header name for the causation id."""

    deadline_header: str = attrs.field(default=HTTP_HEADER_DEADLINE_BUDGET, kw_only=True)
    """Header carrying the caller's remaining time budget in seconds."""

    bind_deadline_from_header: bool = attrs.field(default=False, kw_only=True)
    """Honor the deadline-budget header (opt-in: any client can send it).

    Low-risk by construction — binding is tighten-only, so a forged value can
    only shorten the sender's own request, never extend a deadline — but kept
    opt-in so honoring caller budgets is a declared trust decision. Enable for
    service-to-service surfaces where callers propagate budgets (the outbound
    HTTP adapter attaches this header automatically)."""

    idem_header: str = attrs.field(default=IDEMPOTENCY_KEY_HEADER, kw_only=True)
    """Header name for the idempotency key (canonical, per the IETF httpapi draft)."""

    allow_raw_websockets: bool = attrs.field(default=False, kw_only=True)
    """Let raw ``websocket`` scopes bypass this middleware (default ``False``: refuse).

    The invocation envelope (execution/correlation ids, idempotency, deadline) is
    bound for HTTP scopes only, so a websocket route would run without it. Enabling
    this is a declared decision that the app owns the envelope on websocket routes.
    """

    allowed_websocket_paths: frozenset[str] = attrs.field(
        default=frozenset(), kw_only=True, converter=str_frozenset
    )
    """Exact paths whose websocket scopes pass through (governed routes only).

    The narrow alternative to the app-wide ``allow_raw_websockets`` hatch: list the
    framework-attached websocket routes, which bind their own per-frame envelope.
    Exact paths, never prefixes: the full path, or on a mounted application the path
    relative to the mount, read as ``SecurityContextMiddleware.anonymous_paths`` reads them.
    """

    bypass_paths: frozenset[str] = attrs.field(
        default=frozenset(), kw_only=True, converter=str_frozenset
    )
    """Exact HTTP paths this middleware does not run for.

    Liveness must not depend on anything: this middleware resolves the execution
    context on every request, so in front of a probe path it answers 500 while the
    runtime scope is not yet open — which is precisely the window a liveness probe
    exists to observe. Exact paths, never prefixes. Entries are the **full path** (router
    prefixes included) or, on a mounted application, the path relative to the mount, the
    same as ``allowed_websocket_paths``: this middleware runs before routing, so a
    router-prefix mismatch simply never matches and the probe goes on failing —
    :func:`~forze_fastapi.middlewares.check_bypass_paths` (run by
    :func:`~forze_fastapi.run_startup_checks`) fails the boot on that rather than letting
    the probe 500."""

    trusted_proxies: Sequence[str] = attrs.field(default=(), kw_only=True, converter=str_tuple)
    """Networks of the proxies in front of the app (``"10.0.0.0/8"``, ``"fd00::/8"``), or
    ``"unix"`` for a Unix socket peer, whose :attr:`forwarded_header` names the client.

    Empty (default): the client address is the peer. Name the proxies' own networks, never every
    network (``0.0.0.0/0`` and ``::/0`` are refused, ``source_trust_all_refused``), and use either
    this or the server's own proxy-header handling, not both. The address is bound for the
    request (``ctx.inv_ctx.get_client_address()``) and keys the authn source limit."""

    forwarded_header: str = attrs.field(default=FORWARDED_FOR_HEADER, kw_only=True)
    """Header the trusted proxies write the client's address into, as a comma-separated list."""

    _trusted: TrustedProxies = attrs.field(
        init=False,
        repr=False,
        default=attrs.Factory(
            lambda self: TrustedProxies.parse(self.trusted_proxies), takes_self=True
        ),
    )

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_raw_websockets", "bind_deadline_from_header")

    # ....................... #

    @staticmethod
    def _parse_uuid_header(raw: str | None) -> UUID | None:
        """Parse an advisory UUID header, ignoring malformed values."""

        if not raw:
            return None

        try:
            return UUID(raw)

        except ValueError:
            return None

    # ....................... #

    def _decode_metadata(self, request: Request) -> InvocationMetadata:
        # The headers are advisory client input: fall back to a fresh id
        # (or no causation) instead of failing the request on garbage values.
        # The surface is this boundary's own; no header is read for it.
        return mint_invocation_metadata(
            surface=InvocationSurface.HTTP,
            correlation_id=self._parse_uuid_header(request.headers.get(self.corr_header)),
            causation_id=self._parse_uuid_header(request.headers.get(self.caus_header)),
        )

    # ....................... #

    def _encode_metadata(
        self,
        headers: list[tuple[bytes, bytes]],
        metadata: InvocationMetadata,
    ) -> list[tuple[bytes, bytes]]:
        _headers = list(headers)

        _headers.extend(
            [
                (
                    self.exec_header.encode("latin-1"),
                    str(metadata.execution_id).encode("latin-1"),
                ),
                (
                    self.corr_header.encode("latin-1"),
                    str(metadata.correlation_id).encode("latin-1"),
                ),
            ]
        )

        if metadata.causation_id is not None:
            _headers.append(
                (
                    self.caus_header.encode("latin-1"),
                    str(metadata.causation_id).encode("latin-1"),
                )
            )

        return _headers

    # ....................... #

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            if websocket_scope_refused(
                scope,
                allow_raw_websockets=self.allow_raw_websockets,
                allowed_websocket_paths=self.allowed_websocket_paths,
            ):
                await refuse_raw_websocket(scope, receive, send)
                return

            await self.app(scope, receive, send)
            return

        if path_is_listed(self.bypass_paths, scope):
            await self.app(scope, receive, send)
            return

        request = Request(scope, receive)
        ctx = self.ctx_dep()
        # Forze binds its own invocation envelope (request/correlation/causation ids) below. W3C
        # trace-context (``traceparent``) extraction is intentionally NOT done here: add the standard
        # ``opentelemetry-instrumentation-fastapi`` for inbound HTTP — it creates the server span and
        # establishes the upstream context, which the operation span then nests under. Doing it here too
        # would re-parent past that server span. (Forze does propagate trace context where OTel cannot:
        # the async outbox→inbox envelope and outbound HTTP — see ``tracing.propagation``.)
        metadata = self._decode_metadata(request)
        idempotency_key = request.headers.get(self.idem_header) or None
        budget = (
            _parse_budget_header(request.headers.get(self.deadline_header))
            if self.bind_deadline_from_header
            else None
        )

        async def send_wrapper(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                headers = self._encode_metadata(headers, metadata)
                message["headers"] = headers

            await send(message)

        address = client_address(scope, self._trusted, forwarded_header=self.forwarded_header)

        with (
            ctx.inv_ctx.bind_metadata(metadata=metadata),
            ctx.inv_ctx.bind_client_address(address),
            ctx.inv_ctx.bind_idempotency(idempotency_key),
            # None is a no-op passthrough; a bound budget is tighten-only.
            ctx.inv_ctx.bind_deadline(budget),
        ):
            await self.app(scope, receive, send_wrapper)


# ....................... #


def _parse_budget_header(value: str | None) -> float | None:
    """Best-effort positive-seconds parse; malformed values are ignored."""

    if value is None:
        return None

    try:
        budget = float(value)

    except ValueError:
        return None

    if budget <= 0 or budget != budget or budget == float("inf"):
        return None

    return budget
