"""The edge guard: refuse a request for a host the app does not serve, an unsafe one from an
origin it does not accept, or a body over its path's cap, and set security headers on every
response."""

from forze_fastapi._compat import require_fastapi

require_fastapi()

# ....................... #

import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, Final, cast, final

import attrs
from starlette.middleware.cors import CORSMiddleware
from starlette.routing import compile_path
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.logging import Logger
from forze.base.primitives import str_frozenset, str_tuple
from forze.base.validators import require_bool_flags

from ..exceptions import build_core_exception_response
from ..security.value_objects import (
    _DEFAULT_PORTS,  # pyright: ignore[reportPrivateUsage]
    _SAFE_METHODS,  # pyright: ignore[reportPrivateUsage]
    OriginAllowlist,
    _normalize_origin,  # pyright: ignore[reportPrivateUsage]
    _scheme_of,  # pyright: ignore[reportPrivateUsage]
    origin_authority,
)
from ._routes import iter_effective_routes, iter_mounted_apps, request_paths
from .raw_websocket import WS_POLICY_VIOLATION

# ----------------------- #

_logger = Logger("fastapi.edge")

HOST_REFUSED: Final[str] = "edge_host_refused"
"""Error code of a request whose ``Host`` the app does not serve (421)."""

ORIGIN_REFUSED: Final[str] = "edge_origin_refused"
"""Error code of an unsafe request whose ``Origin`` the app does not accept (403)."""

BODY_TOO_LARGE: Final[str] = "edge_body_too_large"
"""Error code of a request whose body is larger than its path's cap (413)."""

_REFUSALS: Final[Mapping[str, tuple[int, ExceptionKind, str]]] = {
    HOST_REFUSED: (
        421,
        ExceptionKind.PRECONDITION,
        "The request names a host this application does not serve",
    ),
    ORIGIN_REFUSED: (
        403,
        ExceptionKind.AUTHORIZATION,
        "The request's origin may not make this request",
    ),
    BODY_TOO_LARGE: (
        413,
        ExceptionKind.VALIDATION,
        "The request body is larger than this route accepts",
    ),
}

_HTTP_1: Final[frozenset[str]] = frozenset({"1.0", "1.1"})

_HOST_VALUE = re.compile(
    r"^(?:\[[0-9a-f:.]+\]|[a-z0-9\-._~%]+)(?::(?P<port>[0-9]{1,5}))?$",
    re.IGNORECASE,
)
"""``host`` or ``host:port``, an IPv6 address in brackets, and nothing else: no wildcard."""

_ROUTE_PARAM = re.compile(r"{[^}:]+(?::(?P<convertor>[^}]+))?}")
_UUID_SAMPLE: Final[str] = "00000000-0000-0000-0000-000000000000"


# ....................... #


def _check_header_value(name: str, value: str | None) -> None:
    if value is None:
        return

    if "\r" in value or "\n" in value:
        raise exc.configuration(f"SecureHeaders.{name} holds a CR or LF")

    try:
        value.encode("latin-1")

    except UnicodeEncodeError as error:
        raise exc.configuration(
            f"SecureHeaders.{name} holds a character a header cannot carry (not latin-1)"
        ) from error


def _under(path: str, prefix: str) -> bool:
    return prefix == "/" or path == prefix or path.startswith(prefix + "/")


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SecureHeaders:
    """Security headers :class:`EdgeGuardMiddleware` sets on every response it passes or sends.

    A header the response already carries is kept, so a route's own value wins.
    """

    content_security_policy: str | None = None
    """``Content-Security-Policy`` for every response; none by default."""

    referrer_policy: str | None = "same-origin"
    """``Referrer-Policy``; ``None`` sends none. ``no-referrer`` is refused: under it a browser
    sends ``Origin: null`` on a form post from the app's own pages, which the guard refuses."""

    content_type_options: bool = True
    """Send ``X-Content-Type-Options: nosniff``."""

    no_store_prefixes: tuple[str, ...] = attrs.field(default=(), converter=str_tuple)
    """Path prefixes whose responses get ``Cache-Control: no-store``, matched on a segment
    boundary (``/api`` covers ``/api`` and ``/api/x``, not ``/apix``), against the full path
    or the path relative to the root path."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "content_type_options")

        _check_header_value("content_security_policy", self.content_security_policy)
        _check_header_value("referrer_policy", self.referrer_policy)

        tokens = (self.referrer_policy or "").lower().split(",")

        if "no-referrer" in (token.strip() for token in tokens):
            raise exc.configuration(
                "SecureHeaders.referrer_policy is no-referrer: a browser then sends "
                "Origin: null on a form post from the app's own pages, and the edge guard "
                "refuses it. Use same-origin."
            )

        for prefix in self.no_store_prefixes:
            if not prefix.startswith("/") or (prefix != "/" and prefix.endswith("/")):
                raise exc.configuration(
                    f"SecureHeaders.no_store_prefixes entry {prefix!r} must start with '/' "
                    "and not end with one"
                )

    # ....................... #

    def for_paths(self, paths: Iterable[str]) -> list[tuple[bytes, bytes]]:
        """The headers for a response to a request at *paths* (its full path, and its path
        relative to the root path), as ASGI header pairs."""

        headers: list[tuple[bytes, bytes]] = []

        if self.content_type_options:
            headers.append((b"x-content-type-options", b"nosniff"))

        if self.referrer_policy is not None:
            headers.append((b"referrer-policy", self.referrer_policy.encode("latin-1")))

        if self.content_security_policy is not None:
            headers.append(
                (b"content-security-policy", self.content_security_policy.encode("latin-1"))
            )

        if any(_under(path, prefix) for path in paths for prefix in self.no_store_prefixes):
            headers.append((b"cache-control", b"no-store"))

        return headers


# ....................... #


def _own_origins(origins: frozenset[str]) -> frozenset[str]:
    """The app's own origins, normalized, each an exact ``http`` or ``https`` origin."""

    if not origins:
        raise exc.configuration(
            "EdgeGuardMiddleware needs origins: the origins this application is served at"
        )

    parsed = OriginAllowlist.parse(origins, setting="origins")

    if parsed.ranges:
        raise exc.configuration(
            "EdgeGuardMiddleware.origins takes exact origins only: a port range names no "
            "Host. List a dev server's range in cross_origins."
        )

    # Parsing drops a default port, so only the entry as written still shows one.
    for entry in sorted(origins):
        _, port = cast("tuple[str, int | None]", origin_authority(entry))

        if port is not None and port == _DEFAULT_PORTS.get(_scheme_of(entry)):
            raise exc.configuration(
                f"EdgeGuardMiddleware.origins entry {entry!r} names its default port, and a "
                "browser never sends it in Origin: write it without the port"
            )

    default_port_hosts: dict[str, str] = {}

    for origin in sorted(parsed.exact):
        scheme = origin.partition("://")[0]
        _, port = cast("tuple[str, int | None]", origin_authority(origin))

        if scheme not in _DEFAULT_PORTS:
            raise exc.configuration(
                f"EdgeGuardMiddleware.origins entry {origin!r} is not an http or https origin"
            )

        if port is None:
            authority = origin.partition("://")[2]

            if (other := default_port_hosts.setdefault(authority, origin)) != origin:
                raise exc.configuration(
                    f"EdgeGuardMiddleware.origins lists {other!r} and {origin!r}, which differ "
                    "only in scheme and send the same Host. Serve the app over one of them."
                )

    return parsed.exact


def _accepted_hosts(own: frozenset[str], extra: frozenset[str]) -> frozenset[str]:
    """The ``Host`` values the guard accepts, lowercased."""

    hosts: set[str] = set()

    for origin in own:
        scheme, _, authority = origin.partition("://")
        hosts.add(authority)

        if cast("tuple[str, int | None]", origin_authority(origin))[1] is None:
            hosts.add(f"{authority}:{_DEFAULT_PORTS[scheme]}")

    for entry in extra:
        match = _HOST_VALUE.match(entry)

        if match is None or int(match["port"] or 0) > 65535:
            raise exc.configuration(
                f"EdgeGuardMiddleware.extra_hosts entry {entry!r} is not host or host:port"
            )

        hosts.add(entry.lower())

    return frozenset(hosts)


def _compile_templates(entries: Iterable[str], *, setting: str) -> dict[str, re.Pattern[str]]:
    """Each route template, compiled as Starlette compiles a route path."""

    compiled: dict[str, re.Pattern[str]] = {}

    for entry in sorted(entries):
        if not entry.startswith("/"):
            raise exc.configuration(
                f"EdgeGuardMiddleware.{setting} entry {entry!r} is not a route template: it "
                "must start with '/'"
            )

        try:
            compiled[entry] = compile_path(entry)[0]

        # Starlette asserts the convertor name; under -O the lookup raises KeyError instead.
        except (AssertionError, KeyError, ValueError) as error:
            raise exc.configuration(
                f"EdgeGuardMiddleware.{setting} entry {entry!r} is not a valid route template"
            ) from error

    return compiled


def _check_cap(cap: object, *, setting: str) -> int:
    if isinstance(cap, bool) or not isinstance(cap, int) or cap <= 0:
        raise exc.configuration(
            f"EdgeGuardMiddleware.{setting} must be a positive int (bytes), not {cap!r}"
        )

    return cap


def _compile_limits(
    max_body: object, limits: Mapping[str, object]
) -> tuple[tuple[re.Pattern[str], int], ...]:
    """Each ``body_limits`` template, compiled, with its cap; both kinds of cap checked."""

    if max_body is not None:
        _check_cap(max_body, setting="max_body")

    return tuple(
        (pattern, _check_cap(limits[entry], setting=f"body_limits[{entry!r}]"))
        for entry, pattern in _compile_templates(limits, setting="body_limits").items()
    )


def _declared_length(values: Sequence[str]) -> int | None:
    """The request's ``Content-Length``, or ``None`` when it is not one plain decimal value."""

    if len(values) != 1 or not (value := values[0].strip()).isascii() or not value.isdigit():
        return None

    try:
        return int(value)

    except ValueError:  # more digits than the interpreter converts
        return None


def _values(scope: Scope, name: bytes) -> list[str]:
    return [value.decode("latin-1") for key, value in scope.get("headers") or () if key == name]


def _refused_value(values: Sequence[str]) -> object:
    return values[0] if len(values) == 1 else (tuple(values) or None)


# ....................... #


@attrs.define(slots=True, frozen=True)
class EdgeGuardMiddleware:
    """Refuses a request for a host the app does not serve, and an unsafe one from an origin
    it does not accept, before anything else runs; sets security headers on every response.

    - **Host.** ``Host`` must be the authority of one of :attr:`origins`, with its default
      port written or left out, or one of :attr:`extra_hosts`: one header, exactly. Anything
      else answers ``421 edge_host_refused``.
    - **Origin.** A request with a method outside GET, HEAD, OPTIONS and TRACE must carry an
      ``Origin`` that is exactly one of :attr:`origins` or allowed by :attr:`cross_origins`,
      whether or not it carries a cookie. ``null`` and malformed values never pass. Only on a
      path matching :attr:`no_origin_paths` may it carry no ``Origin`` at all. Anything else
      answers ``403 edge_origin_refused``.
    - **Body.** On a path :attr:`max_body` or :attr:`body_limits` caps, a ``Content-Length``
      over the cap answers ``413 edge_body_too_large`` before the app runs. The body is also
      counted as it arrives, never buffered: once it passes the cap the guard sends that 413
      itself, unless the app already started a response, and the app's ``receive`` returns
      ``http.disconnect`` from then on, while what the app sends is dropped. On HTTP/1.x the
      413 carries ``Connection: close``, so the server closes the connection instead of
      draining the rest.
    - **WebSocket.** An upgrade gets the ``Host`` check, and the ``Origin`` check when it
      carries one; a refused one is closed with 1008 before it is accepted.
    - **Headers.** :attr:`headers` on every response through the guard, its own refusals
      included. A refusal always carries ``Cache-Control: no-store``.

    Refusals render in the app's ``ErrorRendering``. Add the guard with
    ``app.add_middleware`` after every other forze middleware and before
    ``AllowlistCORSMiddleware``, so that CORS is outermost and the guard runs next;
    :func:`check_edge_guard` refuses any other order.

    :raises CoreException: ``configuration`` for an empty or malformed setting.
    """

    app: ASGIApp
    """The next ASGI application."""

    origins: frozenset[str] = attrs.field(kw_only=True, converter=str_frozenset)
    """The origins this app is served at, each an exact ``scheme://host[:port]``."""

    cross_origins: frozenset[str] = attrs.field(
        kw_only=True, factory=frozenset, converter=str_frozenset
    )
    """Other origins allowed to send unsafe requests, as :class:`OriginAllowlist` entries
    (a port range on a loopback host for a dev server: ``http://localhost:5173-5199``)."""

    extra_hosts: frozenset[str] = attrs.field(
        kw_only=True, factory=frozenset, converter=str_frozenset
    )
    """Exact ``host[:port]`` values accepted in ``Host`` beyond those of :attr:`origins`, such
    as the address a probe sends."""

    no_origin_paths: frozenset[str] = attrs.field(
        kw_only=True, factory=frozenset, converter=str_frozenset
    )
    """Route templates (``/api/t/{token}/{rest:path}``) on which an unsafe request may carry
    no ``Origin``, matched against the full path or the path relative to the root path. A
    foreign or ``null`` origin is refused there too."""

    max_body: int | None = attrs.field(kw_only=True, default=None)
    """The default body cap, in bytes; ``None`` caps only the paths :attr:`body_limits`
    names."""

    body_limits: Mapping[str, int] = attrs.field(kw_only=True, factory=dict)
    """Route templates (``/api/restore``) mapped to their own body cap, raising or lowering
    :attr:`max_body`, matched as :attr:`no_origin_paths` are. When several match a path, the
    smallest cap applies."""

    headers: SecureHeaders | None = attrs.field(kw_only=True, factory=SecureHeaders)
    """Security headers for every response; ``None`` sets none."""

    _own: frozenset[str] = attrs.field(
        init=False,
        default=attrs.Factory(lambda self: _own_origins(self.origins), takes_self=True),
    )
    _cross: OriginAllowlist = attrs.field(
        init=False,
        default=attrs.Factory(
            lambda self: OriginAllowlist.parse(self.cross_origins, setting="cross_origins"),
            takes_self=True,
        ),
    )
    _hosts: frozenset[str] = attrs.field(
        init=False,
        default=attrs.Factory(
            lambda self: _accepted_hosts(self._own, self.extra_hosts), takes_self=True
        ),
    )
    _exempt: tuple[re.Pattern[str], ...] = attrs.field(
        init=False,
        default=attrs.Factory(
            lambda self: tuple(
                _compile_templates(self.no_origin_paths, setting="no_origin_paths").values()
            ),
            takes_self=True,
        ),
    )
    _limits: tuple[tuple[re.Pattern[str], int], ...] = attrs.field(
        init=False,
        default=attrs.Factory(
            lambda self: _compile_limits(self.max_body, self.body_limits), takes_self=True
        ),
    )

    # ....................... #

    def host_refused(self, hosts: Sequence[str]) -> bool:
        """Whether a request with these ``Host`` header values fails the check: not exactly
        one value, or one the app does not serve. Pure, so testable without a request."""

        return len(hosts) != 1 or hosts[0].lower() not in self._hosts

    # ....................... #

    def origin_refused(
        self,
        *,
        method: str,
        origins: Sequence[str],
        path: str,
        root_path: str = "",
    ) -> bool:
        """Whether an HTTP request fails the ``Origin`` check. Pure, so testable without a
        request.

        :param method: The request method; a safe one always passes.
        :param origins: The request's ``Origin`` header values.
        :param path: The request path, matched against :attr:`no_origin_paths`.
        :param root_path: The request's root path, for the relative reading of a template.
        """

        if method.upper() in _SAFE_METHODS:
            return False

        if not origins:
            paths = request_paths({"path": path, "root_path": root_path})

            return not any(pattern.match(p) for pattern in self._exempt for p in paths)

        return self._origin_unknown(origins)

    # ....................... #

    def body_cap(self, *, path: str, root_path: str = "") -> int | None:
        """The body cap of a request at *path*, in bytes: the smallest of the
        :attr:`body_limits` entries matching it, else :attr:`max_body`; ``None`` when it is
        not capped. Pure, so testable without a request.

        :param path: The request path.
        :param root_path: The request's root path, for the relative reading of a template.
        """

        paths = request_paths({"path": path, "root_path": root_path})
        caps = [cap for pattern, cap in self._limits if any(pattern.match(p) for p in paths)]

        return min(caps, default=self.max_body)

    # ....................... #

    def _origin_unknown(self, origins: Sequence[str]) -> bool:
        if len(origins) != 1:
            return True

        origin = origins[0]

        # Only an exact origin can match: ``null``, a path or userinfo never does.
        if _normalize_origin(origin) != origin:
            return True

        return origin not in self._own and not self._cross.allows(origin)

    # ....................... #

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            await self._http(scope, receive, send)

        elif scope["type"] == "websocket":
            await self._websocket(scope, receive, send)

        else:
            await self.app(scope, receive, send)

    # ....................... #

    async def _http(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.headers is not None:
            send = _with_headers(send, self.headers.for_paths(request_paths(scope)))

        hosts = _values(scope, b"host")

        if self.host_refused(hosts):
            await _refuse(HOST_REFUSED, scope, receive, send, value=_refused_value(hosts))
            return

        origins = _values(scope, b"origin")

        if self.origin_refused(
            method=scope.get("method", "GET"),
            origins=origins,
            path=scope.get("path", ""),
            root_path=scope.get("root_path", ""),
        ):
            await _refuse(ORIGIN_REFUSED, scope, receive, send, value=_refused_value(origins))
            return

        cap = self.body_cap(path=scope.get("path", ""), root_path=scope.get("root_path", ""))

        if cap is None:
            await self.app(scope, receive, send)
            return

        declared = _declared_length(_values(scope, b"content-length"))

        if declared is not None and declared > cap:
            await _refuse(BODY_TOO_LARGE, scope, receive, send, value=declared, cap=cap)
            return

        await self._counted(scope, receive, send, cap=cap)

    # ....................... #

    async def _counted(self, scope: Scope, receive: Receive, send: Send, *, cap: int) -> None:
        """Run the app with its body counted, and cut off once it passes *cap*."""

        counted = 0
        started = cut = False

        async def counting_receive() -> Message:
            nonlocal counted, cut

            if cut:
                return {"type": "http.disconnect"}

            message = await receive()

            if message["type"] != "http.request":
                return message

            counted += len(message.get("body", b""))

            if counted <= cap:
                return message

            # The message that passes the cap never reaches the app.
            cut = True

            if started:
                _log_refusal(BODY_TOO_LARGE, scope, counted)

            else:
                await _refuse(BODY_TOO_LARGE, scope, receive, send, value=counted, cap=cap)

            return {"type": "http.disconnect"}

        async def cut_send(message: Message) -> None:
            nonlocal started

            if cut:
                return

            started = started or message["type"] == "http.response.start"
            await send(message)

        await self.app(scope, counting_receive, cut_send)

    # ....................... #

    async def _websocket(self, scope: Scope, receive: Receive, send: Send) -> None:
        hosts = _values(scope, b"host")
        origins = _values(scope, b"origin")
        code: str | None = None
        value: object = None

        if self.host_refused(hosts):
            code, value = HOST_REFUSED, _refused_value(hosts)

        elif origins and self._origin_unknown(origins):
            code, value = ORIGIN_REFUSED, _refused_value(origins)

        if code is None:
            await self.app(scope, receive, send)
            return

        _log_refusal(code, scope, value)

        # Sent before ``websocket.accept``: the server rejects the upgrade handshake.
        await send({"type": "websocket.close", "code": WS_POLICY_VIOLATION, "reason": code})


# ....................... #


_RESPONSE_STARTS: Final[frozenset[str]] = frozenset(
    {"http.response.start", "websocket.accept", "websocket.http.response.start"}
)


def _with_headers(send: Send, extra: list[tuple[bytes, bytes]]) -> Send:
    """*send*, adding each of *extra* to the response start, or to the upgrade's accept or
    denial, unless it already carries it."""

    async def send_with_headers(message: Message) -> None:
        if message["type"] in _RESPONSE_STARTS:
            headers = list(message.get("headers") or ())
            present = {bytes(name).lower() for name, _ in headers}
            headers.extend(pair for pair in extra if pair[0] not in present)
            message = {**message, "headers": headers}

        await send(message)

    return send_with_headers


def _log_refusal(code: str, scope: Scope, value: object) -> None:
    _logger.info(
        "Edge guard refused a request",
        code=code,
        method=scope.get("method", "GET"),
        path=scope.get("path", ""),
        value=repr(value)[:200],
    )


async def _refuse(
    code: str,
    scope: Scope,
    receive: Receive,
    send: Send,
    *,
    value: object,
    cap: int | None = None,
) -> None:
    status, kind, message = _REFUSALS[code]

    _log_refusal(code, scope, value)

    details = None if cap is None else {"max_body": cap}
    error = CoreException.of(kind, message, code=code, details=details)
    response = build_core_exception_response(error, scope, status=status)
    response.headers["Cache-Control"] = "no-store"

    # The server then closes the connection instead of draining an unbounded body.
    if cap is not None and scope.get("http_version", "1.1") in _HTTP_1:
        response.headers["Connection"] = "close"

    await response(scope, receive, send)


# ....................... #


def check_edge_guard(app: Any) -> None:
    """Refuse an :class:`EdgeGuardMiddleware` placed where it cannot guard.

    On *app* and every Starlette or FastAPI app mounted beneath it, fails the boot
    (``configuration``) when an app carries more than one guard; when a forze middleware other
    than a ``CORSMiddleware`` subclass is added after the guard, and so runs outside it (it
    would resolve a session for a request the guard refuses, and answer without the guard's
    headers); and when a ``no_origin_paths`` or ``body_limits`` template matches no route the
    app serves (the usual cause: a router included under a prefix, while the template names
    the route-local path). Middlewares from other packages are not judged.

    :func:`~forze_fastapi.run_startup_checks` runs it.
    """

    for level, scopes in iter_mounted_apps(app):
        _check_guard_level(level, scopes)


def _is_guard(cls: Any) -> bool:
    return isinstance(cls, type) and issubclass(cls, EdgeGuardMiddleware)


def _check_guard_level(app: Any, scopes: Callable[[str], list[Scope]]) -> None:
    stack = list(getattr(app, "user_middleware", ()))
    at = [index for index, entry in enumerate(stack) if _is_guard(getattr(entry, "cls", None))]

    if not at:
        return

    if len(at) > 1:
        raise exc.configuration(
            f"The application carries {len(at)} EdgeGuardMiddleware instances; add one."
        )

    # ``add_middleware`` puts each new middleware first: those before the guard wrap it.
    for entry in stack[: at[0]]:
        cls = getattr(entry, "cls", None)
        module = str(getattr(cls, "__module__", ""))

        if module.startswith("forze") and not (
            isinstance(cls, type) and issubclass(cls, CORSMiddleware)
        ):
            raise exc.configuration(
                f"{getattr(cls, '__name__', cls)} is added after EdgeGuardMiddleware, so it "
                "runs outside the guard: it handles requests the guard refuses, and answers "
                "without the guard's headers. Add the guard after every forze middleware "
                "except the CORS one, which goes last."
            )

    kwargs = cast("Mapping[str, Any]", getattr(stack[at[0]], "kwargs", None) or {})
    templates = [
        (setting, entry, pattern)
        for setting in ("no_origin_paths", "body_limits")
        for entry, pattern in _compile_templates(
            cast("Iterable[str]", kwargs.get(setting) or ()), setting=setting
        ).items()
    ]

    if not templates:
        return

    # A route path with parameters stands for the requests it serves: a sample value each.
    served = [
        scopes(_ROUTE_PARAM.sub(lambda m: _UUID_SAMPLE if m["convertor"] == "uuid" else "1", path))
        for path, _ in iter_effective_routes(app)
    ]

    for setting, entry, pattern in templates:
        if not any(
            all(any(pattern.match(p) for p in request_paths(scope)) for scope in seen)
            for seen in served
        ):
            raise exc.configuration(
                f"EdgeGuardMiddleware.{setting} lists {entry!r}, which matches no route "
                "this application serves. The guard runs before routing: name the full "
                "mounted path, every router prefix included (/api/hook, not /hook); on an "
                "application mounted under a prefix, the full path or the path relative to "
                "the mount."
            )
