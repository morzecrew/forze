"""Async HTTP client wrapper using httpx."""

import asyncio
import ipaddress
import ssl
import zlib
from collections.abc import AsyncGenerator, AsyncIterator, Iterator, Mapping
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime
from functools import partial
from typing import Any, Final, cast, final
from urllib.parse import SplitResult, unquote, urlsplit, urlunsplit
from weakref import WeakKeyDictionary

from forze_http._compat import require_http

require_http()

# ....................... #

import attrs
import httpx

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TRANSPORT_REFUSED,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
    env_proxied_schemes,
    env_proxy_snapshot,
    group_readable,
)
from forze.application.contracts.transport.evidence import MAX_ORIGINS
from forze.base.exceptions import CoreException, exc
from forze.base.exceptions._utils import reraise_mapped
from forze.base.primitives import GuardedLifecycle, JsonDict, utcnow

from .._logger import logger
from .cleartext import is_absolute_url
from .errors import RETRY_AFTER_HEADERS_EXTENSION, exc_interceptor
from .port import HttpClientPort
from .transport import leg_for_policy, policy_verify
from .value_objects import HttpConfig, RetryAfterHeader

# ----------------------- #


def _merge_url(base_url: str | None, url: str) -> str:
    if is_absolute_url(url):
        return url

    if base_url is None:
        raise exc.configuration("Relative HTTP URL requires a configured base_url")

    return f"{base_url.rstrip('/')}/{url.lstrip('/')}"


def _origin_url(url: str) -> str:
    parts = urlsplit(_redact_url(url) or "")
    return urlunsplit((parts.scheme, parts.netloc, "", "", ""))


# ....................... #


def _redact_url(url: str | None) -> str | None:
    """Strip any ``user:pass@`` userinfo from *url* so credentials never reach logs."""

    if not url:
        return url

    parts = urlsplit(url)

    if "@" not in parts.netloc:
        return url

    hostinfo = parts.netloc.rpartition("@")[2]
    return urlunsplit(parts._replace(netloc=hostinfo))


# ....................... #


_INFLATE_WBITS: Final = {"gzip": zlib.MAX_WBITS | 16, "deflate": zlib.MAX_WBITS}
"""The codings a cap can be held on as they decode, with their zlib window bits."""

_DECODED_CODINGS: Final = frozenset({*_INFLATE_WBITS, "br", "zstd"})
"""Every content coding httpx decodes; it passes any other through as it arrived."""

_ACCEPT_ENCODING_UNDER_CAP: Final = "gzip, deflate"
"""What a client with ``max_response_bytes`` set asks for: the codings it can bound."""


# ....................... #


def _raw(response: httpx.Response) -> AsyncIterator[bytes]:
    """*response*'s body as it arrived, not decoded.

    The stream itself rather than ``aiter_raw``, which refuses a body already read: an
    in-memory response (a mock, an ASGI app) arrives read, and its stream still holds the
    bytes as they were sent.
    """

    return aiter(cast(httpx.AsyncByteStream, response.stream))


# ....................... #


@final
class _DecodedCap:
    """A body's decoded size, counted as it arrives and refused once it passes *max_bytes*.

    Decodes as httpx does — gzip, and deflate with or without its zlib header — but never
    more than one byte past the cap in a step, so a small compressed chunk cannot expand
    far past it first. A coding it cannot bound (``br``, ``zstd``, or a stack of codings)
    is refused rather than left for httpx to decode unbounded.
    """

    def __init__(self, headers: httpx.Headers, max_bytes: int) -> None:
        declared = headers.get("content-encoding", "")
        codings = [c.strip().lower() for c in declared.split(",")]
        decoded = [c for c in codings if c in _DECODED_CODINGS]

        if len(decoded) > 1 or (decoded and decoded[0] not in _INFLATE_WBITS):
            raise exc.infrastructure(
                f"HTTP response content coding {declared!r} cannot be held to "
                f"max_response_bytes {max_bytes}"
            )

        self.__coding = decoded[0] if decoded else None
        self.__inflate = (
            zlib.decompressobj(_INFLATE_WBITS[self.__coding]) if self.__coding else None
        )
        self.__first = True
        self.__fed = False
        self.__max_bytes = max_bytes
        self.__total = 0

    # ....................... #

    def feed(self, chunk: bytes) -> bytes:
        """*chunk* decoded, refused once the body's decoded total passes the cap."""

        decoded = chunk if self.__inflate is None else self.__inflate_step(chunk)
        self.__fed = self.__fed or bool(chunk)
        self.__total += len(decoded)

        if self.__total > self.__max_bytes:
            raise exc.infrastructure(
                f"HTTP response body exceeded max_response_bytes {self.__max_bytes}"
            )

        return decoded

    # ....................... #

    def finish(self) -> None:
        """Refuse a compressed body that ended before its compressed stream did."""

        # An empty body (a HEAD answer, a 304) declares a coding and carries no stream at all.
        if self.__inflate is not None and self.__fed and not self.__inflate.eof:
            raise exc.infrastructure("HTTP response body ended before its content coding did")

    # ....................... #

    def __inflate_step(self, chunk: bytes) -> bytes:
        # One byte of room past the cap: output that fills it is over the cap and refused,
        # and output that does not means the whole chunk was consumed, so nothing is left
        # pending for a later step or a flush.
        room = self.__max_bytes - self.__total + 1
        first, self.__first = self.__first, False
        inflate = cast(Any, self.__inflate)

        try:
            return cast(bytes, inflate.decompress(chunk, room))

        except zlib.error as error:
            if first and self.__coding == "deflate":
                # A raw deflate stream with no zlib header, which httpx accepts as well.
                self.__inflate = zlib.decompressobj(-zlib.MAX_WBITS)

                return self.__inflate_step(chunk)

            raise exc.infrastructure("HTTP response body could not be decoded") from error


# ....................... #


async def _buffered(streaming: httpx.Response, max_bytes: int | None) -> httpx.Response:
    """*streaming* read whole, refused once it crosses *max_bytes*, as an in-memory response."""

    _refuse_declared_oversize(streaming, max_bytes)
    body = bytearray()

    if max_bytes is None:
        async for chunk in streaming.aiter_bytes():
            body.extend(chunk)

    else:
        cap = _DecodedCap(streaming.headers, max_bytes)

        async for chunk in _raw(streaming):
            body.extend(cap.feed(chunk))

        cap.finish()

    # The body is decoded now, so the headers stop describing an encoding: left in, httpx
    # decodes it a second time. Content-Length is dropped too and recomputed from the body.
    headers = streaming.headers.copy()
    headers.pop("content-encoding", None)
    headers.pop("content-length", None)

    return httpx.Response(
        status_code=streaming.status_code,
        headers=headers,
        content=bytes(body),
        request=streaming.request,
    )


# ....................... #


def _refuse_declared_oversize(streaming: httpx.Response, max_bytes: int | None) -> None:
    """Refuse *streaming* before its body is read when it declares more than *max_bytes*."""

    if max_bytes is not None:
        declared = streaming.headers.get("content-length")

        if declared is not None and int(declared) > max_bytes:
            raise exc.infrastructure(
                f"HTTP response Content-Length {declared} exceeds max_response_bytes {max_bytes}"
            )


# ....................... #


def _origin(url: str, parts: SplitResult) -> tuple[str, str, int | None] | None:
    """Scheme, canonical host and port of *url*, the port filled in from the scheme when
    omitted; an explicit port 0 stays 0."""

    return _canonical_origin(url, parts)


# ....................... #


_DEFAULT_PORTS: Final = {"http": 80, "https": 443}
_HOST_CHARS: Final = frozenset("abcdefghijklmnopqrstuvwxyz0123456789-_.")
_MAX_REFUSAL_DECODE_PASSES: Final = 8
_MAX_REFUSAL_PATH_LENGTH: Final = 8192


def _refusal_stages(value: str) -> list[str] | None:
    """*value* at every percent-decoding stage, or ``None`` when it does not decode or takes
    more than a bounded number of stages."""

    stages = [value]
    passes = 0

    try:
        while (decoded := unquote(value, errors="strict")) != value:
            passes += 1

            if passes > _MAX_REFUSAL_DECODE_PASSES:
                return None

            stages.append(decoded)
            value = decoded

    except UnicodeDecodeError:
        return None

    return stages


def _decode_percent(value: str) -> str | None:
    """*value* percent-decoded to a fixed point, as a lenient peer could read it, or ``None``
    when its percent escapes are not UTF-8 or do not settle in bounded stages."""

    stages = _refusal_stages(value)

    return None if stages is None else stages[-1]


def _ipv4_literal(host: str) -> str | None:
    """*host* as a dotted-quad IPv4 address if a resolver reads it as one, else ``None``."""

    parts = host.split(".")

    if not 1 <= len(parts) <= 4:
        return None

    numbers: list[int] = []

    for part in parts:
        if not part or any(char not in "0123456789abcdefABCDEFxX" for char in part):
            return None

        try:
            if part.lower().startswith("0x"):
                number = int(part[2:] or "0", 16)
            elif len(part) > 1 and part.startswith("0"):
                number = int(part, 8)
            else:
                number = int(part, 10)

        except ValueError:
            return None

        numbers.append(number)

    if any(number > 255 for number in numbers[:-1]) or numbers[-1] >= 256 ** (5 - len(numbers)):
        return None

    address = 0

    for number in numbers[:-1]:
        address = (address << 8) | number

    address = (address << (8 * (5 - len(numbers)))) | numbers[-1]

    return ".".join(str((address >> shift) & 0xFF) for shift in (24, 16, 8, 0))


def _canonical_host(raw_host: bytes) -> str | None:
    """*raw_host* canonicalized for origin matching, or ``None`` where it reads two ways."""

    decoded = _decode_percent(raw_host.decode("ascii"))

    if decoded is None:
        return None

    host = decoded.lower().rstrip(".")

    if not host:
        return None

    if ":" in host:
        try:
            # A zone id picks a local interface, not another host: an IPv6 address with one is
            # still the same address a refused service could listen on.
            address = ipaddress.ip_address(host.split("%", 1)[0])

        except ValueError:
            return None

        if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
            return str(address.ipv4_mapped)

        return address.compressed

    literal = _ipv4_literal(host)

    if literal is not None:
        return literal

    if host.startswith(".") or ".." in host or any(char not in _HOST_CHARS for char in host):
        return None

    return host


def _canonical_origin(url: str, parts: SplitResult) -> tuple[str, str, int | None] | None:
    """Scheme, canonical host and port of *url* for origin matching, or ``None`` if
    unreliable."""

    try:
        port = parts.port
        raw_host = httpx.URL(url).raw_host

    except (ValueError, httpx.InvalidURL):
        return None

    host = _canonical_host(raw_host)

    if host is None:
        return None

    scheme = parts.scheme.lower()

    return scheme, host, _DEFAULT_PORTS.get(scheme) if port is None else port


# ....................... #


def _is_under(url: str, base_url: str) -> bool:
    """Whether *url* is *base_url* or a path below it, on the same scheme, host and port.

    Compared part by part after parsing, never as text: ``https://api.example.com.evil.net``
    starts with ``https://api.example.com`` and is somewhere else. Fails closed on whatever
    could read differently at the far end — userinfo, a dot segment hidden behind percent
    encoding, a backslash some servers take for a slash, a port that does not parse, a
    ``;`` path parameter (servers that strip ``..;`` resolve it upward), and an escaped
    ``%`` (a server that decodes twice reads ``%252e%252e`` as ``..``).
    """

    try:
        target, base = urlsplit(url), urlsplit(base_url)

        target_origin = _origin(url, target)
        base_origin = _origin(base_url, base)

        if target_origin is None or base_origin is None or target_origin != base_origin:
            return False

    except ValueError:
        return False

    if target.username is not None or target.password is not None:
        return False

    if "%25" in target.path:
        return False

    decoded = unquote(target.path)

    if ";" in decoded or {".", ".."} & set(decoded.replace("\\", "/").split("/")):
        return False

    # Segment by segment, on the path as sent: `/v1` must not admit `/v1-admin`, and an
    # encoded slash in a segment stays part of that segment rather than opening a new one.
    prefix = base.path.rstrip("/").split("/")

    return target.path.split("/")[: len(prefix)] == prefix


# ....................... #


def _is_under_refusal(url: str, base_url: str) -> bool:
    """Whether *url* falls under *base_url* for enforcing a refusal.

    Unlike :func:`_is_under`, this keeps every path an admission check skips as unsafe: a
    refused service cannot be reached by a path parameter, encoded or double-encoded, on any
    segment of either side, or by an escaped ``%``. Origins are canonicalized too: a
    percent-encoded or trailing-dot host, an IDN, a legacy IPv4 literal and an IPv6 address
    written another way still name the refused service. Every percent-decoding stage of the
    path is checked, so a path that stays under the refused base before a later stage resolves
    it away is refused, and an ambiguous decoded delimiter or an overlong path fails closed.
    Origins are compared before any path decoding, and the path bound excludes the query, so
    long inputs elsewhere are not held by a refusal.
    """

    try:
        target, base = urlsplit(url), urlsplit(base_url)

    except ValueError:
        # Fail closed: an unparseable target may still reach the refused service.
        return True

    target_origin = _canonical_origin(url, target)
    base_origin = _canonical_origin(base_url, base)

    if target_origin is None or base_origin is None:
        return True

    if target_origin != base_origin:
        return False

    # Admission fails closed on userinfo; a refused service is never reached around it.
    if target.username is not None or target.password is not None:
        return True

    if max(len(target.path), len(base.path)) > _MAX_REFUSAL_PATH_LENGTH:
        return True

    prefix = _refusal_segments(base.path)

    if prefix is None:
        return True

    return _refusal_path_hits(target.path, prefix)


def _refusal_path_hits(path: str, prefix: list[str]) -> bool:
    """Whether any decoding stage of *path* is *prefix* or below it."""

    stages = _refusal_stages(path)

    if stages is None:
        return True

    for stage in stages:
        view = _refusal_stage(stage)

        if view is None:
            return True

        raw, resolved = view

        if raw[: len(prefix)] == prefix or resolved[: len(prefix)] == prefix:
            return True

    return False


def _refusal_segments(path: str) -> list[str] | None:
    """Resolved segments of the fully decoded *path*, or ``None`` where a decoding stage is
    unreadable."""

    stages = _refusal_stages(path)

    if stages is None:
        return None

    resolved: list[str] = []

    for stage in stages:
        view = _refusal_stage(stage)

        if view is None:
            return None

        resolved = view[1]

    return resolved


def _refusal_stage(path: str) -> tuple[list[str], list[str]] | None:
    """Segments of one decoding stage of *path*, before and after dot resolution: split on
    encoded slashes and backslashes, ``;`` parameters stripped, empty segments dropped, and
    ``None`` where a control character or decoded ``?`` or ``#`` leaves it unreadable."""

    raw: list[str] = []
    resolved: list[str] = []

    for part in path.split("/"):
        if any(ord(char) < 0x20 or ord(char) == 0x7F for char in part):
            return None

        for piece in part.replace("\\", "/").split("/"):
            if "?" in piece or "#" in piece:
                return None

            cleaned = piece.split(";", 1)[0]

            if cleaned in ("", "."):
                continue

            if cleaned == "..":
                raw.append(cleaned)

                if resolved:
                    resolved.pop()

                continue

            raw.append(cleaned)
            resolved.append(cleaned)

    return raw, resolved


# ....................... #


@final
class _WireRelay(httpx.AsyncByteStream):
    """*upstream*'s body as it arrived — not decoded — cut off once *cap* refuses it.

    Each chunk is decoded into *cap* before it is passed on, so whoever decodes it next
    never holds more than the cap allows: the decoded size is what costs memory.
    """

    def __init__(self, upstream: httpx.Response, cap: _DecodedCap | None) -> None:
        self.__upstream = upstream
        self.__cap = cap

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for chunk in _raw(self.__upstream):
            if self.__cap is not None:
                self.__cap.feed(chunk)

            yield chunk

        if self.__cap is not None:
            self.__cap.finish()

    async def aclose(self) -> None:
        await self.__upstream.aclose()


# ....................... #


@final
@attrs.define(slots=True)
class HttpClient(HttpClientPort):
    """Thin wrapper around :class:`httpx.AsyncClient`."""

    __client: httpx.AsyncClient | None = attrs.field(default=None, init=False)
    __transport: httpx.AsyncBaseTransport | None = attrs.field(default=None, init=False)
    __base_url: str | None = attrs.field(default=None, init=False)
    __proxied: frozenset[str] = attrs.field(factory=frozenset, init=False)
    """The schemes an environment proxy carried when the client was built, which httpx keeps."""
    __proxy_snapshot: tuple[tuple[str, str], ...] = attrs.field(default=(), init=False, repr=False)
    """The proxy endpoints an environment carried when the client was built."""
    __max_response_bytes: int | None = attrs.field(default=None, init=False)
    __retry_after_headers: tuple[RetryAfterHeader, ...] = attrs.field(default=(), init=False)
    __default_headers: dict[str, str] = attrs.field(factory=dict, init=False)
    __lifecycle: GuardedLifecycle = attrs.field(factory=GuardedLifecycle, init=False)
    __generation: int = attrs.field(default=0, init=False)
    """Lifecycle generation, bumped when the client closes and after each guard adoption; an
    adoption captured under an older generation is stale and leaves everything as it found it."""
    __in_flight: int = attrs.field(default=0, init=False)
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard each leg is admitted with: the latest one a call brought, the opening call's
    or a later one's, or one :meth:`admit_service` was given while the client was closed."""
    __built_with: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard whose policy the open client was built on, which a leg's facts follow."""
    __target: str = attrs.field(default="forze_http:HttpClient", init=False)
    __injected: bool = attrs.field(default=False, init=False)
    __admitted: list[tuple[str, str]] = attrs.field(factory=list, init=False)
    """Base URLs and targets whose leg was admitted; a destination under one is not judged
    again."""
    __services: list[tuple[str, str]] = attrs.field(factory=list, init=False)
    """Each declared service's base URL and target, judged when the client opens."""
    __refused: list[tuple[str, str, TransportGuard, bool]] = attrs.field(factory=list, init=False)
    """Each open leg whose admission under a stronger guard was refused: its base URL, target,
    the guard that refused it and whether it is the client's own (base URL) leg. A destination
    under one is judged under that guard, on the connection it actually runs on, until admitted
    again."""
    __destinations: list[tuple[str, str, ssl.SSLContext | None]] = attrs.field(
        factory=list, init=False
    )
    """Additional destination origins admitted by the request hook, for guard replacement."""
    # Cumulative drop events; a warning's count is the drops of the single event it reports.
    __destinations_omitted: int = attrs.field(default=0, init=False)
    """Destinations dropped by the per-target origin cap or an adoption remap, one per event."""
    __destinations_overflow_drops: dict[str, int] = attrs.field(factory=dict, init=False)
    """Each currently latched target's drop count in its active overflow episode."""
    __observing: bool = attrs.field(default=False, init=False)
    """Whether the open client reports each new connection's key exchange to its guard."""
    __seen: "WeakKeyDictionary[object, tuple[datetime, set[str]]]" = attrs.field(
        factory=WeakKeyDictionary, init=False
    )
    """Each connection's first response and the targets it was reported to: a pooled one is
    reported once to each, as of then."""
    __verify: ssl.SSLContext | None = attrs.field(default=None, init=False)
    """The context the open client's handshakes run on, where forze built one."""
    __verify_policy: TransportPolicy | None = attrs.field(default=None, init=False)
    """The policy that built :attr:`__verify`, or the one the shared client would use."""
    __settings: dict[str, Any] = attrs.field(factory=dict, init=False)
    """What the open client was built with, apart from its context, its hooks and its base."""
    __lanes: list[tuple[str, ssl.SSLContext, httpx.AsyncClient]] = attrs.field(
        factory=list, init=False
    )
    """Each service held to another key-exchange group list than the client's, or to none: its
    base URL, and the context and client its requests go through, since one context holds one
    list."""
    __held: dict[str, tuple[tuple[str, ...] | None, ssl.SSLContext, TransportPolicy]] = attrs.field(
        factory=dict, init=False
    )
    """Each service target the guard holds to another group list than the client's, or to none
    while the client is held to one, with that list and the context it is admitted and run on,
    which every target on the list shares, and the policy that built that context."""
    __overlapping: bool = attrs.field(default=False, init=False)
    """Whether a declared service's base URL is another's or holds it, so that a request may fall
    under several services."""

    # ....................... #

    @property
    def base_url(self) -> str | None:
        """The base URL a relative request resolves against, or ``None`` when none was given."""

        return self.__base_url

    # ....................... #

    @property
    def routes_through_env_proxy(self) -> bool:
        """Whether the open client was built with an environment ``http`` proxy, which httpx
        reads once, at construction: a later change to the environment does not move it."""

        return "http" in self.__proxied

    # ....................... #

    def in_flight_requests(self) -> int | None:
        """Requests sent through this client that have not finished.

        Counted at this client's own methods, since httpx exposes no pool numbers. A request
        counts from the moment it is sent, queued for one of httpx's pooled connections or
        not, until :meth:`request` has read its response, or until the :meth:`stream` or
        :meth:`send` block exits. Leaving the block closes the response, but closing the
        response inside the block does not end the count. A block that never exits keeps this
        count up for good, whether or not its response, and so its connection, was closed.

        :returns: The count, or ``None`` before :meth:`initialize` and after :meth:`close`.
        """

        return None if self.__client is None else self.__in_flight

    @contextmanager
    def __counted(self) -> Iterator[None]:
        self.__in_flight += 1

        try:
            yield

        finally:
            self.__in_flight -= 1

    # ....................... #

    async def initialize(
        self,
        base_url: str | None = None,
        *,
        config: HttpConfig | None = None,
        default_headers: Mapping[str, str] | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_http:HttpClient",
    ) -> None:
        """Open the client, once; a call on an open client opens nothing and closes *transport*.

        The leg to *base_url* and to each declared service is admitted before the client is
        built, and every other destination before its hop connects, redirects included.

        :param transport: The transport to use, which the client then owns: an open client, or
            one that cannot be built, closes it unused. A leg over it is judged undetermined,
            since forze cannot see how it verifies.
        :param transport_guard: The guard legs are admitted with. ``None`` keeps a guard
            :meth:`admit_service` gave the closed client, and otherwise reports and never
            refuses. On an open client it judges the legs the client opened, then every
            destination after, and the call raises where it refuses one.
        :param transport_target: The target this client's own legs are judged under.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            guard refuses a leg; nothing is opened.
        """

        generation = self.__generation
        owned = False
        opened = False

        async def setup() -> None:
            nonlocal owned, opened
            opened = True
            guard = transport_guard or self.__guard
            self.__guard = guard
            self.__built_with = guard
            self.__target = transport_target
            self.__injected = transport is not None
            # httpx reads the proxy environment once, here, and ignores it given a transport.
            self.__proxied = frozenset() if transport is not None else env_proxied_schemes()
            self.__proxy_snapshot = () if transport is not None else env_proxy_snapshot()
            self.__admitted = []
            self.__refused = []
            # Given to the client, not to a transport of forze's own: httpx then carries it to
            # the proxy routes it builds from the environment, so no route changes.
            verify_policy = guard.policy_for(transport_target)
            verify = None if transport is not None else policy_verify(verify_policy)
            self.__verify = verify
            self.__verify_policy = verify_policy
            self.__held = {}
            lanes: list[tuple[str, ssl.SSLContext]] = []

            try:
                if base_url is not None:
                    self.__admit(base_url, transport_target)

                for service_url, service_target in self.__services:
                    if (held := self.__lane_context(service_target)) is not None:
                        lanes.append((service_url, held))

                    self.__admit(service_url, service_target, held)

                cfg = config or HttpConfig()
                self.__base_url = base_url
                self.__max_response_bytes = cfg.max_response_bytes
                self.__retry_after_headers = cfg.retry_after_headers
                self.__default_headers = dict(default_headers or {})

                # A cap holds only on codings decoded here step by step, so ask for no other.
                if cfg.max_response_bytes is not None and not any(
                    name.lower() == "accept-encoding" for name in self.__default_headers
                ):
                    self.__default_headers["Accept-Encoding"] = _ACCEPT_ENCODING_UNDER_CAP

                timeout = httpx.Timeout(cfg.timeout.total_seconds())
                self.__settings = {
                    "timeout": timeout,
                    "follow_redirects": cfg.follow_redirects,
                    "headers": self.__default_headers,
                }
                client_kwargs: dict[str, Any] = {
                    **self.__settings,
                    # httpx runs it before every hop, a followed redirect included.
                    "event_hooks": {"request": [self.__judge_destination]},
                }

                if verify is not None:
                    client_kwargs["verify"] = verify

                if base_url is not None:
                    client_kwargs["base_url"] = base_url

                if transport is not None:
                    client_kwargs["transport"] = transport

                self.__client = httpx.AsyncClient(**client_kwargs)

            except BaseException:
                guard.forget(id(self))
                raise

            self.__transport = transport

            for service_url, held in lanes:
                self.__open_lane(service_url, held)

            self.__observe_connections()
            owned = True
            logger.trace("HTTP client connected", base_url=_redact_url(base_url))

        try:
            await self.__lifecycle.initialize(
                setup,
                ready=lambda: self.__client is not None,
            )

        finally:
            # Until a client holds it, the transport has no owner: close it.
            if transport is not None and not owned and transport is not self.__transport:
                await transport.aclose()

        # Opened by an earlier call: a guard this one brings judges the open legs too, and every
        # destination from then on.
        if not opened and transport_guard is not None:
            self.__adopt(transport_guard, transport_target, generation)

    # ....................... #

    def __leg(
        self, url: str, target: str, context: ssl.SSLContext | None, guard: TransportGuard
    ) -> TransportLeg:
        """The leg to *url* from the open client, with the facts of the policy that built the
        context carrying it; the open client's own policy for its shared context.

        A probe under *guard* trusts its policy's CA file, not the one the open client's context
        was built with, so *guard* measures that client only where the two agree (RFC 0112 row
        35, extending row 25; RFC 0111 row 14)."""

        policy = self.__shared_policy()

        if context is not None and context is not self.__verify:
            policy = next(
                (
                    held_policy
                    for _, held_context, held_policy in self.__held.values()
                    if held_context is context
                ),
                policy,
            )

        leg = leg_for_policy(
            url,
            target=target,
            policy=policy,
            injected=self.__injected,
            proxied_schemes=self.__proxied,
        )
        anchored = guard.policy.ca_file == policy.ca_file

        return attrs.evolve(leg, accepts_context=leg.accepts_context and anchored)

    def __shared_policy(self) -> TransportPolicy:
        """The policy that built the open client's shared context."""

        if self.__verify_policy is not None:
            return self.__verify_policy

        return self.__built_with.policy_for(self.__target)

    def __context_policy(self, context: ssl.SSLContext | None) -> TransportPolicy:
        """The policy that built *context*: a held lane's own, else the open client's."""

        shared = self.__shared_policy()

        return next(
            (policy for _, held, policy in self.__held.values() if held is context),
            shared,
        )

    def __skips(
        self,
        guard: TransportGuard,
        context: ssl.SSLContext | None,
        established: bool,
    ) -> bool:
        """Whether *guard* skips an established leg on *context*: its CA file differs from the
        policy that built *context*."""

        return established and guard.policy.ca_file != self.__context_policy(context).ca_file

    def __destination_established(
        self,
        origin: str,
        url: str,
        target: str,
        context: ssl.SSLContext | None,
        admitted: set[tuple[str, str]],
    ) -> bool:
        """Whether the destination to *url* under *target* on *context* is established: its
        origin key was admitted, or an admitted service with *target* base holds *url*, never a
        shared target name alone."""

        return (origin, target, context) in self.__destinations or any(
            name == target
            and (base, name) in admitted
            and self.__service_context(name) is context
            and _is_under(url, base)
            for base, name in self.__services
        )

    def __adopt(self, guard: TransportGuard, target: str, generation: int) -> None:
        """Judge the open legs with *guard*, the client's own under *target*, then admit every
        destination with it from then on. Where it refuses one, the guard stays as it was and
        every open leg is held to *guard* for later requests until it is admitted again."""

        # A close or another adoption since the caller began makes this adoption stale.
        # A closed client has no legs to adopt onto.
        if generation != self.__generation or self.__client is None:
            return

        legs = list(self.__services)
        base_own = self.__base_url is not None
        previous_target = self.__target

        if self.__base_url is not None:
            legs.insert(0, (self.__base_url, target))

        admitted_before = set(self.__admitted)
        prepared: list[tuple[str, str, ssl.SSLContext | None, TransportLeg, bool]] = []

        for url, leg_target in legs:
            context = self.__service_context(leg_target)
            leg = self.__leg(url, leg_target, context, guard)
            service = (url, leg_target)
            established = service in self.__services and service in admitted_before
            skipped = self.__skips(guard, context, established)
            prepared.append((url, leg_target, context, leg, skipped))

        refusal_legs = len(prepared)

        for url, leg_target, context in self.__destinations:
            adopted_target = target if leg_target == previous_target else leg_target
            skipped = self.__skips(guard, context, adopted_target == leg_target)
            prepared.append(
                (
                    url,
                    adopted_target,
                    context,
                    self.__leg(url, adopted_target, context, guard),
                    skipped,
                )
            )

        previous = self.__guard

        try:
            with previous.changing(guard):
                for _, _, _, leg, skipped in prepared:
                    if not skipped:
                        guard.check(leg)

                if guard is not previous:
                    previous.forget(id(self))

                for _, _, context, leg, skipped in prepared:
                    if skipped:
                        continue

                    guard.admit(leg, owner=id(self), context=context)

        except BaseException as error:
            if isinstance(error, CoreException) and error.code == TRANSPORT_REFUSED:
                for index, (url, leg_target, _, _, skipped) in enumerate(prepared[:refusal_legs]):
                    if skipped:
                        continue

                    if any(
                        each[:2] == (url, leg_target) and each[2] is guard
                        for each in self.__refused
                    ):
                        continue

                    self.__refused.append((url, leg_target, guard, base_own and index == 0))

            raise

        # What the open connections showed the old guard is reported to this one instead.
        if guard is not previous:
            # Each keeps when it was first seen, so the new guard hears no old handshake as new.
            for _, reported in self.__seen.values():
                reported.clear()

        # The legs admitted here, and the client's own base under its replacement target,
        # supersede their refusals; a rolled-back service keeps its refusal until re-admitted.
        admitted_legs = {
            (url, leg_target)
            for url, leg_target, _, _, skipped in prepared[:refusal_legs]
            if not skipped
        }
        own_base_admitted = base_own and refusal_legs > 0 and not prepared[0][4]
        self.__refused = [
            each
            for each in self.__refused
            if each[:2] not in admitted_legs
            and not (each[3] and own_base_admitted and each[0] == self.__base_url)
        ]
        self.__guard = guard
        if target != previous_target:
            kept = [
                (url, leg_target, context)
                for url, leg_target, context in self.__destinations
                if leg_target != previous_target
            ]
            seen = list(kept)
            used = sum(1 for _, seen_target, _ in kept if seen_target == target)
            remapped: list[tuple[str, str, ssl.SSLContext | None]] = []
            omitted = 0

            for url, leg_target, context in self.__destinations:
                if leg_target != previous_target:
                    remapped.append((url, leg_target, context))
                    continue

                key = (url, target, context)

                if key in seen or used >= MAX_ORIGINS:
                    omitted += 1
                    continue

                seen.append(key)
                used += 1
                remapped.append(key)

            self.__destinations = remapped
            self.__destinations_overflow_drops.pop(previous_target, None)
            self.__destinations_overflow_drops.pop(target, None)

            if omitted:
                self.__destinations_omitted += omitted
                logger.warning(
                    "http.destinations_omitted",
                    target=target,
                    count=omitted,
                    detail="adoption remap dropped destinations past the per-target cap or "
                    "already present",
                )
        self.__target = target
        self.__observe_connections()
        self.__generation += 1

    def __observe_connections(self) -> None:
        """Report each new connection's key exchange where the guard records evidence and the
        runtime can read the group: a response hook, added once and only then."""

        client = self.__client

        if client is None or self.__observing or self.__guard.evidence is None:
            return

        if not group_readable():
            return

        for each in (client, *dict.fromkeys(lane for _, _, lane in self.__lanes)):
            hooks = each.event_hooks
            each.event_hooks = {**hooks, "response": [*hooks["response"], self.__connection]}

        self.__observing = True

    def __lane_context(
        self, target: str, guard: TransportGuard | None = None
    ) -> ssl.SSLContext | None:
        """The context of the services the guard holds to another group list than the client's,
        one per list, built under the policy their targets are given. Those it holds to none,
        while the client is held to one, share one on the policy's own floor. ``None`` for any
        other."""

        if self.__injected:
            return None

        if target in self.__held:
            return self.__held[target][1]

        guard = self.__guard if guard is None else guard
        policy = guard.policy_for(target)
        groups = policy.kex_groups

        if groups == self.__shared_policy().kex_groups:
            return None

        shared = next(
            (held for held in self.__held.values() if held[0] == groups and held[2] == policy),
            None,
        )

        if shared is None:
            context = policy.client_context(driver_default=httpx.create_ssl_context)
            held_policy = policy

        else:
            context, held_policy = shared[1], shared[2]

        self.__held[target] = (groups, context, held_policy)

        return context

    def __open_lane(self, base_url: str, context: ssl.SSLContext) -> None:
        """Route the service through the client on *context*, opening it if none is: hooked as
        the open client is, but judging a destination on *context*."""

        # A runtime entered again finds the service routed already.
        if any(base == base_url and held is context for base, held, _ in self.__lanes):
            return

        lane = next((each for _, held, each in self.__lanes if held is context), None)

        if lane is None:
            hooks = self._require_client().event_hooks
            lane = httpx.AsyncClient(
                **self.__settings,
                verify=context,
                event_hooks={
                    "request": [partial(self.__judge_destination, lane=context)],
                    "response": list(hooks["response"]),
                },
            )

        self.__lanes.append((base_url, context, lane))

    def __service_context(self, target: str) -> ssl.SSLContext | None:
        """The context a service under *target* is admitted on, where forze built it: its group
        list's own, else the open client's."""

        held = self.__held.get(target)

        return self.__verify if held is None else held[1]

    def __client_for(self, url: str, client: httpx.AsyncClient) -> httpx.AsyncClient:
        """The client a request to *url* goes through: its service's own, else *client*. Under
        several services, the first client every one of them permits."""

        for base, _, lane in self.__lanes:
            if _is_under(url, base):
                return (self.__overlapping and self.__permitted_by_each(url, client)) or lane

        return client

    def __permitted_by_each(self, url: str, client: httpx.AsyncClient) -> httpx.AsyncClient | None:
        """The first of the clients the services holding *url* run on, then *client*, whose
        group list every one of those services permits, whatever order they were declared in;
        ``None`` where none is, and the first service's client carries the request to be
        refused."""

        shared = self.__shared_policy().kex_groups
        listed = {id(context): groups for groups, context, _ in self.__held.values()}
        permits = [
            self.__held[name][0] if name in self.__held else shared
            for base, name in self.__services
            if _is_under(url, base)
        ]
        clients = [
            (listed.get(id(context)), lane)
            for base, context, lane in self.__lanes
            if _is_under(url, base)
        ]

        for offered, each in (*clients, (shared, client)):
            # A service held to no list permits any.
            if all(
                permitted is None or (offered is not None and set(offered) <= set(permitted))
                for permitted in permits
            ):
                return each

        return None

    async def __connection(self, response: httpx.Response) -> None:
        stream = response.extensions.get("network_stream")

        # A pooled connection was reported when it was new: a response renews nothing.
        read = getattr(stream, "get_extra_info", None)

        if read is None:
            return

        try:
            seen = self.__seen.get(stream)

            if seen is None:
                seen = self.__seen[stream] = (utcnow(), set())

        # An injected transport's stream that cannot be weakly referenced, or hashed, is not
        # observed.
        except TypeError:
            return

        url = response.request.url
        handshake, reported = seen
        # Services under one host share its pooled connections: every service whose base holds
        # the URL, else the client's own target, hears of one once.
        held = [name for base, name in self.__services if _is_under(str(url), base)]
        targets = [name for name in dict.fromkeys(held or [self.__target]) if name not in reported]

        if not targets:
            return

        reported.update(targets)
        tls = read("ssl_object")
        evidence = self.__guard.evidence

        if tls is None or evidence is None:
            return

        for target in targets:
            evidence.observe(target, id(self), (url.host, url.port or 443), tls, at=handshake)

    def __admit(self, url: str, target: str, context: ssl.SSLContext | None = None) -> None:
        context = self.__verify if context is None else context
        established = (
            (url, target) in self.__services
            and (url, target) in self.__admitted
            and self.__service_context(target) is context
        )

        if self.__skips(self.__guard, context, established):
            return

        self.__admitted = [each for each in self.__admitted if each != (url, target)]
        self.__guard.admit(
            self.__leg(url, target, context, self.__guard), owner=id(self), context=context
        )
        self.__admitted.append((url, target))
        self.__refused = [each for each in self.__refused if each[:2] != (url, target)]

    async def __judge_destination(
        self, request: httpx.Request, *, lane: ssl.SSLContext | None = None
    ) -> None:
        url = str(request.url)
        # The context this request's connection runs on: its service's own client's, else the one.
        context = self.__verify if lane is None else lane

        # A service whose admission under a stronger guard was refused is judged under that
        # guard, on the context this request actually runs on, until it is admitted again.
        for base, target, guard, _ in self.__refused:
            if _is_under_refusal(url, base):
                guard.admit(self.__leg(url, target, context, guard), context=context)

        # The contexts the services it falls under are admitted on, admitted or refused: with
        # none held to a list of its own, every one is the open client's.
        owners = (
            [self.__service_context(name) for base, name in self.__services if _is_under(url, base)]
            if self.__held
            else []
        )
        matching = [(base, name) for base, name in self.__services if _is_under(url, base)]
        admitted = set(self.__admitted)

        if (
            all(owner is context for owner in owners or [self.__verify])
            and any(_is_under(url, base) for base, _ in self.__admitted)
            and all(each in admitted for each in matching)
        ):
            return

        # A destination of its own, a redirect onto another client's service, or one under
        # services held to other lists: judged on the context it runs on, under the targets its
        # connection is reported to; not admitted for later.
        held = [name for base, name in self.__services if _is_under(url, base)]
        origin = _origin_url(url)

        for target in dict.fromkeys(held or [self.__target]):
            if target in self.__destinations_overflow_drops and not (
                self.__destination_cap_reached(target)
            ):
                del self.__destinations_overflow_drops[target]

            key = (origin, target, context)
            established = self.__destination_established(origin, url, target, context, admitted)

            if self.__skips(self.__guard, context, established):
                continue

            self.__guard.admit(
                self.__leg(url, target, context, self.__guard),
                owner=id(self),
                context=context,
            )

            if key not in self.__destinations:
                if self.__destination_cap_reached(target):
                    self.__destinations_omitted += 1
                    episode = self.__destinations_overflow_drops.get(target, 0) + 1
                    self.__destinations_overflow_drops[target] = episode

                    if episode == 1:
                        logger.warning(
                            "http.destinations_omitted",
                            target=target,
                            count=episode,
                            detail="destination dropped: per-target origin cap reached",
                        )
                else:
                    self.__destinations.append(key)

    def __destination_cap_reached(self, target: str) -> bool:
        """Whether *target* already holds MAX_ORIGINS destinations, so none past it is added."""

        return (
            sum(1 for _, seen_target, _ in self.__destinations if seen_target == target)
            >= MAX_ORIGINS
        )

    def admit_service(
        self, base_url: str, *, target: str, transport_guard: TransportGuard | None = None
    ) -> None:
        """Judge a declared service's leg, now if the client is open, else when it opens.

        A request under *base_url* is then not judged again. Until its leg is admitted, each
        one is judged under *target*, whatever admitted base URL holds it too.

        :param base_url: The service's base URL.
        :param target: Its target, ``http_service:<name>``.
        :param transport_guard: The runtime's guard, which governs every leg from then on, as
            a guard a later :meth:`initialize` brings does. An open client holding another, as
            one opened before the runtime started, judges every open leg with it at once. A
            closed client keeps it and opens under it, unless the opening call brings its own.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            client is open and the guard refuses a leg.
        """

        generation = self.__generation
        service = (base_url, target)

        # A runtime entered again runs its startup step again.
        added = service not in self.__services

        if added:
            self.__overlapping = self.__overlapping or any(
                _is_under(base_url, base) or _is_under(base, base_url)
                for base, _ in self.__services
            )
            self.__services.append((base_url, target))

        if self.__client is None:
            if transport_guard is not None:
                self.__guard = transport_guard

            return

        had_held = target in self.__held
        held_old = self.__held.get(target)

        try:
            held = self.__lane_context(target, transport_guard)

            # httpx reads the proxy environment as it builds a client: one built now must route
            # as the open client does, which the leg's facts are read from.
            if (
                held is not None
                and all(each is not held for _, each, _ in self.__lanes)
                and env_proxy_snapshot() != self.__proxy_snapshot
            ):
                raise exc.configuration(
                    "The proxy environment changed since the HTTP client opened, so a client "
                    "built now for a service held to another key-exchange group list than the "
                    "client's would route differently. Close and open the HTTP client again."
                )

        except BaseException:
            if had_held and held_old is not None:
                self.__held[target] = held_old
            else:
                self.__held.pop(target, None)

            if added:
                self.__services.remove(service)

            raise

        if transport_guard is not None and transport_guard is not self.__guard:
            # The service is among the open legs it judges, on the context it runs on.
            self.__admitted = [each for each in self.__admitted if each != (base_url, target)]

            try:
                self.__adopt(transport_guard, self.__target, generation)

            except BaseException:
                # Adoption is all-or-nothing: nothing this call added stays behind, and a
                # destination under a service the guard refused is never admitted under the
                # weaker guard that remained in force.
                if had_held and held_old is not None:
                    self.__held[target] = held_old
                else:
                    self.__held.pop(target, None)

                if added:
                    self.__services.remove(service)

                raise

            self.__admitted.append((base_url, target))

        else:
            self.__admit(base_url, target, held)

        if held is not None:
            self.__open_lane(base_url, held)

    # ....................... #

    def __extensions(self) -> dict[str, Any] | None:
        """Request extensions the error mapper reads: the configured retry-after headers."""

        if not self.__retry_after_headers:
            return None

        return {RETRY_AFTER_HEADERS_EXTENSION: self.__retry_after_headers}

    # ....................... #

    def _require_client(self) -> httpx.AsyncClient:
        if self.__client is None:
            raise exc.internal("HttpClient is not initialized")

        return self.__client

    # ....................... #

    @exc_interceptor.coroutine("httpx.aclose")  # type: ignore[untyped-decorator]
    async def aclose(self) -> None:
        self.__generation += 1

        if self.__client is not None:
            # Every client closes, whichever fails; the first failure is raised after.
            clients = (*dict.fromkeys(lane for _, _, lane in self.__lanes), self.__client)
            try:
                closed = await asyncio.gather(
                    *(each.aclose() for each in clients), return_exceptions=True
                )

            finally:
                self.__lanes = []
                self.__held = {}
                self.__verify = None
                self.__verify_policy = None
                self.__client = None
                self.__transport = None
                self.__base_url = None
                self.__proxied = frozenset()
                self.__proxy_snapshot = ()
                self.__admitted = []
                self.__refused = []
                self.__destinations = []
                logger.trace("HTTP client closed", destinations_omitted=self.__destinations_omitted)
                self.__destinations_omitted = 0
                self.__destinations_overflow_drops = {}
                # Its admitted legs go; what its connections showed ages out on its own.
                self.__guard.forget_admitted(id(self))
                self.__observing = False
                self.__seen = WeakKeyDictionary()
                # Opened again, it holds no guard but one a call then brings.
                self.__guard = DEFAULT_TRANSPORT_GUARD
                # An adoption that began during the close captured the opening bump.
                self.__generation += 1

            for outcome in closed:
                if isinstance(outcome, BaseException):
                    raise outcome

    # ....................... #

    async def startup(self) -> None:
        return None

    async def close(self) -> None:
        await self.__lifecycle.close(self.aclose)

    async def evict_tenant(self, tenant_id: Any) -> None:
        return None

    # ....................... #

    @exc_interceptor.coroutine("httpx.request")  # type: ignore[untyped-decorator]
    async def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: JsonDict | None = None,
        data: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        raise_for_status: bool = True,
        follow_redirects: bool | None = None,
    ) -> httpx.Response:
        client = self._require_client()

        if is_absolute_url(url):
            request_url = url
        elif self.__base_url is not None:
            request_url = _merge_url(self.__base_url, url)
        else:
            raise exc.configuration("Relative HTTP URL requires a configured base_url")

        client = self.__client_for(request_url, client)

        request_timeout = timeout if timeout is not None else httpx.USE_CLIENT_DEFAULT
        max_bytes = self.__max_response_bytes

        # Stream the response so an oversized body can be refused before (or while)
        # it is buffered, instead of httpx materializing the whole body in memory
        # first. With no cap configured this reads the full body exactly as before.
        with self.__counted():
            async with client.stream(
                method,
                request_url,
                params=params,
                json=json,
                data=data,
                headers=headers,
                timeout=request_timeout,
                follow_redirects=(
                    httpx.USE_CLIENT_DEFAULT if follow_redirects is None else follow_redirects
                ),
                extensions=self.__extensions(),
            ) as streaming:
                response = await _buffered(streaming, max_bytes)

        if raise_for_status:
            response.raise_for_status()

        return response

    # ....................... #

    @exc_interceptor.asynccontextmanager("httpx.stream")  # type: ignore[untyped-decorator]
    @asynccontextmanager
    async def stream(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: JsonDict | None = None,
        data: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        raise_for_status: bool = True,
        follow_redirects: bool | None = None,
    ) -> AsyncGenerator[httpx.Response]:
        client = self._require_client()
        request_url = _merge_url(self.__base_url, url)
        client = self.__client_for(request_url, client)
        request_timeout = timeout if timeout is not None else httpx.USE_CLIENT_DEFAULT

        with self.__counted():
            async with client.stream(
                method,
                request_url,
                params=params,
                json=json,
                data=data,
                headers=headers,
                timeout=request_timeout,
                follow_redirects=(
                    httpx.USE_CLIENT_DEFAULT if follow_redirects is None else follow_redirects
                ),
                extensions=self.__extensions(),
            ) as streaming:
                # A rejected response is read whole under the same cap as `request`, so the
                # error carries its body; only a success is handed over unread.
                if not streaming.is_success:
                    response = await _buffered(streaming, self.__max_response_bytes)

                    if raise_for_status:
                        response.raise_for_status()

                    yield response
                    return

                try:
                    yield streaming

                except httpx.HTTPError as error:
                    # A failed read surfaces in the caller's block, past the interceptor's
                    # enter, so it is mapped here the way `request` maps one.
                    reraise_mapped(exc_interceptor.mapper, error, site="httpx.stream")

    # ....................... #

    @asynccontextmanager
    async def send(
        self,
        request: httpx.Request,
        *,
        base_url: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> AsyncGenerator[httpx.Response]:
        client = self.__client_for(str(request.url), self._require_client())
        pinned = base_url if base_url is not None else self.__base_url

        if pinned is None:
            raise exc.configuration("A prepared HTTP request needs a base_url to be held to")

        if not _is_under(str(request.url), pinned):
            parts = urlsplit(str(request.url))

            raise exc.configuration(
                "HTTP request refused: its URL is not under the service's base URL",
                code="http_request_off_route",
                # Origin and path only: a query can carry a key, and userinfo is a credential.
                details={"url": f"{parts.scheme}://{parts.netloc.rpartition('@')[2]}{parts.path}"},
            )

        # The client's own headers — a routed tenant's credential — and then the caller's
        # replace whatever the request brought, so a placeholder key in an SDK never leaves.
        request.headers.update(self.__default_headers)
        request.headers.update(headers or {})

        with self.__counted():
            # Never followed here: a redirect goes back to whoever built the request, and its
            # next hop is held to the base URL again on the way out.
            upstream = await client.send(request, stream=True, follow_redirects=False)

            try:
                max_bytes = self.__max_response_bytes
                _refuse_declared_oversize(upstream, max_bytes)
                cap = None if max_bytes is None else _DecodedCap(upstream.headers, max_bytes)

                yield httpx.Response(
                    status_code=upstream.status_code,
                    headers=upstream.headers,
                    stream=_WireRelay(upstream, cap),
                    extensions=upstream.extensions,
                )

            finally:
                await upstream.aclose()
