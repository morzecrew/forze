"""Async HTTP client for model-serving endpoints, with inference error taxonomy."""

import ssl
from collections.abc import Callable, Mapping
from typing import Any, cast, final

from forze_inference.http._compat import require_inference_http

require_inference_http()

# ....................... #

import attrs
import httpx

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
    env_proxied_schemes,
    url_leg,
)
from forze.application.contracts.transport.evidence import MAX_ORIGINS
from forze.base.exceptions import exc
from forze.base.logging import get_logger
from forze.base.primitives import GuardedLifecycle

from .port import InferenceHttpClientPort

# ----------------------- #

logger = get_logger("forze_inference.http")

DEFAULT_REQUEST_TIMEOUT_S = 30.0
"""Client-level request timeout when no invocation deadline tightens it."""

type InferenceTransportFactory = Callable[[], httpx.AsyncBaseTransport]
"""Builds the transport for one endpoint client, such as
``lambda: httpx.AsyncHTTPTransport(proxy=..., retries=2)``.

A factory rather than a transport because a transport owns its connection pool, and a routed
client opens one endpoint client per tenant. ``retries`` there covers establishing the
connection only, so a request is resent only when it never reached the model.

A transport replaces httpx's own, and with it the proxy httpx reads from ``HTTPS_PROXY`` and
its siblings: a factory whose transport sets no ``proxy`` sends straight to the endpoint.
Where traffic must leave through an egress proxy, the factory names it."""


def _translate_status(status: int, body_bytes: int) -> Exception:
    """Map an endpoint's HTTP status to the inference error taxonomy.

    The upstream *body* is withheld everywhere — not embedded in the raised error (a
    summary renders verbatim to the API caller for every kind below 500) and **not
    logged either**: a model server's error echoes the offending feature values or a
    container traceback, and the log scrubber recognizes credential-shaped patterns,
    not arbitrary PII, on the plane declared PII-dense by construction. Only the
    status and the body's size are recorded; the content lives in the model server's
    own logs.
    """

    logger.warning(
        "Inference endpoint returned HTTP %s (%d-byte error body withheld from logs)",
        status,
        body_bytes,
    )

    if status == 429:
        return exc.throttled(
            "Inference endpoint throttled the request.",
            code="inference_throttled",
        )

    if status == 404:
        return exc.configuration(
            "Inference endpoint or model not found.",
            code="inference_route_mismatch",
        )

    if status in {401, 403}:
        # An upstream auth/perimeter refusal (expired service credential, a WAF rule)
        # is a deployment fault: classified as a caller error it would surface as a
        # permanent 422 — no 5xx alert, no retry — for something an operator must fix.
        return exc.infrastructure(
            f"Inference endpoint refused the request ({status}); upstream "
            "authentication or perimeter failure.",
            code="inference_endpoint_unavailable",
        )

    if 400 <= status < 500:
        # The server rejected the payload — the wire encoding does not fit the model.
        return exc.validation(
            f"Inference endpoint rejected the request ({status}).",
            code="inference_output_mismatch",
        )

    return exc.infrastructure(
        f"Inference endpoint failed ({status}).",
        code="inference_endpoint_unavailable",
    )


# ....................... #


def endpoint_leg(
    base_url: str,
    *,
    target: str,
    guard: TransportGuard,
    injected: bool,
    proxied_schemes: frozenset[str] | None = None,
) -> TransportLeg:
    """The leg an endpoint client opens to *base_url*, read without I/O, with the proxy schemes
    an open client kept (see :func:`url_leg`)."""

    return url_leg(
        base_url,
        target=target,
        kind="inference",
        policy=guard.policy_for(target),
        injected=injected,
        proxied_schemes=proxied_schemes,
        driver_default=httpx.create_ssl_context,
    )


def _anchored(leg: TransportLeg, guard: TransportGuard, built_with: TransportGuard) -> TransportLeg:
    """*leg* admitted under *guard*, clearing ``accepts_context`` where *guard*'s policy names
    another CA file than the open client's context was built with (RFC 0112 row 35, extending
    row 25; RFC 0111 row 14)."""

    return attrs.evolve(
        leg,
        accepts_context=leg.accepts_context and guard.policy.ca_file == built_with.policy.ca_file,
    )


# ....................... #


@final
@attrs.define(slots=True)
class InferenceHttpClient(InferenceHttpClientPort):
    """Thin wrapper around :class:`httpx.AsyncClient` for model-serving endpoints."""

    __client: httpx.AsyncClient | None = attrs.field(default=None, init=False)
    __transport: httpx.AsyncBaseTransport | None = attrs.field(default=None, init=False)
    __lifecycle: GuardedLifecycle = attrs.field(factory=GuardedLifecycle, init=False)
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    """The leg admitted when the client opened; a guard a later call brings judges it again."""
    __verify: ssl.SSLContext | None = attrs.field(default=None, init=False)
    """The context the open client's handshakes run on, where forze built it."""
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard a request to another origin is admitted with: the opening call's, or a later
    call's."""
    __built_with: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard whose policy the open client was built on, which a leg's facts follow."""
    __target: str = attrs.field(default="forze_inference:InferenceHttpClient", init=False)
    __injected: bool = attrs.field(default=False, init=False)
    __proxied: frozenset[str] = attrs.field(factory=frozenset, init=False)
    """The schemes an environment proxy carried when the client was built, which httpx keeps."""
    __destinations: dict[tuple[str, str | None, int | None], str] = attrs.field(
        factory=dict, init=False
    )
    """The additional origins the client admitted, by scheme/host/port, as a URL to admit
    again when a guard swaps."""

    # ....................... #

    def __skips(self, guard: TransportGuard, established: bool) -> bool:
        """Whether *guard* skips an established leg built on another CA anchor."""

        return established and guard.policy.ca_file != self.__built_with.policy.ca_file

    async def initialize(
        self,
        base_url: str,
        *,
        default_headers: Mapping[str, str] | None = None,
        timeout_s: float = DEFAULT_REQUEST_TIMEOUT_S,
        transport: httpx.AsyncBaseTransport | None = None,
        transport_factory: InferenceTransportFactory | None = None,
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_inference:InferenceHttpClient",
    ) -> None:
        """Open the client, once; a call on an open client opens nothing and closes *transport*.

        The leg to *base_url* is admitted before anything is built, and a request to another
        scheme, host or port, such as a path given as a full URL, before it is sent.

        :param transport: The transport to use, which the client then owns: an open client
            closes it unused. A leg over it, or over one *transport_factory* builds, is judged
            undetermined, since forze cannot see how it verifies.
        :param transport_factory: Builds the transport, only when the client opens, so a
            repeated call builds none. Not with *transport*.
        :param transport_guard: The guard the leg is admitted with; ``None`` reports and never
            refuses. On an open client it judges the
            leg the client opened, and the call raises where it refuses that leg.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration`` when both are given, or with code
            ``core.transport.refused`` when the guard refuses the leg.
        """

        if transport is not None and transport_factory is not None:
            raise exc.configuration(
                "InferenceHttpClient.initialize takes a transport or a transport factory, not both."
            )

        taken = False

        async def setup() -> None:
            nonlocal taken
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            injected = transport is not None or transport_factory is not None
            leg = endpoint_leg(base_url, target=transport_target, guard=guard, injected=injected)
            policy = guard.policy_for(transport_target)
            verify = (
                policy.client_context(driver_default=httpx.create_ssl_context)
                if not injected and policy.asks_for_context
                else None
            )
            try:
                guard.admit(leg, owner=id(self), context=verify)
                self.__leg, self.__verify = leg, verify
                self.__guard = self.__built_with = guard
                self.__target = transport_target
                self.__injected = injected
                # httpx reads the proxy environment once, as the client is built below.
                self.__proxied = frozenset() if injected else env_proxied_schemes()
                client_kwargs: dict[str, Any] = {
                    "base_url": base_url,
                    "timeout": httpx.Timeout(timeout_s),
                    "headers": dict(default_headers or {}),
                    "event_hooks": {"request": [self.__judge_destination]},
                }

                # On the client rather than a transport, so httpx keeps the environment proxy.
                if verify is not None:
                    client_kwargs["verify"] = verify

                used = transport_factory() if transport_factory is not None else transport
                taken = True

                if used is not None:
                    client_kwargs["transport"] = used

                # The client owns the transport once it exists; until then nothing does, so a
                # client that cannot be built, as for a base URL with no valid port, closes it.
                try:
                    self.__client = httpx.AsyncClient(**client_kwargs)
                    self.__transport = used

                except BaseException:
                    if used is not None:
                        await used.aclose()

                    raise

            except BaseException:
                guard.forget(id(self))
                raise

        try:
            await self.__lifecycle.initialize(
                setup,
                ready=lambda: self.__client is not None,
            )

        finally:
            # An open client never reaches setup, so a transport it does not already hold has
            # no owner.
            if transport is not None and not taken and transport is not self.__transport:
                await transport.aclose()

        # Opened by an earlier call: a guard this one brings judges the open leg too, and every
        # request to another origin from then on.
        if not taken and transport_guard is not None and self.__leg is not None:
            adopted_guard = transport_guard

            async def adopt() -> None:
                if self.__client is None or self.__leg is None:
                    return

                leg = _anchored(
                    attrs.evolve(self.__leg, target=transport_target),
                    adopted_guard,
                    self.__built_with,
                )
                origin_legs = (
                    []
                    if self.__skips(adopted_guard, True)
                    else [
                        _anchored(
                            endpoint_leg(
                                url,
                                target=transport_target,
                                guard=self.__built_with,
                                injected=self.__injected,
                                proxied_schemes=self.__proxied,
                            ),
                            adopted_guard,
                            self.__built_with,
                        )
                        for url in self.__destinations.values()
                    ]
                )
                previous = self.__guard

                with previous.changing(adopted_guard):
                    adopted_guard.check(leg)

                    for origin_leg in origin_legs:
                        adopted_guard.check(origin_leg)

                    if adopted_guard is not previous:
                        previous.forget(id(self))

                    adopted_guard.admit(leg, owner=id(self), context=self.__verify)

                    for origin_leg in origin_legs:
                        adopted_guard.admit(origin_leg, owner=id(self), context=self.__verify)

                self.__guard = adopted_guard
                self.__target = transport_target

            await self.__lifecycle.initialize(adopt, ready=lambda: self.__client is None)

    # ....................... #

    async def __judge_destination(self, request: httpx.Request) -> None:
        url, base = request.url, self._require_client().base_url

        # Another scheme, host or port is a leg of its own, as for a path given as a full URL.
        if (url.scheme, url.host, url.port) != (base.scheme, base.host, base.port):
            key = (url.scheme, url.host, url.port)

            if self.__skips(self.__guard, key in self.__destinations):
                return

            leg = endpoint_leg(
                str(url),
                target=self.__target,
                guard=self.__built_with,
                injected=self.__injected,
                proxied_schemes=self.__proxied,
            )
            self.__guard.admit(
                _anchored(leg, self.__guard, self.__built_with),
                owner=id(self),
                context=self.__verify,
            )

            if key not in self.__destinations and len(self.__destinations) >= MAX_ORIGINS:
                return

            self.__destinations[key] = str(url)

    # ....................... #

    def _require_client(self) -> httpx.AsyncClient:
        if self.__client is None:
            raise exc.internal("InferenceHttpClient is not initialized")

        return self.__client

    # ....................... #

    async def post_json(
        self,
        path: str,
        body: Mapping[str, Any],
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        client = self._require_client()

        request_timeout = timeout if timeout is not None else httpx.USE_CLIENT_DEFAULT

        try:
            response = await client.post(path, json=dict(body), timeout=request_timeout)

        except httpx.TimeoutException as e:
            raise exc.timeout(
                "Inference endpoint call exceeded its budget.",
                code="inference_timeout",
            ) from e

        except httpx.TransportError as e:
            raise exc.infrastructure(
                "Inference endpoint unreachable.",
                code="inference_endpoint_unavailable",
                details={"error": str(e)},
            ) from e

        if response.status_code >= 400:
            raise _translate_status(response.status_code, len(response.content))

        try:
            payload: Any = response.json()

        except ValueError as e:
            raise exc.validation(
                "Inference endpoint returned a non-JSON body.",
                code="inference_output_mismatch",
            ) from e

        if not isinstance(payload, dict):
            raise exc.validation(
                "Inference endpoint returned a non-object JSON body.",
                code="inference_output_mismatch",
            )

        return cast(dict[str, Any], payload)

    # ....................... #

    async def aclose(self) -> None:
        if self.__client is not None:
            try:
                await self.__client.aclose()

            finally:
                self.__client = None
                self.__transport = None
                self.__guard.forget(id(self))
                self.__destinations.clear()

    async def close(self) -> None:
        await self.__lifecycle.close(self.aclose)
