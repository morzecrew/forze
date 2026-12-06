"""Endpoint-client lifecycle hooks and step factory."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, final

import attrs

from forze.application.contracts.deps import DepKey
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution.lifecycle.builtin import (
    ClientShutdownHook,
)
from forze.base.primitives import StrKey

from ...kernel import (
    DEFAULT_REQUEST_TIMEOUT_S,
    InferenceHttpClient,
    InferenceTransportFactory,
)
from ..deps.keys import (
    EmbeddingsHttpClientDepKey,
    InferenceHttpClientDepKey,
    RerankHttpClientDepKey,
)

if TYPE_CHECKING:
    from forze.application.execution import ExecutionContext

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class InferenceHttpStartupHook(LifecycleHook):
    """Initialize the endpoint client registered under :attr:`dep_key`."""

    base_url: str
    """Model-serving endpoint base URL."""

    step_id: str = "inference_http_client"
    """The step's id; the endpoint leg is judged under ``forze_inference:<step_id>``."""

    default_headers: Mapping[str, str] | None = attrs.field(default=None, repr=False)
    """Headers sent on every request (auth tokens resolved by the composition root)."""

    timeout_s: float = DEFAULT_REQUEST_TIMEOUT_S
    """Client-level request timeout when no invocation deadline tightens it."""

    transport_factory: InferenceTransportFactory | None = None
    """Builds the client's transport, for a proxy or connection retries; ``None`` keeps
    httpx's default. A transport replaces httpx's environment proxy, so a factory names the
    egress proxy itself where one is required."""

    dep_key: DepKey[Any] = InferenceHttpClientDepKey
    """The key the client is registered under: the inference, embeddings or rerank client."""

    # ....................... #

    async def __call__(self, ctx: "ExecutionContext") -> None:
        client = ctx.deps.provide(self.dep_key)

        if not isinstance(client, InferenceHttpClient):
            return  # a custom port implementation owns its own initialization

        await client.initialize(
            self.base_url,
            default_headers=self.default_headers,
            timeout_s=self.timeout_s,
            transport_factory=self.transport_factory,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_inference:{self.step_id}",
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class InferenceHttpShutdownHook(ClientShutdownHook):
    """Close the endpoint client on shutdown."""

    dep_key: DepKey[Any] = InferenceHttpClientDepKey


# ....................... #


def inference_http_lifecycle_step(
    base_url: str,
    *,
    default_headers: Mapping[str, str] | None = None,
    timeout_s: float = DEFAULT_REQUEST_TIMEOUT_S,
    transport_factory: InferenceTransportFactory | None = None,
    name: StrKey = "inference_http_client",
    depends_on: tuple[StrKey, ...] = (),
) -> LifecycleStep:
    """Lifecycle step initializing and closing the served-model endpoint client.

    :param transport_factory: Builds the client's transport, such as
        ``lambda: httpx.AsyncHTTPTransport(proxy=..., retries=2)``; ``None`` keeps httpx's
        default. A transport replaces httpx's environment proxy, so a factory names the
        egress proxy itself where one is required. Sending through a proxy does not change
        the egress acknowledgement: the route still sends to the same endpoint.
    """

    return LifecycleStep(
        id=name,
        depends_on=depends_on,
        startup=InferenceHttpStartupHook(
            base_url=base_url,
            step_id=str(name),
            default_headers=default_headers,
            timeout_s=timeout_s,
            transport_factory=transport_factory,
        ),
        shutdown=InferenceHttpShutdownHook(),
    )


# ....................... #


def embeddings_http_lifecycle_step(
    base_url: str,
    *,
    default_headers: Mapping[str, str] | None = None,
    timeout_s: float = DEFAULT_REQUEST_TIMEOUT_S,
    transport_factory: InferenceTransportFactory | None = None,
    name: StrKey = "embeddings_http_client",
    depends_on: tuple[StrKey, ...] = (),
) -> LifecycleStep:
    """Lifecycle step opening and closing the client of an ``HttpEmbeddingsDepsModule``.

    *base_url* leaves out ``/v1``: ``https://api.openai.com``, or
    ``https://dashscope.aliyuncs.com/compatible-mode``. The arguments are those of
    :func:`inference_http_lifecycle_step`.
    """

    return LifecycleStep(
        id=name,
        depends_on=depends_on,
        startup=InferenceHttpStartupHook(
            base_url=base_url,
            step_id=str(name),
            default_headers=default_headers,
            timeout_s=timeout_s,
            transport_factory=transport_factory,
            dep_key=EmbeddingsHttpClientDepKey,
        ),
        shutdown=InferenceHttpShutdownHook(dep_key=EmbeddingsHttpClientDepKey),
    )


# ....................... #


def rerank_http_lifecycle_step(
    base_url: str,
    *,
    default_headers: Mapping[str, str] | None = None,
    timeout_s: float = DEFAULT_REQUEST_TIMEOUT_S,
    transport_factory: InferenceTransportFactory | None = None,
    name: StrKey = "rerank_http_client",
    depends_on: tuple[StrKey, ...] = (),
) -> LifecycleStep:
    """Lifecycle step opening and closing the client of an ``HttpRerankDepsModule``.

    *base_url* leaves out ``/v1``: ``https://api.cohere.com``, or
    ``https://dashscope-intl.aliyuncs.com/compatible-api``. The arguments are those of
    :func:`inference_http_lifecycle_step`.
    """

    return LifecycleStep(
        id=name,
        depends_on=depends_on,
        startup=InferenceHttpStartupHook(
            base_url=base_url,
            step_id=str(name),
            default_headers=default_headers,
            timeout_s=timeout_s,
            transport_factory=transport_factory,
            dep_key=RerankHttpClientDepKey,
        ),
        shutdown=InferenceHttpShutdownHook(dep_key=RerankHttpClientDepKey),
    )
