"""Rerank routes over a Cohere-style ``/rerank`` endpoint."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Literal, final, get_args

import attrs

from forze.application.contracts.deps import (
    Deps,
    DepsModule,
    merge_deps,
    routed_from_mapping,
)
from forze.application.contracts.egress import require_egress_acknowledged
from forze.application.contracts.rerank import RerankDepKey, RerankSpec
from forze.application.contracts.resolution import NamedResourceSpec
from forze.application.contracts.tenancy import (
    TenancyRouteGroup,
    TenantAwareIntegrationConfig,
    TenantIsolationMode,
    validate_module_tenancy,
)
from forze.base.exceptions import exc
from forze.base.primitives import MappingConverter, StrKeyMapping

from ...adapters.rerank import HttpRerankAdapter
from ...kernel import InferenceHttpClientPort, RoutedInferenceHttpClient
from ...protocols import copy_extra_body
from .keys import RerankHttpClientDepKey

if TYPE_CHECKING:
    from forze.application.execution import ExecutionContext

# ----------------------- #

RerankWireProtocolName = Literal["cohere", "dashscope_compatible"]
"""Supported rerank shapes: ``cohere`` is ``POST /v1/rerank`` (Cohere v1, Jina, vLLM and
several gateways); ``dashscope_compatible`` is the same request and reply at
``POST /v1/reranks`` (DashScope's compatible endpoint)."""

RERANK_REQUEST_KEYS = frozenset({"model", "query", "documents", "top_n"})
"""The fields the provider writes itself, which ``extra_body`` may not name."""

_PROTOCOL_NAMES = frozenset(get_args(RerankWireProtocolName))

# ....................... #


def _copy_extra(value: object) -> Mapping[str, Any] | None:
    return copy_extra_body(value, subject="HttpRerankConfig.extra_body")


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class HttpRerankConfig(TenantAwareIntegrationConfig):
    """Wiring config for one rerank route.

    The query and the texts cross to the endpoint **in plaintext**: the model needs them.
    The operator states that with :attr:`acknowledge_data_egress`; wiring fails closed
    until then.
    """

    model: NamedResourceSpec
    """Server-side model id: a static name, or a ``(tenant_id) -> name`` resolver for a model
    per tenant (namespace-tier isolation)."""

    protocol: RerankWireProtocolName
    """Which shape the endpoint speaks."""

    acknowledge_data_egress: bool = False
    """Must be ``True``: a statement that this route sends its texts to an external endpoint."""

    max_documents_per_request: int | None = None
    """The most documents one request carries; ``None`` sends every call in one request.
    At least 1. A call with more is sent in groups only when
    :attr:`scores_comparable_across_requests` is set, and refused before it is sent
    otherwise."""

    scores_comparable_across_requests: bool = False
    """Whether the model's scores are absolute rather than normalized per request, so the
    scores of separate requests can be merged into one order."""

    extra_body: Mapping[str, Any] | None = attrs.field(
        default=None, converter=_copy_extra, hash=False
    )
    """Fields merged into every request, for a server's own switches (``instruct``)."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        if not isinstance(self.protocol, str) or self.protocol not in _PROTOCOL_NAMES:
            raise exc.configuration(
                f"HttpRerankConfig.protocol={self.protocol!r} is not a rerank shape this "
                f"plane speaks; choose one of {', '.join(sorted(_PROTOCOL_NAMES))}."
            )

        # Text read from the environment is truthy, so "false" would merge scores that
        # cannot be merged.
        if not isinstance(self.scores_comparable_across_requests, bool):
            raise exc.configuration(
                "HttpRerankConfig.scores_comparable_across_requests must be True or False, got "
                f"{self.scores_comparable_across_requests!r}."
            )

        limit = self.max_documents_per_request

        if limit is not None and (
            not isinstance(limit, int) or isinstance(limit, bool) or limit < 1
        ):
            raise exc.configuration(
                "HttpRerankConfig.max_documents_per_request must be None or an integer of at "
                f"least 1, got {limit!r}."
            )

        if owned := sorted(set(self.extra_body or {}) & RERANK_REQUEST_KEYS):
            raise exc.configuration(
                f"HttpRerankConfig.extra_body names {', '.join(owned)}, which the provider "
                "writes itself."
            )

        require_egress_acknowledged(
            subject="HttpRerankConfig",
            detail=(
                "this route sends its query and texts in plaintext to an external endpoint, "
                "and the operator must state that consciously."
            ),
            egress_sensitive=True,
            acknowledged=self.acknowledge_data_egress,
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ConfigurableHttpRerank:
    """Build an :class:`HttpRerankAdapter` for a given spec (one factory per route)."""

    config: HttpRerankConfig

    # ....................... #

    def __call__(self, ctx: "ExecutionContext", spec: RerankSpec) -> HttpRerankAdapter:
        return HttpRerankAdapter(
            spec=spec,
            client=ctx.deps.provide(RerankHttpClientDepKey),
            config=self.config,
            tenant_aware=self.config.tenant_aware,
            tenant_provider=ctx.inv_ctx.get_tenant,
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class HttpRerankDepsModule(DepsModule):
    """Register rerank routes: one :class:`HttpRerankConfig` per spec name.

    The client is opened by
    :func:`~forze_inference.http.execution.lifecycle.rerank_http_lifecycle_step`.
    ``ctx.rerank.model(spec)`` resolves a route by the spec's name.
    """

    client: InferenceHttpClientPort
    """Pre-constructed endpoint client shared by every route."""

    models: StrKeyMapping[HttpRerankConfig] = attrs.field(
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Per-route configs, keyed by spec name."""

    required_tenant_isolation: TenantIsolationMode | None = attrs.field(default=None)
    """Minimum tenant isolation this deployment accepts; wiring fails closed below it.

    ``namespace`` is a per-tenant ``model`` resolver; ``dedicated`` is a
    :class:`~forze_inference.http.RoutedInferenceHttpClient`, each tenant's own endpoint."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        validate_module_tenancy(
            integration="RerankHttp",
            client_is_routed=isinstance(self.client, RoutedInferenceHttpClient),
            groups=[
                TenancyRouteGroup(
                    kind="rerank",
                    configs=self.models,
                    tenant_aware=lambda cfg: cfg.tenant_aware,
                    namespace_resolver=lambda cfg: cfg.model,
                )
            ],
            required_isolation=self.required_tenant_isolation,
            max_supported_isolation="dedicated",
            validation_failed_code="rerank_http_tenancy_validation_failed",
        )

    # ....................... #

    def __call__(self) -> Deps:
        return merge_deps(
            routed_from_mapping(
                self.models,
                bindings=[(RerankDepKey, ConfigurableHttpRerank)],
            ),
            plain={RerankHttpClientDepKey: self.client},
        )
