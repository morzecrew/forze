"""Embeddings routes over an OpenAI-compatible ``/v1/embeddings`` endpoint."""

from collections.abc import Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, cast, final, get_args

import attrs

from forze.application.contracts.deps import (
    Deps,
    DepsModule,
    merge_deps,
    routed_from_mapping,
)
from forze.application.contracts.egress import require_egress_acknowledged
from forze.application.contracts.embeddings import (
    EmbeddingInputKind,
    EmbeddingsProviderDepKey,
    EmbeddingsSpec,
)
from forze.application.contracts.resolution import NamedResourceSpec
from forze.application.contracts.tenancy import (
    TenancyRouteGroup,
    TenantAwareIntegrationConfig,
    TenantIsolationMode,
    validate_module_tenancy,
)
from forze.base.exceptions import exc
from forze.base.primitives import MappingConverter, StrKeyMapping

from ...adapters.embeddings import HttpEmbeddingsAdapter
from ...kernel import InferenceHttpClientPort, RoutedInferenceHttpClient
from ...protocols import copy_extra_body
from .keys import EmbeddingsHttpClientDepKey

if TYPE_CHECKING:
    from forze.application.execution import ExecutionContext

# ----------------------- #

EMBEDDINGS_REQUEST_KEYS = frozenset({"model", "input", "encoding_format", "dimensions"})
"""The fields the provider writes itself, which no configured body may name."""

_INPUT_KINDS = frozenset(get_args(EmbeddingInputKind))

# ....................... #


def _copy_extra(value: object) -> Mapping[str, Any] | None:
    return copy_extra_body(value, subject="HttpEmbeddingsConfig.extra_body")


def _copy_prefixes(value: object) -> Mapping[EmbeddingInputKind, str]:
    if not isinstance(value, Mapping) or not all(
        kind in _INPUT_KINDS and isinstance(prefix, str)
        for kind, prefix in value.items()  # pyright: ignore[reportUnknownVariableType]
    ):
        raise exc.configuration(
            "HttpEmbeddingsConfig.input_prefixes maps 'query' or 'document' to a prefix string."
        )

    return MappingProxyType(cast(dict[EmbeddingInputKind, str], dict(value)))  # pyright: ignore[reportUnknownArgumentType]


def _copy_kind_body(value: object) -> Mapping[EmbeddingInputKind, Mapping[str, Any]]:
    if not isinstance(value, Mapping) or not all(
        kind in _INPUT_KINDS
        for kind in value  # pyright: ignore[reportUnknownVariableType]
    ):
        raise exc.configuration(
            "HttpEmbeddingsConfig.input_kind_body maps 'query' or 'document' to request fields."
        )

    copied: dict[EmbeddingInputKind, Mapping[str, Any]] = {}

    for kind, fields in value.items():  # pyright: ignore[reportUnknownVariableType]
        body = copy_extra_body(fields, subject=f"HttpEmbeddingsConfig.input_kind_body[{kind!r}]")

        if body is not None:
            copied[kind] = body

    return MappingProxyType(copied)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class HttpEmbeddingsConfig(TenantAwareIntegrationConfig):
    """Wiring config for one embeddings route.

    The texts cross to the endpoint **in plaintext**: the model needs them. The operator
    states that with :attr:`acknowledge_data_egress`; wiring fails closed until then.
    """

    model: NamedResourceSpec
    """Server-side model id: a static name, or a ``(tenant_id) -> name`` resolver for a model
    per tenant (namespace-tier isolation)."""

    acknowledge_data_egress: bool = False
    """Must be ``True``: a statement that this route sends its texts to an external endpoint."""

    send_dimensions: bool = False
    """Send the spec's ``dimensions`` in each request, for models that shorten their vectors."""

    max_inputs_per_request: int = 2048
    """The most inputs one request carries; more go in sequential groups. At least 1."""

    input_prefixes: Mapping[EmbeddingInputKind, str] = attrs.field(
        factory=dict, converter=_copy_prefixes, hash=False
    )
    """Text put before each input of a kind, for models trained with one (``"query: "``)."""

    input_kind_body: Mapping[EmbeddingInputKind, Mapping[str, Any]] = attrs.field(
        factory=dict, converter=_copy_kind_body, hash=False
    )
    """Request fields per kind, for servers that take one (``{"input_type": "query"}``)."""

    extra_body: Mapping[str, Any] | None = attrs.field(
        default=None, converter=_copy_extra, hash=False
    )
    """Fields merged into every request, for a server's own switches."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        # Text read from the environment is truthy, so "false" would send the dimensions.
        if not isinstance(self.send_dimensions, bool):
            raise exc.configuration(
                f"HttpEmbeddingsConfig.send_dimensions must be True or False, got "
                f"{self.send_dimensions!r}."
            )

        limit = self.max_inputs_per_request

        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise exc.configuration(
                f"HttpEmbeddingsConfig.max_inputs_per_request must be an integer of at least 1, "
                f"got {limit!r}."
            )

        bodies = {"extra_body": self.extra_body or {}} | {
            f"input_kind_body[{kind!r}]": fields for kind, fields in self.input_kind_body.items()
        }

        for name, fields in bodies.items():
            if owned := sorted(set(fields) & EMBEDDINGS_REQUEST_KEYS):
                raise exc.configuration(
                    f"HttpEmbeddingsConfig.{name} names {', '.join(owned)}, which the provider "
                    "writes itself."
                )

        for kind, fields in self.input_kind_body.items():
            if shared := sorted(set(fields) & set(self.extra_body or {})):
                raise exc.configuration(
                    f"HttpEmbeddingsConfig.input_kind_body[{kind!r}] and extra_body both name "
                    f"{', '.join(shared)}; name each field once."
                )

        require_egress_acknowledged(
            subject="HttpEmbeddingsConfig",
            detail=(
                "this route sends its texts in plaintext to an external endpoint, and the "
                "operator must state that consciously."
            ),
            egress_sensitive=True,
            acknowledged=self.acknowledge_data_egress,
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ConfigurableHttpEmbeddings:
    """Build an :class:`HttpEmbeddingsAdapter` for a given spec (one factory per route)."""

    config: HttpEmbeddingsConfig

    # ....................... #

    def __call__(self, ctx: "ExecutionContext", spec: EmbeddingsSpec) -> HttpEmbeddingsAdapter:
        return HttpEmbeddingsAdapter(
            spec=spec,
            client=ctx.deps.provide(EmbeddingsHttpClientDepKey),
            config=self.config,
            tenant_aware=self.config.tenant_aware,
            tenant_provider=ctx.inv_ctx.get_tenant,
        )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class HttpEmbeddingsDepsModule(DepsModule):
    """Register embeddings routes: one :class:`HttpEmbeddingsConfig` per spec name.

    The client is opened by
    :func:`~forze_inference.http.execution.lifecycle.embeddings_http_lifecycle_step`.
    ``ctx.embeddings.provider(spec)`` and the vector search engines resolve a route by the
    spec's name.
    """

    client: InferenceHttpClientPort
    """Pre-constructed endpoint client shared by every route."""

    embeddings: StrKeyMapping[HttpEmbeddingsConfig] = attrs.field(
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
            integration="EmbeddingsHttp",
            client_is_routed=isinstance(self.client, RoutedInferenceHttpClient),
            groups=[
                TenancyRouteGroup(
                    kind="embeddings",
                    configs=self.embeddings,
                    tenant_aware=lambda cfg: cfg.tenant_aware,
                    namespace_resolver=lambda cfg: cfg.model,
                )
            ],
            required_isolation=self.required_tenant_isolation,
            max_supported_isolation="dedicated",
            validation_failed_code="embeddings_http_tenancy_validation_failed",
        )

    # ....................... #

    def __call__(self) -> Deps:
        return merge_deps(
            routed_from_mapping(
                self.embeddings,
                bindings=[(EmbeddingsProviderDepKey, ConfigurableHttpEmbeddings)],
            ),
            plain={EmbeddingsHttpClientDepKey: self.client},
        )
