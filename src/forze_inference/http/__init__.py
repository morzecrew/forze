"""Served-model inference over HTTP wire protocols (KServe V2 / MLflow / OpenAI chat /
Anthropic messages).

Requires the ``forze[inference-http]`` extra. One :class:`HttpInferenceDepsModule` binds
inference routes to a model-serving endpoint; the wire dialect is per-route config, so
the same handler code scores against mlserver, KServe, Seldon, Triton, a legacy
MLflow ``/invocations`` server, anything speaking OpenAI's ``/v1/chat/completions``, or
Anthropic's native ``/v1/messages``. :class:`HttpEmbeddingsDepsModule` serves the embeddings
provider from anything speaking OpenAI's ``/v1/embeddings``, and :class:`HttpRerankDepsModule`
the rerank port from a Cohere-style ``/v1/rerank``.
"""

from ._compat import require_inference_http

require_inference_http()

# ....................... #

from .adapters import HttpEmbeddingsAdapter, HttpInferenceAdapter, HttpRerankAdapter
from .execution import (
    ConfigurableHttpEmbeddings,
    ConfigurableHttpInference,
    ConfigurableHttpRerank,
    EmbeddingsHttpClientDepKey,
    HttpEmbeddingsConfig,
    HttpEmbeddingsDepsModule,
    HttpInferenceConfig,
    HttpInferenceDepsModule,
    HttpRerankConfig,
    HttpRerankDepsModule,
    InferenceHttpClientDepKey,
    InferenceHttpShutdownHook,
    InferenceHttpStartupHook,
    InferenceWireProtocolName,
    RerankHttpClientDepKey,
    RerankWireProtocolName,
    embeddings_http_lifecycle_step,
    inference_http_lifecycle_step,
    rerank_http_lifecycle_step,
)
from .kernel import (
    DEFAULT_REQUEST_TIMEOUT_S,
    InferenceHttpClient,
    InferenceHttpClientPort,
    InferenceHttpRoutingCredentials,
    InferenceTransportFactory,
    RoutedInferenceHttpClient,
)
from .protocols import (
    AnthropicMessagesProtocol,
    InferenceOutputMode,
    InferenceStructuredOutput,
    KserveV2Protocol,
    MlflowProtocol,
    OpenAiChatProtocol,
    PromptTemplate,
    WireProtocol,
)
from .settings import InferenceHttpSettings

# ----------------------- #

__all__ = [
    "InferenceHttpSettings",
    "DEFAULT_REQUEST_TIMEOUT_S",
    "AnthropicMessagesProtocol",
    "ConfigurableHttpEmbeddings",
    "ConfigurableHttpInference",
    "ConfigurableHttpRerank",
    "EmbeddingsHttpClientDepKey",
    "HttpEmbeddingsAdapter",
    "HttpEmbeddingsConfig",
    "HttpEmbeddingsDepsModule",
    "HttpInferenceAdapter",
    "HttpInferenceConfig",
    "HttpInferenceDepsModule",
    "HttpRerankAdapter",
    "HttpRerankConfig",
    "HttpRerankDepsModule",
    "InferenceHttpClient",
    "InferenceHttpClientDepKey",
    "InferenceHttpClientPort",
    "InferenceHttpRoutingCredentials",
    "InferenceHttpShutdownHook",
    "InferenceHttpStartupHook",
    "InferenceOutputMode",
    "InferenceStructuredOutput",
    "InferenceWireProtocolName",
    "KserveV2Protocol",
    "MlflowProtocol",
    "OpenAiChatProtocol",
    "PromptTemplate",
    "InferenceTransportFactory",
    "RerankHttpClientDepKey",
    "RerankWireProtocolName",
    "RoutedInferenceHttpClient",
    "WireProtocol",
    "embeddings_http_lifecycle_step",
    "inference_http_lifecycle_step",
    "rerank_http_lifecycle_step",
]
