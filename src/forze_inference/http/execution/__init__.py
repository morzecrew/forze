"""Execution wiring for served-model inference over HTTP."""

from .deps import (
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
    InferenceWireProtocolName,
    RerankHttpClientDepKey,
    RerankWireProtocolName,
)
from .lifecycle import (
    InferenceHttpShutdownHook,
    InferenceHttpStartupHook,
    embeddings_http_lifecycle_step,
    inference_http_lifecycle_step,
    rerank_http_lifecycle_step,
)

# ----------------------- #

__all__ = [
    "ConfigurableHttpEmbeddings",
    "ConfigurableHttpInference",
    "ConfigurableHttpRerank",
    "EmbeddingsHttpClientDepKey",
    "HttpEmbeddingsConfig",
    "HttpEmbeddingsDepsModule",
    "HttpInferenceConfig",
    "HttpInferenceDepsModule",
    "HttpRerankConfig",
    "HttpRerankDepsModule",
    "InferenceHttpClientDepKey",
    "InferenceHttpShutdownHook",
    "InferenceHttpStartupHook",
    "InferenceWireProtocolName",
    "RerankHttpClientDepKey",
    "RerankWireProtocolName",
    "embeddings_http_lifecycle_step",
    "inference_http_lifecycle_step",
    "rerank_http_lifecycle_step",
]
