"""Execution wiring for served-model inference over HTTP."""

from .deps import (
    ConfigurableHttpEmbeddings,
    ConfigurableHttpInference,
    EmbeddingsHttpClientDepKey,
    HttpEmbeddingsConfig,
    HttpEmbeddingsDepsModule,
    HttpInferenceConfig,
    HttpInferenceDepsModule,
    InferenceHttpClientDepKey,
    InferenceWireProtocolName,
)
from .lifecycle import (
    InferenceHttpShutdownHook,
    InferenceHttpStartupHook,
    embeddings_http_lifecycle_step,
    inference_http_lifecycle_step,
)

# ----------------------- #

__all__ = [
    "ConfigurableHttpEmbeddings",
    "ConfigurableHttpInference",
    "EmbeddingsHttpClientDepKey",
    "HttpEmbeddingsConfig",
    "HttpEmbeddingsDepsModule",
    "HttpInferenceConfig",
    "HttpInferenceDepsModule",
    "InferenceHttpClientDepKey",
    "InferenceHttpShutdownHook",
    "InferenceHttpStartupHook",
    "InferenceWireProtocolName",
    "embeddings_http_lifecycle_step",
    "inference_http_lifecycle_step",
]
