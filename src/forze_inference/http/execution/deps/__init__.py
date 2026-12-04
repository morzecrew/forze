"""Deps wiring for served-model inference over HTTP."""

from .configs import HttpInferenceConfig, InferenceWireProtocolName
from .embeddings import ConfigurableHttpEmbeddings, HttpEmbeddingsConfig, HttpEmbeddingsDepsModule
from .factories import ConfigurableHttpInference
from .keys import EmbeddingsHttpClientDepKey, InferenceHttpClientDepKey, RerankHttpClientDepKey
from .module import HttpInferenceDepsModule
from .rerank import (
    ConfigurableHttpRerank,
    HttpRerankConfig,
    HttpRerankDepsModule,
    RerankWireProtocolName,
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
    "InferenceWireProtocolName",
    "RerankHttpClientDepKey",
    "RerankWireProtocolName",
]
