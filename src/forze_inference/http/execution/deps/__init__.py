"""Deps wiring for served-model inference over HTTP."""

from .configs import HttpInferenceConfig, InferenceWireProtocolName
from .embeddings import ConfigurableHttpEmbeddings, HttpEmbeddingsConfig, HttpEmbeddingsDepsModule
from .factories import ConfigurableHttpInference
from .keys import EmbeddingsHttpClientDepKey, InferenceHttpClientDepKey
from .module import HttpInferenceDepsModule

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
    "InferenceWireProtocolName",
]
