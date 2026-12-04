"""Lifecycle wiring for the inference HTTP client."""

from .pool import (
    InferenceHttpShutdownHook,
    InferenceHttpStartupHook,
    embeddings_http_lifecycle_step,
    inference_http_lifecycle_step,
    rerank_http_lifecycle_step,
)

# ----------------------- #

__all__ = [
    "InferenceHttpShutdownHook",
    "InferenceHttpStartupHook",
    "embeddings_http_lifecycle_step",
    "inference_http_lifecycle_step",
    "rerank_http_lifecycle_step",
]
