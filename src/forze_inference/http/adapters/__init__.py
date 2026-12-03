"""Served-model inference adapters."""

from .embeddings import HttpEmbeddingsAdapter
from .inference import HttpInferenceAdapter

# ----------------------- #

__all__ = [
    "HttpEmbeddingsAdapter",
    "HttpInferenceAdapter",
]
