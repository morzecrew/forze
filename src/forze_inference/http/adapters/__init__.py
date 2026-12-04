"""Served-model inference adapters."""

from .embeddings import HttpEmbeddingsAdapter
from .inference import HttpInferenceAdapter
from .rerank import HttpRerankAdapter

# ----------------------- #

__all__ = [
    "HttpEmbeddingsAdapter",
    "HttpInferenceAdapter",
    "HttpRerankAdapter",
]
