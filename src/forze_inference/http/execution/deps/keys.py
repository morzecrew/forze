"""Dependency keys owned by the inference HTTP integration."""

from forze.application.contracts.deps import DepKey

from ...kernel import InferenceHttpClientPort

# ----------------------- #

InferenceHttpClientDepKey = DepKey[InferenceHttpClientPort]("inference_http_client")
"""Key for the pre-constructed endpoint client (initialized via the lifecycle step)."""

EmbeddingsHttpClientDepKey = DepKey[InferenceHttpClientPort]("embeddings_http_client")
"""Key for the embeddings endpoint client, its own so an application can embed against one
server and generate against another (initialized via
:func:`~forze_inference.http.execution.lifecycle.embeddings_http_lifecycle_step`)."""

RerankHttpClientDepKey = DepKey[InferenceHttpClientPort]("rerank_http_client")
"""Key for the rerank endpoint client, its own so an application can rerank against a
different server than it embeds or generates against (initialized via
:func:`~forze_inference.http.execution.lifecycle.rerank_http_lifecycle_step`)."""
