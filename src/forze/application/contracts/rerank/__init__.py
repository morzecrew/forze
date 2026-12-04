"""Rerank contracts: order candidate texts by their relevance to a query."""

from .deps import RerankDepKey, RerankDepPort, RerankDeps
from .ports import RerankHit, RerankPort
from .ranking import (
    RERANK_INVALID_TOP_N_CODE,
    RERANK_REPLY_MISMATCH_CODE,
    RERANK_TOO_MANY_DOCUMENTS_CODE,
    check_rerank_call,
    checked_scores,
    rank_hits,
    reply_mismatch,
)
from .specs import RerankSpec

# ----------------------- #

__all__ = [
    "RERANK_INVALID_TOP_N_CODE",
    "RERANK_REPLY_MISMATCH_CODE",
    "RERANK_TOO_MANY_DOCUMENTS_CODE",
    "RerankDepKey",
    "RerankDepPort",
    "RerankDeps",
    "RerankHit",
    "RerankPort",
    "RerankSpec",
    "check_rerank_call",
    "checked_scores",
    "rank_hits",
    "reply_mismatch",
]
