"""Port for rerank models: score candidate texts against one query."""

from collections.abc import Awaitable, Sequence
from typing import Protocol, final, runtime_checkable

import attrs

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True)
class RerankHit:
    """One scored text of a rerank call."""

    index: int
    """Position of the text in the call's input."""

    score: float
    """Relevance; comparable only within one call, and not a probability."""


# ....................... #


@runtime_checkable
class RerankPort(Protocol):
    """Order candidate texts by their relevance to a query (the second stage of retrieval)."""

    def rerank(
        self,
        query: str,
        documents: Sequence[str],
        *,
        top_n: int | None = None,
    ) -> Awaitable[Sequence[RerankHit]]:
        """Score *documents* against *query*; the best first, at most *top_n*.

        Hits are ordered by descending score, ties by index, and each index appears at
        most once. No documents return ``[]`` without calling the model.

        :param query: The text the documents are scored against.
        :param documents: The candidate texts; a hit's ``index`` points into them.
        :param top_n: The most hits to return, at least 1; ``None`` returns every text.
        :returns: The hits, best first.
        :raises CoreException: ``validation`` for more documents than the spec's
            ``max_documents``, or a *top_n* below 1, before any call.
        """
        ...  # pragma: no cover
