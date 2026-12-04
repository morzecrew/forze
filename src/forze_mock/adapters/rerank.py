"""Deterministic mock :class:`~forze.application.contracts.rerank.RerankPort`.

The mock cannot run a model, so a route scores with a **pure sync function**: by default
:func:`word_overlap_scores`, which a test can predict by reading its texts, or one
programmed per route on a :class:`MockRerankRegistry`. The scores pass through the same
answer check and hit order as the real providers, so a mis-programmed scorer fails here
where a mis-shaped model reply would fail in production.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from typing import final

import attrs

from forze.application.contracts.rerank import (
    RerankHit,
    RerankPort,
    RerankSpec,
    check_rerank_call,
    checked_scores,
    rank_hits,
)
from forze.application.integrations.inference import ensure_budget
from forze.base.primitives import StrKey

# ----------------------- #

MockRerankScorer = Callable[[str, Sequence[str]], Sequence[float]]
"""Pure scoring function for one route: receives the query and the documents and returns one
score per document, in order. Must be a deterministic function of its inputs, so simulation
replays stay exact."""

_WORD = re.compile(r"\w+")

# ....................... #


def word_overlap_scores(query: str, documents: Sequence[str]) -> list[float]:
    """Each document's share of the query's distinct lowercased words; ``0.0`` for every
    document when the query has none."""

    words = set(_WORD.findall(query.lower()))

    if not words:
        return [0.0] * len(documents)

    return [len(words & set(_WORD.findall(text.lower()))) / len(words) for text in documents]


# ....................... #


@final
@attrs.define(slots=True)
class MockRerankRegistry:
    """Programmable scoring functions, keyed by route (spec) name."""

    _scorers: dict[str, MockRerankScorer] = attrs.field(factory=dict[str, MockRerankScorer])

    def on(self, route: StrKey | str, scorer: MockRerankScorer) -> MockRerankRegistry:
        """Score rerank *route* with *scorer*. Returns self (chainable)."""

        self._scorers[str(route)] = scorer

        return self

    def scorer_for(self, route: str) -> MockRerankScorer:
        """The route's scorer, or :func:`word_overlap_scores` when none is programmed."""

        return self._scorers.get(route, word_overlap_scores)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class MockRerank(RerankPort):
    """In-memory ``RerankPort`` bound to one spec and a scorer registry."""

    spec: RerankSpec
    registry: MockRerankRegistry = attrs.field(factory=MockRerankRegistry)

    # ....................... #

    async def rerank(
        self,
        query: str,
        documents: Sequence[str],
        *,
        top_n: int | None = None,
    ) -> list[RerankHit]:
        check_rerank_call(self.spec, documents, top_n)

        if not documents:
            return []

        # Every real provider refuses a spent budget before calling its model; the oracle
        # must too, or a deadline is unobservable anywhere but production.
        ensure_budget(backend="mock")
        scores = self.registry.scorer_for(str(self.spec.name))(query, documents)

        return rank_hits(
            checked_scores(enumerate(scores), expected=len(documents)),
            top_n=top_n,
        )
