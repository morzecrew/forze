"""The in-memory reranker: the oracle's conformance leg, its default scorer, its registry."""

from __future__ import annotations

from collections.abc import Sequence

import pytest

from forze.application.contracts.rerank import RERANK_REPLY_MISMATCH_CODE, RerankHit, RerankSpec
from forze.base.exceptions import CoreException
from forze.base.primitives import bind_deadline
from forze.testing import context_from_modules
from forze_mock import MockDepsModule, MockRerankRegistry
from forze_mock.adapters import word_overlap_scores
from tests.support.rerank_conformance import CAPPED, RERANK_BATTERY, SPEC, Check, RerankHarness

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.fixture
def harness() -> RerankHarness:
    runs: list[int] = []

    def counting(query: str, documents: Sequence[str]) -> list[float]:
        runs.append(len(documents))
        return word_overlap_scores(query, documents)

    registry = MockRerankRegistry().on(SPEC.name, counting).on(CAPPED.name, counting)
    ctx = context_from_modules(MockDepsModule(rerank=registry))

    return RerankHarness(port_for=ctx.rerank.model, calls=lambda: len(runs), backend="mock")


@pytest.mark.conformance(plane="rerank", engine="mock")
@pytest.mark.parametrize("check", RERANK_BATTERY, ids=lambda check: check.__name__)
async def test_rerank_battery(check: Check, harness: RerankHarness) -> None:
    await check(harness)


# ....................... #


class TestWordOverlap:
    def test_each_text_scores_its_share_of_the_query_words(self) -> None:
        scores = word_overlap_scores("Red apple, red!", ["an APPLE", "red apple pie", "pear"])

        assert scores == [0.5, 1.0, 0.0]

    def test_a_query_without_words_scores_nothing(self) -> None:
        assert word_overlap_scores(" ?! ", ["a", "b"]) == [0.0, 0.0]


class TestMockRerankRegistry:
    async def test_an_unprogrammed_module_scores_by_word_overlap(self) -> None:
        port = context_from_modules(MockDepsModule()).rerank.model(SPEC)

        assert await port.rerank("plum", ["pear", "plum"]) == [
            RerankHit(index=1, score=1.0),
            RerankHit(index=0, score=0.0),
        ]

    async def test_a_programmed_scorer_answers_its_route_only(self) -> None:
        registry = MockRerankRegistry().on("by_length", lambda _q, docs: [len(d) for d in docs])
        ctx = context_from_modules(MockDepsModule(rerank=registry))

        hits = await ctx.rerank.model(RerankSpec(name="by_length")).rerank("x", ["aa", "aaa", "a"])
        other = await ctx.rerank.model(SPEC).rerank("aa", ["aa", "aaa"])

        assert [hit.index for hit in hits] == [1, 0, 2]
        assert [hit.index for hit in other] == [0, 1]

    async def test_a_spent_budget_refuses_before_scoring(self, harness: RerankHarness) -> None:
        with bind_deadline(0), pytest.raises(CoreException) as refused:
            await harness.port_for(SPEC).rerank("a", ["a"])

        assert (refused.value.code, harness.calls()) == ("inference_budget_exhausted", 0)

    @pytest.mark.parametrize(
        "scores",
        [
            pytest.param([1.0], id="too-few"),
            pytest.param([1.0, 2.0, 3.0], id="too-many"),
            pytest.param([1.0, float("inf")], id="not-finite"),
        ],
    )
    async def test_a_scorer_that_does_not_fit_fails_as_a_reply_would(
        self, scores: list[float]
    ) -> None:
        registry = MockRerankRegistry().on(SPEC.name, lambda _q, _docs: scores)
        port = context_from_modules(MockDepsModule(rerank=registry)).rerank.model(SPEC)

        with pytest.raises(CoreException) as refused:
            await port.rerank("q", ["a", "b"])

        assert refused.value.code == RERANK_REPLY_MISMATCH_CODE
