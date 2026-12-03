"""Shared ``RerankPort`` conformance battery.

The port promises an order, not just scores: best first, ties by index, each index once,
cut to ``top_n`` only after ordering, and refusals (``max_documents``, a ``top_n`` below 1)
before the model is called. A provider can return the right scores and still break every
one of these, most easily by trusting the server's own order or by letting the server cut.

Both legs score with the mock's query-word overlap, so the expected orders below can be
read off the texts. The HTTP leg's fake server answers worst first, and lists each tie from
the highest index down, so a provider that keeps the server's order, or breaks ties by it,
fails here.

Used by:

- ``tests/unit/test_forze_mock/test_mock_rerank.py`` (the oracle)
- ``tests/unit/test_forze_inference/test_http_rerank.py`` (the ``cohere`` shape)
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import attrs
import pytest

from forze.application.contracts.rerank import (
    RERANK_INVALID_TOP_N_CODE,
    RERANK_TOO_MANY_DOCUMENTS_CODE,
    RerankPort,
    RerankSpec,
)
from forze.base.exceptions import CoreException, ExceptionKind

# ----------------------- #

SPEC = RerankSpec(name="rerank")
CAPPED = RerankSpec(name="capped", max_documents=2)
"""The route names a harness serves: one open, one capped at two documents."""


@attrs.define(slots=True, kw_only=True, frozen=True)
class RerankHarness:
    """One provider's seam for the battery."""

    port_for: Callable[[RerankSpec], RerankPort]
    """Resolve the port for :data:`SPEC` or :data:`CAPPED`."""

    calls: Callable[[], int]
    """How many times the model has been called so far: requests, or scorer runs."""

    backend: str
    """Label used in assertion messages."""


Check = Callable[[RerankHarness], Any]
"""One battery check."""


# ....................... #


async def check_hits_come_best_first(h: RerankHarness) -> None:
    hits = await h.port_for(SPEC).rerank("red apple", ["green pear", "red apple pie", "red car"])

    assert [hit.index for hit in hits] == [1, 2, 0], h.backend
    assert [hit.score for hit in hits] == sorted((hit.score for hit in hits), reverse=True)


async def check_ties_go_to_the_lower_index(h: RerankHarness) -> None:
    hits = await h.port_for(SPEC).rerank("apple", ["apple one", "pear", "apple two", "apple three"])

    assert [hit.index for hit in hits] == [0, 2, 3, 1], h.backend


async def check_top_n_cuts_after_the_order(h: RerankHarness) -> None:
    """Two of three tied texts survive the cut, and they are the two lowest indices."""

    documents = ["apple one", "pear", "apple two", "apple three"]
    port = h.port_for(SPEC)

    assert [hit.index for hit in await port.rerank("apple", documents, top_n=2)] == [0, 2]
    assert len(await port.rerank("apple", documents, top_n=10)) == 4, h.backend


async def check_every_index_appears_once(h: RerankHarness) -> None:
    documents = ["a b", "b c", "c d", "d e", "e f"]
    hits = await h.port_for(SPEC).rerank("b d", documents)

    assert sorted(hit.index for hit in hits) == list(range(len(documents))), h.backend


async def check_more_documents_than_the_spec_allows_are_refused_first(h: RerankHarness) -> None:
    """Refused whole, before any call: never a silent cut to the first two."""

    before = h.calls()

    with pytest.raises(CoreException) as refused:
        await h.port_for(CAPPED).rerank("apple", ["apple", "pear", "plum"])

    assert (refused.value.kind, refused.value.code) == (
        ExceptionKind.VALIDATION,
        RERANK_TOO_MANY_DOCUMENTS_CODE,
    ), h.backend
    assert h.calls() == before, h.backend
    assert len(await h.port_for(CAPPED).rerank("apple", ["apple", "pear"])) == 2


async def check_no_documents_make_no_call(h: RerankHarness) -> None:
    before = h.calls()

    assert list(await h.port_for(SPEC).rerank("apple", [])) == [], h.backend
    assert h.calls() == before, h.backend


async def check_a_top_n_below_one_is_refused_first(h: RerankHarness) -> None:
    before = h.calls()

    for top_n in (0, -1, True):
        with pytest.raises(CoreException) as refused:
            await h.port_for(SPEC).rerank("apple", ["apple"], top_n=top_n)

        assert (refused.value.kind, refused.value.code) == (
            ExceptionKind.VALIDATION,
            RERANK_INVALID_TOP_N_CODE,
        ), (h.backend, top_n)

    assert h.calls() == before, h.backend


# ....................... #

RERANK_BATTERY: tuple[Check, ...] = (
    check_hits_come_best_first,
    check_ties_go_to_the_lower_index,
    check_top_n_cuts_after_the_order,
    check_every_index_appears_once,
    check_more_documents_than_the_spec_allows_are_refused_first,
    check_no_documents_make_no_call,
    check_a_top_n_below_one_is_refused_first,
)
