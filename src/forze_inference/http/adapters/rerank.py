"""``RerankPort`` over the Cohere-style ``/rerank`` wire shape."""

from collections.abc import Iterator, Mapping, Sequence
from itertools import batched
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, final

import attrs
from opentelemetry import trace

from forze.application.contracts.inference import record_inference_usage
from forze.application.contracts.rerank import (
    RerankHit,
    RerankPort,
    RerankSpec,
    check_rerank_call,
    checked_scores,
    rank_hits,
    reply_mismatch,
)
from forze.application.contracts.resolution import resolve_scoped_namespace
from forze.application.contracts.tenancy import TenancyMixin
from forze.application.integrations.inference import ensure_budget
from forze.base.exceptions import exc
from forze.base.primitives import OnceCell, remaining_time

from ..kernel import InferenceHttpClientPort
from ..protocols.generation import USAGE_INPUT_TOKENS_ATTRIBUTE, request_extras, usage_count

if TYPE_CHECKING:
    from ..execution.deps.rerank import HttpRerankConfig

# ----------------------- #

RERANK_PATHS: Mapping[str, str] = MappingProxyType(
    {"cohere": "/v1/rerank", "dashscope_compatible": "/v1/reranks"}
)
"""The path each rerank protocol serves; ``base_url`` leaves out ``/v1``. Both take
``{model, query, documents, top_n}`` and answer ``{results: [{index, relevance_score}]}``."""

RERANK_REQUEST_TOO_LARGE_CODE = "rerank_request_too_large"
"""More documents than one request carries, on a route whose scores cannot be merged."""

# ....................... #


def _pairs(response: Mapping[str, Any]) -> Iterator[tuple[object, object]]:
    results = response.get("results")

    if not isinstance(results, list):
        raise reply_mismatch("no results list")

    for item in results:
        if not isinstance(item, Mapping):
            raise reply_mismatch("a result that is not an object")

        yield item.get("index"), item.get("relevance_score")


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class HttpRerankAdapter(TenancyMixin, RerankPort):
    """One rerank route: ask for every score, order them, then cut to the caller's ``top_n``."""

    spec: RerankSpec
    client: InferenceHttpClientPort
    config: "HttpRerankConfig"

    _model_cell: OnceCell[str] = attrs.field(
        factory=OnceCell[str],
        init=False,
        eq=False,
        repr=False,
    )

    # ....................... #

    async def _model(self) -> str:
        # A tenant-aware route with no tenant bound fails closed here.
        return await resolve_scoped_namespace(
            self.config.model,
            tenant_id=self._tenant_id_for_resolve(),
            cell=self._model_cell,
        )

    # ....................... #

    def _groups(self, documents: Sequence[str]) -> Sequence[Sequence[str]]:
        limit = self.config.max_documents_per_request

        if limit is None or len(documents) <= limit:
            return [documents]

        # A model that normalizes its scores per request ranks each group on its own
        # scale, so merging the groups would misorder them.
        if not self.config.scores_comparable_across_requests:
            raise exc.validation(
                f"Rerank {self.spec.name!r} sends at most {limit} documents in one request and "
                f"its scores cannot be merged across requests; got {len(documents)}.",
                code=RERANK_REQUEST_TOO_LARGE_CODE,
            )

        return list(batched(documents, limit, strict=False))

    # ....................... #

    def _account(self, response: Mapping[str, Any], *, model: str) -> int:
        """Report one request's tokens to the open meters; return them for the span."""

        usage = response.get("usage")
        tokens = None

        # Every token a rerank request spends is an input token; some servers report
        # only the total.
        if isinstance(usage, Mapping):
            for field in ("prompt_tokens", "total_tokens"):
                if (tokens := usage_count(usage.get(field))) is not None:
                    break

        if tokens is None:
            return 0

        answered = response.get("model")
        record_inference_usage(
            answered if isinstance(answered, str) and answered else model,
            input_tokens=tokens,
        )

        return tokens

    # ....................... #

    async def rerank(
        self,
        query: str,
        documents: Sequence[str],
        *,
        top_n: int | None = None,
    ) -> list[RerankHit]:
        # A snapshot, checked and sent: a caller's list can change while the model name
        # resolves, and the request must carry the texts that were checked.
        documents = tuple(documents)
        check_rerank_call(self.spec, documents, top_n)

        if not documents:
            return []

        groups = self._groups(documents)
        # Before the model name: resolving it can call an application's tenant resolver,
        # and a refused call promises nothing ran.
        ensure_budget(backend=self.config.protocol)
        model = await self._model()
        path = RERANK_PATHS[self.config.protocol]
        scores: list[float] = []
        tokens = 0

        try:
            for group in groups:
                # Per request: a fan-out spends the budget as it goes.
                ensure_budget(backend=self.config.protocol)
                # The config refuses an extra naming a field written here, so the order
                # of the merge decides nothing. ``top_n`` is the group's size, so every
                # score comes back and the order is ours, not the server's.
                body = {
                    **request_extras(self.config.extra_body),
                    "model": model,
                    "query": query,
                    "documents": list(group),
                    "top_n": len(group),
                }
                response = await self.client.post_json(path, body, timeout=remaining_time())
                # Before decoding, so a reply that fails to decode is still counted.
                tokens += self._account(response, model=model)
                # Appended in input order, so each group's indices land at its offset.
                scores.extend(checked_scores(_pairs(response), expected=len(group)))

        finally:
            if tokens:
                trace.get_current_span().set_attribute(USAGE_INPUT_TOKENS_ATTRIBUTE, tokens)

        return rank_hits(scores, top_n=top_n)
