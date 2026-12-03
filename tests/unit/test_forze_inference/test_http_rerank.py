"""Rerank over a Cohere-style ``/rerank`` endpoint: wire, order, groups, refusals."""

from __future__ import annotations

import json
import time
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest

from forze.application.contracts.rerank import (
    RERANK_REPLY_MISMATCH_CODE,
    RerankHit,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import bind_deadline
from forze.testing import context_from_modules
from forze_inference.http import (
    HttpEmbeddingsConfig,
    HttpEmbeddingsDepsModule,
    HttpRerankConfig,
    HttpRerankDepsModule,
    InferenceHttpClient,
    rerank_http_lifecycle_step,
)
from forze_mock.adapters import word_overlap_scores
from tests.support.rerank_conformance import CAPPED, RERANK_BATTERY, SPEC, Check, RerankHarness

pytestmark = pytest.mark.unit

# ----------------------- #


def _server(
    seen: list[dict[str, Any]],
    *,
    path: str = "/v1/rerank",
    usage: dict[str, int] | None = None,
) -> Any:
    """A rerank server scoring by word overlap, answering worst first and each tie from the
    highest index down: a valid reply whose order a provider must not trust."""

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == path
        body = json.loads(request.content)
        seen.append(body)
        scores = word_overlap_scores(body["query"], body["documents"])
        results = sorted(
            ({"index": i, "relevance_score": s} for i, s in enumerate(scores)),
            key=lambda r: (r["relevance_score"], -r["index"]),
        )
        reply: dict[str, Any] = {"results": results, "model": "served-rerank"}

        if usage is not None:
            reply["usage"] = usage

        return httpx.Response(200, json=reply)

    return handler


def _replying(reply: dict[str, Any]) -> Any:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=json.dumps(reply).encode())

    return handler


async def _client(handler: Any) -> InferenceHttpClient:
    client = InferenceHttpClient()
    await client.initialize("http://reranker", transport=httpx.MockTransport(handler))
    return client


def _config(**overrides: Any) -> HttpRerankConfig:
    values: dict[str, Any] = {
        "model": "rerank-v3.5",
        "protocol": "cohere",
        "acknowledge_data_egress": True,
    }
    values.update(overrides)
    return HttpRerankConfig(**values)


async def _ctx(handler: Any, config: HttpRerankConfig | None = None) -> ExecutionContext:
    config = config or _config()
    module = HttpRerankDepsModule(
        client=await _client(handler),
        models={SPEC.name: config, CAPPED.name: config},
    )
    return context_from_modules(module)


# ....................... #


@pytest.fixture
async def harness() -> RerankHarness:
    seen: list[dict[str, Any]] = []
    ctx = await _ctx(_server(seen))

    return RerankHarness(port_for=ctx.rerank.model, calls=lambda: len(seen), backend="cohere")


@pytest.mark.conformance(plane="rerank", engine="cohere")
@pytest.mark.parametrize("check", RERANK_BATTERY, ids=lambda check: check.__name__)
async def test_rerank_battery(check: Check, harness: RerankHarness) -> None:
    await check(harness)


# ....................... #


class TestRerankWire:
    async def test_the_request_asks_for_every_score(self) -> None:
        seen: list[dict[str, Any]] = []
        ctx = await _ctx(_server(seen), _config(extra_body={"instruct": "rank"}))

        await ctx.rerank.model(SPEC).rerank("apple", ["apple", "pear", "plum"], top_n=1)

        assert seen == [
            {
                "instruct": "rank",
                "model": "rerank-v3.5",
                "query": "apple",
                "documents": ["apple", "pear", "plum"],
                "top_n": 3,
            }
        ]

    def test_the_fake_server_lists_each_tie_from_the_highest_index(self) -> None:
        # The tie checks here and in the battery prove nothing unless the double lists a
        # tie against index order: a provider breaking ties by the server's order passes.
        request = httpx.Request(
            "POST",
            "http://reranker/v1/rerank",
            content=json.dumps({"query": "apple", "documents": ["apple a", "pear", "apple b"]}),
        )
        results = json.loads(_server([])(request).content)["results"]

        assert [result["index"] for result in results] == [1, 2, 0]

    async def test_ties_are_broken_before_the_cut(self) -> None:
        # The server lists the tie at index 2 before the one at index 0.
        ctx = await _ctx(_server([]))

        hits = await ctx.rerank.model(SPEC).rerank("apple", ["apple a", "pear", "apple b"], top_n=1)

        assert hits == [RerankHit(index=0, score=1.0)]

    async def test_the_dashscope_shape_posts_to_its_own_path(self) -> None:
        seen: list[dict[str, Any]] = []
        ctx = await _ctx(
            _server(seen, path="/v1/reranks"), _config(protocol="dashscope_compatible")
        )

        hits = await ctx.rerank.model(SPEC).rerank("plum", ["pear", "plum"])

        assert [hit.index for hit in hits] == [1, 0]
        assert seen[0]["top_n"] == 2

    async def test_grouped_hits_index_the_calls_own_documents(self) -> None:
        seen: list[dict[str, Any]] = []
        config = _config(max_documents_per_request=2, scores_comparable_across_requests=True)
        ctx = await _ctx(_server(seen), config)
        documents = ["pear", "apple x", "plum", "fig", "apple"]

        hits = await ctx.rerank.model(SPEC).rerank("apple", documents, top_n=3)

        assert [(body["documents"], body["top_n"]) for body in seen] == [
            (["pear", "apple x"], 2),
            (["plum", "fig"], 2),
            (["apple"], 1),
        ]
        assert [hit.index for hit in hits] == [1, 4, 0]

    async def test_an_oversized_call_is_refused_when_scores_cannot_merge(self) -> None:
        seen: list[dict[str, Any]] = []
        ctx = await _ctx(_server(seen), _config(max_documents_per_request=2))
        port = ctx.rerank.model(SPEC)

        with pytest.raises(CoreException) as refused:
            await port.rerank("apple", ["apple", "pear", "plum"])

        assert (refused.value.kind, refused.value.code, seen) == (
            ExceptionKind.VALIDATION,
            "rerank_request_too_large",
            [],
        )
        # A call within the limit still goes through on the same route.
        assert [hit.index for hit in await port.rerank("apple", ["pear", "apple"])] == [1, 0]

    async def test_a_spent_budget_refuses_before_resolving_the_model(self) -> None:
        resolved: list[UUID | None] = []
        seen: list[dict[str, Any]] = []

        def model(tenant_id: UUID | None) -> str:
            resolved.append(tenant_id)
            return "m"

        ctx = await _ctx(_server(seen), _config(model=model))

        with bind_deadline(0), pytest.raises(CoreException) as refused:
            await ctx.rerank.model(SPEC).rerank("a", ["a"])

        assert (refused.value.code, resolved, seen) == ("inference_budget_exhausted", [], [])

    async def test_a_budget_that_dies_mid_groups_stops_the_rest(self) -> None:
        seen: list[dict[str, Any]] = []
        answer = _server(seen)

        def slow(request: httpx.Request) -> httpx.Response:
            # In-process transport: the deadline elapses here, not a transport timeout.
            time.sleep(0.05)
            return answer(request)

        config = _config(max_documents_per_request=1, scores_comparable_across_requests=True)
        ctx = await _ctx(slow, config)

        with bind_deadline(0.04), pytest.raises(CoreException) as refused:
            await ctx.rerank.model(SPEC).rerank("a", ["a", "b", "c"])

        assert (refused.value.code, len(seen)) == ("inference_budget_exhausted", 1)

    @pytest.mark.parametrize(
        "usage",
        [
            pytest.param({"prompt_tokens": 4, "total_tokens": 9}, id="prompt"),
            pytest.param({"total_tokens": 4}, id="total-only"),
        ],
    )
    async def test_usage_reaches_the_meter_per_request(self, usage: dict[str, int]) -> None:
        config = _config(max_documents_per_request=1, scores_comparable_across_requests=True)
        ctx = await _ctx(_server([], usage=usage), config)

        async with ctx.inference.metered() as meter:
            await ctx.rerank.model(SPEC).rerank("a", ["a", "b"])

        assert (meter.model, meter.input_tokens) == ("served-rerank", 8)

    @pytest.mark.parametrize(
        ("second", "metered"),
        [
            pytest.param({"prompt_tokens": -45}, 50, id="negative"),
            pytest.param({"prompt_tokens": True}, 50, id="boolean"),
            pytest.param({"prompt_tokens": 4.5}, 50, id="fraction"),
            pytest.param({"prompt_tokens": -45, "total_tokens": 7}, 57, id="negative-then-total"),
        ],
    )
    async def test_a_count_that_is_not_a_token_count_is_not_metered(
        self, second: dict[str, Any], metered: int
    ) -> None:
        # One malformed reply in a fan-out must not lower what the whole call spent.
        answer = _server([])
        usages = iter([{"prompt_tokens": 50}, second])

        def handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(answer(request).content)
            return httpx.Response(200, json={**body, "usage": next(usages)})

        config = _config(max_documents_per_request=1, scores_comparable_across_requests=True)
        ctx = await _ctx(handler, config)

        async with ctx.inference.metered() as meter:
            await ctx.rerank.model(SPEC).rerank("a", ["a", "b"])

        assert meter.input_tokens == metered


# ....................... #


def _result(index: object, score: object) -> dict[str, object]:
    return {"index": index, "relevance_score": score}


class TestRerankReplyRefusals:
    @pytest.mark.parametrize(
        "reply",
        [
            pytest.param({"results": [_result(0, 0.5)]}, id="missing-index"),
            pytest.param(
                {"results": [_result(0, 0.5), _result(1, 0.1), _result(1, 0.2)]}, id="repeated"
            ),
            pytest.param({"results": [_result(0, 0.5), _result(2, 0.1)]}, id="out-of-range"),
            pytest.param({"results": [_result(0, 0.5), _result(True, 0.1)]}, id="boolean-index"),
            pytest.param({"results": [_result(0, float("nan")), _result(1, 0.1)]}, id="not-finite"),
            pytest.param({"results": [_result(0, "0.5"), _result(1, 0.1)]}, id="text-score"),
            pytest.param({"results": [_result(0, 10**400), _result(1, 0.1)]}, id="huge-integer"),
            pytest.param({"results": [_result(0, 0.5), [1, 0.1]]}, id="not-an-object"),
            pytest.param({"data": []}, id="no-results"),
            pytest.param({"results": 7}, id="results-not-a-list"),
        ],
    )
    async def test_a_reply_that_does_not_fit_is_refused(self, reply: dict[str, Any]) -> None:
        ctx = await _ctx(_replying(reply))

        with pytest.raises(CoreException) as refused:
            await ctx.rerank.model(SPEC).rerank("q", ["a", "b"])

        assert refused.value.code == RERANK_REPLY_MISMATCH_CODE


# ....................... #


class TestRerankConfigRefusals:
    @pytest.mark.parametrize("limit", [0, -1, True, "8"])
    def test_a_group_size_below_one_is_refused(self, limit: object) -> None:
        with pytest.raises(CoreException, match="max_documents_per_request"):
            _config(max_documents_per_request=limit)

    @pytest.mark.parametrize("value", ["false", 1, None])
    def test_a_merge_switch_that_is_not_a_bool_is_refused(self, value: object) -> None:
        # Text read from the environment is truthy: "false" would merge scores.
        with pytest.raises(CoreException, match="scores_comparable_across_requests"):
            _config(max_documents_per_request=1, scores_comparable_across_requests=value)

    @pytest.mark.parametrize("field", ["model", "query", "documents", "top_n"])
    def test_an_extra_naming_a_written_field_is_refused(self, field: str) -> None:
        with pytest.raises(CoreException, match="writes itself"):
            _config(extra_body={field: 1})

    @pytest.mark.parametrize("protocol", ["tei", ["cohere"]])
    def test_an_unknown_protocol_is_refused(self, protocol: object) -> None:
        with pytest.raises(CoreException, match="protocol"):
            _config(protocol=protocol)

    def test_egress_must_be_acknowledged(self) -> None:
        with pytest.raises(CoreException, match="HttpRerankConfig"):
            HttpRerankConfig(model="m", protocol="cohere")


# ....................... #


class TestRerankTenancy:
    async def test_a_model_per_tenant(self) -> None:
        seen: list[dict[str, Any]] = []
        tenant = uuid4()

        def model(tenant_id: UUID | None) -> str:
            return f"rerank-{tenant_id}"

        ctx = await _ctx(_server(seen), _config(model=model, tenant_aware=True))

        with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
            await ctx.rerank.model(SPEC).rerank("a", ["a"])

        assert seen[0]["model"] == f"rerank-{tenant}"

    async def test_documents_changed_while_the_model_resolves_are_not_sent(self) -> None:
        # The resolver stands in for any await between the checks and the request: a list
        # the caller appends to meanwhile must not reach the wire past the spec's cap.
        seen: list[dict[str, Any]] = []
        documents = ["apple", "pear"]

        def model(_tenant_id: UUID | None) -> str:
            documents.append("plum")
            return "m"

        ctx = await _ctx(_server(seen), _config(model=model, tenant_aware=True))

        with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=uuid4())):
            hits = await ctx.rerank.model(CAPPED).rerank("apple", documents)

        assert [body["documents"] for body in seen] == [["apple", "pear"]]
        assert [hit.index for hit in hits] == [0, 1]

    async def test_a_tenant_aware_route_refuses_with_no_tenant(self) -> None:
        seen: list[dict[str, Any]] = []
        ctx = await _ctx(_server(seen), _config(tenant_aware=True))

        with pytest.raises(CoreException) as refused:
            await ctx.rerank.model(SPEC).rerank("a", ["a"])

        assert (refused.value.code, seen) == ("tenant_required", [])

    def test_a_dedicated_floor_needs_a_routed_client(self) -> None:
        with pytest.raises(CoreException) as refused:
            HttpRerankDepsModule(
                client=InferenceHttpClient(),
                models={"rerank": _config()},
                required_tenant_isolation="dedicated",
            )

        assert refused.value.code == "rerank_http_tenancy_validation_failed"


# ....................... #


class TestRerankLifecycle:
    async def test_rerank_opens_its_own_client(self) -> None:
        # An app embeds against one server and reranks against another: the rerank step
        # opens the client of its own module only.
        reranker, embedder = InferenceHttpClient(), InferenceHttpClient()
        ctx = context_from_modules(
            HttpRerankDepsModule(client=reranker, models={"rerank": _config()}),
            HttpEmbeddingsDepsModule(
                client=embedder,
                embeddings={"docs": HttpEmbeddingsConfig(model="e", acknowledge_data_egress=True)},
            ),
        )
        reached: list[str] = []

        def recording(request: httpx.Request) -> httpx.Response:
            reached.append(request.url.host)
            return _server([])(request)

        step = rerank_http_lifecycle_step(
            "http://reranker", transport_factory=lambda: httpx.MockTransport(recording)
        )
        await step.startup(ctx)

        await ctx.rerank.model(SPEC).rerank("a", ["a"])

        assert reached == ["reranker"]

        with pytest.raises(CoreException, match="not initialized"):
            await embedder.post_json("/v1/embeddings", {})

        await step.shutdown(ctx)

        with pytest.raises(CoreException, match="not initialized"):
            await ctx.rerank.model(SPEC).rerank("a", ["a"])
