"""Embeddings over an OpenAI-compatible ``/v1/embeddings`` endpoint: wire, order, refusals."""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest

from forze.application.contracts.embeddings import EmbeddingsSpec
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException
from forze.testing import context_from_modules
from forze_inference.http import (
    HttpEmbeddingsConfig,
    HttpEmbeddingsDepsModule,
    HttpInferenceConfig,
    HttpInferenceDepsModule,
    InferenceHttpClient,
    embeddings_http_lifecycle_step,
    inference_http_lifecycle_step,
)

pytestmark = pytest.mark.unit

# ----------------------- #

_SPEC = EmbeddingsSpec(name="docs", dimensions=3)


def _vector(text: str) -> list[float]:
    return [float(len(text)), float(ord(text[-1])), 1.0]


def _server(
    seen: list[dict[str, Any]],
    *,
    reverse: bool = False,
    usage: int | None = None,
) -> Any:
    """An embeddings server that answers each input with a vector derived from its text."""

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/embeddings"
        body = json.loads(request.content)
        seen.append(body)
        data = [
            {"object": "embedding", "index": i, "embedding": _vector(text)}
            for i, text in enumerate(body["input"])
        ]
        reply: dict[str, Any] = {"data": data[::-1] if reverse else data, "model": "served-v4"}

        if usage is not None:
            reply["usage"] = {"prompt_tokens": usage, "total_tokens": usage}

        return httpx.Response(200, json=reply)

    return handler


def _replying(reply: dict[str, Any]) -> Any:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=json.dumps(reply).encode())

    return handler


async def _client(handler: Any) -> InferenceHttpClient:
    client = InferenceHttpClient()
    await client.initialize("http://embedder", transport=httpx.MockTransport(handler))
    return client


def _config(**overrides: Any) -> HttpEmbeddingsConfig:
    values: dict[str, Any] = {"model": "text-embedding-v4", "acknowledge_data_egress": True}
    values.update(overrides)
    return HttpEmbeddingsConfig(**values)


async def _ctx(handler: Any, config: HttpEmbeddingsConfig | None = None) -> ExecutionContext:
    module = HttpEmbeddingsDepsModule(
        client=await _client(handler), embeddings={"docs": config or _config()}
    )
    return context_from_modules(module)


# ....................... #


class TestEmbeddingsWire:
    async def test_vectors_come_back_in_input_order_by_index(self) -> None:
        seen: list[dict[str, Any]] = []
        ctx = await _ctx(_server(seen, reverse=True))

        vectors = await ctx.embeddings.provider(_SPEC).embed(["a", "bb"])

        assert vectors == [tuple(_vector("a")), tuple(_vector("bb"))]
        assert seen == [
            {"model": "text-embedding-v4", "input": ["a", "bb"], "encoding_format": "float"}
        ]

    async def test_inputs_go_in_sequential_groups(self) -> None:
        seen: list[dict[str, Any]] = []
        ctx = await _ctx(_server(seen), _config(max_inputs_per_request=2))
        texts = ["a", "bb", "ccc", "dddd", "e"]

        vectors = await ctx.embeddings.provider(_SPEC).embed(texts)

        assert [body["input"] for body in seen] == [["a", "bb"], ["ccc", "dddd"], ["e"]]
        assert vectors == [tuple(_vector(text)) for text in texts]

    async def test_no_input_makes_no_call(self) -> None:
        seen: list[dict[str, Any]] = []
        ctx = await _ctx(_server(seen))

        assert await ctx.embeddings.provider(_SPEC).embed([]) == []
        assert seen == []

    async def test_embed_one(self) -> None:
        ctx = await _ctx(_server([]))

        assert await ctx.embeddings.provider(_SPEC).embed_one("abc") == tuple(_vector("abc"))

    async def test_dimensions_are_sent_when_asked(self) -> None:
        seen: list[dict[str, Any]] = []
        ctx = await _ctx(_server(seen), _config(send_dimensions=True))

        await ctx.embeddings.provider(_SPEC).embed(["a"])

        assert seen[0]["dimensions"] == 3

    async def test_the_kind_picks_its_prefix_and_fields(self) -> None:
        seen: list[dict[str, Any]] = []
        config = _config(
            input_prefixes={"query": "query: "},
            input_kind_body={"query": {"input_type": "query"}},
            extra_body={"user": "svc"},
        )
        port = (await _ctx(_server(seen), config)).embeddings.provider(_SPEC)

        await port.embed(["find"], input_kind="query")
        await port.embed(["passage"])

        assert seen == [
            {
                "model": "text-embedding-v4",
                "input": ["query: find"],
                "encoding_format": "float",
                "input_type": "query",
                "user": "svc",
            },
            {
                "model": "text-embedding-v4",
                "input": ["passage"],
                "encoding_format": "float",
                "user": "svc",
            },
        ]

    async def test_usage_reaches_the_meter_per_request(self) -> None:
        ctx = await _ctx(_server([], usage=4), _config(max_inputs_per_request=1))

        async with ctx.inference.metered() as meter:
            await ctx.embeddings.provider(_SPEC).embed(["a", "b"])

        assert (meter.model, meter.input_tokens) == ("served-v4", 8)

    @pytest.mark.parametrize("second", [-45, True, 4.5], ids=["negative", "boolean", "fraction"])
    async def test_a_count_that_is_not_a_token_count_is_not_metered(self, second: object) -> None:
        # One malformed reply in a fan-out must not lower what the whole call spent.
        answer = _server([])
        counts = iter([50, second])

        def handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(answer(request).content)
            return httpx.Response(200, json={**body, "usage": {"prompt_tokens": next(counts)}})

        ctx = await _ctx(handler, _config(max_inputs_per_request=1))

        async with ctx.inference.metered() as meter:
            await ctx.embeddings.provider(_SPEC).embed(["a", "b"])

        assert meter.input_tokens == 50


# ....................... #


def _item(index: object, vector: object) -> dict[str, object]:
    return {"index": index, "embedding": vector}


class TestEmbeddingsReplyRefusals:
    @pytest.mark.parametrize(
        "reply",
        [
            pytest.param({"data": [_item(0, [1.0, 2.0]), _item(1, [1.0, 2.0, 3.0])]}, id="short"),
            pytest.param({"data": [_item(0, [1.0, 2.0, 3.0])]}, id="missing-index"),
            pytest.param(
                {
                    "data": [
                        _item(0, [1.0, 2.0, 3.0]),
                        _item(1, [1.0, 2.0, 3.0]),
                        _item(1, [4.0, 5.0, 6.0]),
                    ]
                },
                id="repeated",
            ),
            pytest.param(
                {"data": [_item(0, [1.0, 2.0, 3.0]), _item(2, [1.0, 2.0, 3.0])]},
                id="out-of-range",
            ),
            pytest.param(
                {"data": [_item(0, [1.0, 2.0, 3.0]), _item(True, [1.0, 2.0, 3.0])]},
                id="boolean-index",
            ),
            pytest.param(
                {"data": [_item(0, [1.0, float("nan"), 3.0]), _item(1, [1.0, 2.0, 3.0])]},
                id="not-finite",
            ),
            pytest.param(
                {"data": [_item(0, [1.0, "2", 3.0]), _item(1, [1.0, 2.0, 3.0])]}, id="text"
            ),
            pytest.param(
                {"data": [_item(0, [1.0, 10**400, 3.0]), _item(1, [1.0, 2.0, 3.0])]},
                id="huge-integer",
            ),
            pytest.param({"embeddings": []}, id="no-data"),
        ],
    )
    async def test_a_reply_that_does_not_fit_is_refused(self, reply: dict[str, Any]) -> None:
        ctx = await _ctx(_replying(reply))

        with pytest.raises(CoreException) as refused:
            await ctx.embeddings.provider(_SPEC).embed(["a", "b"])

        assert refused.value.code == "embeddings_dimension_mismatch"


# ....................... #


class TestEmbeddingsConfigRefusals:
    @pytest.mark.parametrize("limit", [0, -1, True, "8"])
    def test_a_group_size_below_one_is_refused(self, limit: object) -> None:
        with pytest.raises(CoreException, match="max_inputs_per_request"):
            _config(max_inputs_per_request=limit)

    @pytest.mark.parametrize("value", ["false", 1, None])
    def test_a_dimensions_switch_that_is_not_a_bool_is_refused(self, value: object) -> None:
        # Text read from the environment is truthy: "false" would send the dimensions.
        with pytest.raises(CoreException, match="send_dimensions"):
            _config(send_dimensions=value)

    @pytest.mark.parametrize(
        "overrides",
        [
            pytest.param({"extra_body": {"model": "other"}}, id="extra-model"),
            pytest.param({"input_kind_body": {"query": {"input": []}}}, id="kind-input"),
            pytest.param({"extra_body": {"dimensions": 8}}, id="extra-dimensions"),
        ],
    )
    def test_a_body_naming_a_written_field_is_refused(self, overrides: dict[str, Any]) -> None:
        with pytest.raises(CoreException, match="writes itself"):
            _config(**overrides)

    def test_a_field_named_by_both_bodies_is_refused(self) -> None:
        with pytest.raises(CoreException, match="name each field once"):
            _config(extra_body={"user": "a"}, input_kind_body={"document": {"user": "b"}})

    @pytest.mark.parametrize(
        "overrides",
        [
            pytest.param({"input_prefixes": {"passage": "p: "}}, id="prefix-kind"),
            pytest.param({"input_prefixes": {"query": 1}}, id="prefix-text"),
            pytest.param({"input_kind_body": {"passage": {}}}, id="body-kind"),
        ],
    )
    def test_an_unknown_kind_is_refused(self, overrides: dict[str, Any]) -> None:
        with pytest.raises(CoreException, match="'query' or 'document'"):
            _config(**overrides)

    def test_egress_must_be_acknowledged(self) -> None:
        with pytest.raises(CoreException, match="HttpEmbeddingsConfig"):
            HttpEmbeddingsConfig(model="m")


# ....................... #


class TestEmbeddingsTenancy:
    async def test_a_model_per_tenant(self) -> None:
        seen: list[dict[str, Any]] = []
        tenant = uuid4()

        def model(tenant_id: UUID | None) -> str:
            return f"embed-{tenant_id}"

        ctx = await _ctx(_server(seen), _config(model=model, tenant_aware=True))

        with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
            await ctx.embeddings.provider(_SPEC).embed(["a"])

        assert seen[0]["model"] == f"embed-{tenant}"

    async def test_a_tenant_aware_route_refuses_with_no_tenant(self) -> None:
        seen: list[dict[str, Any]] = []
        ctx = await _ctx(_server(seen), _config(tenant_aware=True))

        with pytest.raises(CoreException) as refused:
            await ctx.embeddings.provider(_SPEC).embed(["a"])

        assert (refused.value.code, seen) == ("tenant_required", [])

    async def test_no_input_needs_no_tenant(self) -> None:
        ctx = await _ctx(_server([]), _config(tenant_aware=True))

        assert await ctx.embeddings.provider(_SPEC).embed([]) == []

    def test_a_dedicated_floor_needs_a_routed_client(self) -> None:
        with pytest.raises(CoreException) as refused:
            HttpEmbeddingsDepsModule(
                client=InferenceHttpClient(),
                embeddings={"docs": _config()},
                required_tenant_isolation="dedicated",
            )

        assert refused.value.code == "embeddings_http_tenancy_validation_failed"


# ....................... #


class TestEmbeddingsLifecycle:
    async def test_embeddings_and_inference_open_their_own_clients(self) -> None:
        # An app embeds against one server and generates against another: each step opens
        # the client of its own module.
        embedder, scorer = InferenceHttpClient(), InferenceHttpClient()
        ctx = context_from_modules(
            HttpEmbeddingsDepsModule(client=embedder, embeddings={"docs": _config()}),
            HttpInferenceDepsModule(
                client=scorer,
                models={
                    "score": HttpInferenceConfig(
                        protocol="mlflow", model_name="m", acknowledge_data_egress=True
                    )
                },
            ),
        )
        reached: list[str] = []

        def recording(request: httpx.Request) -> httpx.Response:
            reached.append(request.url.host)
            return _server([])(request)

        steps = (
            embeddings_http_lifecycle_step(
                "http://embedder", transport_factory=lambda: httpx.MockTransport(recording)
            ),
            inference_http_lifecycle_step("http://scorer"),
        )

        for step in steps:
            await step.startup(ctx)

        await ctx.embeddings.provider(_SPEC).embed(["a"])

        assert reached == ["embedder"]

        for step in steps:
            await step.shutdown(ctx)

        with pytest.raises(CoreException, match="not initialized"):
            await ctx.embeddings.provider(_SPEC).embed(["a"])
