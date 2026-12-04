# RFC 0089 — Embeddings and rerank over HTTP

- **Status:** 🚧 In progress — P1 shipped (#1046), P2 shipped (#1069). P3 and P4 are demand-gated (§12).
- **Scope:** Two retrieval models for forze. (1) An HTTP provider for the **existing**
  `EmbeddingsProviderPort`, speaking OpenAI's `/v1/embeddings` wire shape, which OpenAI, DashScope's
  compatible mode, vLLM, TEI and Ollama all serve. It lives in `forze_inference.http` and reuses that
  plane's client, egress acknowledgement, usage metering and per-tenant routing; pgvector and Mongo
  vector search can use it with no change. (2) A new **rerank** contract: a `RerankPort` that scores
  candidate texts against a query, with an HTTP provider for the Cohere-style `/rerank` shape and a
  deterministic mock. P1 is the embeddings provider, P2 the rerank contract and its provider.
  Reranking inside search, and a local cross-encoder, are demand-gated later phases. No change to the
  inference contract, and no embeddings dialect on `InferencePort`.
- **Related:** [`embeddings/ports.py`](../src/forze/application/contracts/embeddings/ports.py)
  (`EmbeddingsProviderPort` :18); [`embeddings/specs.py`](../src/forze/application/contracts/embeddings/specs.py);
  [`forze_inference/http/`](../src/forze_inference/http/); [`openai_chat.py`](../src/forze_inference/http/protocols/openai_chat.py);
  [`metering.py`](../src/forze/application/contracts/inference/metering.py) (`record_inference_usage` :190);
  [`_leg_vector.py`](../src/forze_postgres/adapters/search/_leg_vector.py) and
  [`vector.py`](../src/forze_mongo/adapters/search/vector.py), the two consumers;
  [RFC 0006](0006-llm-adapters-token-streaming.md) (generation dialects on the same plane);
  [RFC 0044](0044-lancedb-retrieval-integration.md) (which left reranking out).
- **Origin:** An application team building retrieval on forze asked for an `openai_embeddings`
  protocol in `forze_inference`, so it can embed through DashScope's compatible mode, and for a rerank
  port. The first is a provider for a port forze already has; the second is new.

---

## 1. Summary

```python
HttpEmbeddingsDepsModule(
    client=InferenceHttpClient(),
    embeddings={
        "docs": HttpEmbeddingsConfig(
            model="text-embedding-v4",
            send_dimensions=True,
            max_inputs_per_request=10,
            acknowledge_data_egress=True,
        ),
    },
)
steps = [embeddings_http_lifecycle_step("https://dashscope.aliyuncs.com/compatible-mode")]

vectors = await ctx.embeddings.provider(EmbeddingsSpec(name="docs", dimensions=1024)).embed(chunks)
```

and, in P2:

```python
HttpRerankDepsModule(...)   # HTTP, Cohere-style /rerank
hits = await ctx.rerank.model(RerankSpec(name="rerank")).rerank(query, passages, top_n=5)
# [RerankHit(index=3, score=0.91), RerankHit(index=0, score=0.74), ...]
```

The embeddings provider batches inputs to the provider's limit, keeps their order, checks every
vector's length against the spec, and records token usage on the same meter as inference. The rerank
port takes one query and many texts and returns their indices ordered by score.

## 2. Motivation

- **The embeddings port has no real provider.** `EmbeddingsProviderPort` (`ports.py:18`) and
  `ctx.embeddings.provider(spec)` exist, and Postgres and Mongo vector search resolve their embedder
  through them, embedding a search query with `input_kind="query"` (`_leg_vector.py:83`, `:90`;
  Mongo `vector.py:162`). The only implementation is `MockHashEmbeddingsProvider`
  (`forze_mock/adapters/embeddings.py:14`). An app wanting real vectors writes its own adapter: the
  HTTP call, the batching, the error mapping, the egress decision and the dimension check.
- **One wire shape covers most providers.** `/v1/embeddings` (`{model, input: [...]}` returning
  `{data: [{index, embedding}], usage}`) is served by OpenAI, DashScope's compatible mode, vLLM,
  Hugging Face TEI, Ollama and most hosted gateways. One provider for it serves nearly every
  deployment, as `openai_chat` does for generation.
- **Reranking has no home.** A cross-encoder or a hosted rerank model (Cohere, Jina, DashScope,
  vLLM, TEI) is the usual second stage of retrieval: vector or text search finds candidates, a
  reranker orders them. forze has no contract for it; RFC 0044 listed it as a non-goal (§4, Non-goals), and
  nothing in `src/` scores candidates after retrieval.

## 3. Current state

- **The embeddings contract.** `embed(texts, *, input_kind="document")` returns one vector per text,
  in order; `embed_one(text, *, input_kind)` returns one. `EmbeddingInputKind` is
  `Literal["query", "document"]` (`ports.py:8`), a hint providers may ignore. `EmbeddingsSpec(name,
  dimensions)` (`specs.py:14`) names the profile and the vector length. The dep key is
  `EmbeddingsProviderDepKey` (`deps.py:12`), routed by spec name.
- **Consumers.** Postgres's `vector` engine resolves `ctx.embeddings.provider(EmbeddingsSpec(name,
  dimensions))` from `embeddings_name` and `embedding_dimensions` at port build, so a missing
  provider fails then (`forze_postgres/execution/deps/factories/search.py`, the `vector` case). A
  caller can also pass a ready vector as `SearchOptions.query_vector` (`search/types.py:143`).
- **The inference HTTP plane.** `forze_inference.http` holds an httpx client
  (`InferenceHttpClient`, with `post_json`) and a routed variant per tenant
  (`RoutedInferenceHttpClient`), wire protocols behind one `WireProtocol` interface
  (`protocols/base.py:22`), and four dialects: `kserve_v2`, `mlflow`, `openai_chat`,
  `anthropic_messages`. A route refuses to wire until `acknowledge_data_egress=True`, through the
  shared `require_egress_acknowledged`. Paths are fixed per dialect (`CHAT_COMPLETIONS_PATH =
  "/v1/chat/completions"`, `openai_chat.py:52`), so `base_url` leaves out `/v1`. Usage reaches the
  span and `ctx.inference.metered()` through `record_inference_usage` (`metering.py:190`).
- **Why not an inference dialect.** Inference is typed `InferenceSpec[In, Out]` over Pydantic models,
  one task per spec, and the docs already send embedding models to `ctx.embeddings`
  (`pages/docs/data-events/inference.md:231`). An `openai_embeddings` dialect there would give vector
  search nothing to call.
- **No rerank** anywhere in `src/`, the docs or the RFCs, beyond RFC 0044's non-goal.

## 4. Goals / Non-goals

**Goals**

- A real `EmbeddingsProviderPort` for any server speaking `/v1/embeddings`, usable by vector search
  unchanged.
- The same operational guarantees as the inference plane: egress refused until acknowledged, usage on
  the meter, per-tenant models and endpoints, mapped errors.
- A narrow rerank contract with an HTTP provider and a mock that tests can rely on.

**Non-goals**

- **Not a new inference dialect.** Embeddings stay on `ctx.embeddings`; the inference contract does
  not change.
- **Not vendor SDKs.** One HTTP shape per model kind, as RFC 0006 settled for generation.
- **Not index building.** Chunking, upserting vectors and re-embedding a corpus stay the app's, or a
  search adapter's.
- **Not multimodal.** Text in, vectors or scores out.

## 5. Design

### 5.1 The embeddings provider (P1)

```python
@attrs.define(frozen=True, kw_only=True)
class HttpEmbeddingsConfig(TenantAwareIntegrationConfig):
    model: NamedResourceSpec
    """The model name, or a per-tenant resolver, as ``HttpInferenceConfig.model_name``."""
    acknowledge_data_egress: bool = False
    send_dimensions: bool = False
    """Send the spec's ``dimensions`` in the request, for models that shorten their vectors."""
    max_inputs_per_request: int = 2048
    """At least 1; refused at wiring otherwise."""
    input_prefixes: Mapping[EmbeddingInputKind, str] = attrs.field(factory=dict)
    """Text put before each input of a kind, for models trained with one (``"query: "``)."""
    input_kind_body: Mapping[EmbeddingInputKind, Mapping[str, JsonValue]] = attrs.field(
        factory=dict
    )
    """Request fields per kind, for providers that take one (``{"input_type": "query"}``)."""
    extra_body: Mapping[str, JsonValue] = attrs.field(factory=dict)

@attrs.define(frozen=True, kw_only=True)
class HttpEmbeddingsDepsModule(DepsModule):
    client: InferenceHttpClientPort
    embeddings: StrKeyMapping[HttpEmbeddingsConfig]
    required_tenant_isolation: TenantIsolationMode | None = None
```

- **Request:** `POST /v1/embeddings` with `{"model": ..., "input": [...], "encoding_format":
  "float"}`, plus `dimensions` when `send_dimensions`, the kind's body fields, and `extra_body`. A
  field forze writes cannot be overridden by `extra_body`; the config refuses that at wiring.
- **Batching:** inputs go in groups of `max_inputs_per_request`, sequentially, and come back in input
  order. An empty input list returns `[]` without a call.
- **Response:** `data` is ordered by each item's `index`, not by position, and must hold exactly one
  vector per input. A vector whose length is not the spec's `dimensions` is refused with
  `infrastructure` and code `embeddings_dimension_mismatch`, as is a missing or duplicated index:
  vector search would otherwise write or query with the wrong shape.
- **Errors:** the inference client's mapping, unchanged: 429 is `throttled`, 404 is a route mismatch,
  5xx and transport failures are `infrastructure`.
- **Usage:** `usage.prompt_tokens` goes to `record_inference_usage(model, input_tokens=...)`, so an
  `async with ctx.inference.metered()` scope counts embedding spend with inference spend.
- **Egress:** a route refuses to wire until `acknowledge_data_egress=True`, through
  `require_egress_acknowledged`, with the text that the inputs leave in plaintext.
- **Tenancy:** `model` may be a per-tenant resolver (`namespace`), and the client may be a
  `RoutedInferenceHttpClient` (`dedicated`), validated by `validate_module_tenancy` as the inference
  module does.

The module binds `EmbeddingsProviderDepKey` per route, so `ctx.embeddings.provider(spec)` and both
vector engines resolve it by spec name. Its client sits under a key of its own,
`EmbeddingsHttpClientDepKey`, opened by `embeddings_http_lifecycle_step(base_url)`: the inference
module binds its client under `InferenceHttpClientDepKey`, and one key holds one client, so sharing
it would stop an app embedding against one server while generating against another.

### 5.2 The rerank contract (P2)

```python
@attrs.define(frozen=True, kw_only=True)
class RerankSpec(BaseSpec):
    max_documents: int | None = None
    """The most texts one call may score; ``None`` leaves it to the provider."""

@attrs.define(frozen=True, slots=True)
class RerankHit:
    index: int
    """Position of the text in the call's input."""
    score: float
    """Relevance; comparable only within one call."""

@runtime_checkable
class RerankPort(Protocol):
    def rerank(
        self, query: str, documents: Sequence[str], *, top_n: int | None = None
    ) -> Awaitable[Sequence[RerankHit]]:
        """Score *documents* against *query*; the best first, at most *top_n*."""

RerankDepKey = DepKey[ConfigurableDepPort[RerankSpec, RerankPort]]("rerank")
# ctx.rerank.model(spec)
```

- Hits are ordered by descending score, ties by index. Each index appears at most once. An empty
  `documents` returns `[]` without a call. More documents than `max_documents` is a `validation`
  error before any call, never a silent truncation.
- The dep key is read-plane, like `inference_query`, so a QUERY operation may rerank.
- It is a contract of its own rather than an `InferenceSpec`: one query against many texts returning
  an ordering is a different call from `predict_many`, and search integration (P3) needs to know it
  holds a reranker, as it knows it holds an embedder.

### 5.3 The rerank HTTP provider (P2)

`HttpRerankDepsModule(client, models={name: HttpRerankConfig})` over the same client, with
`HttpRerankConfig(model, protocol, acknowledge_data_egress, max_documents_per_request,
scores_comparable_across_requests, extra_body)`. `max_documents_per_request`, when set, is at least
1, refused at wiring otherwise.

- `protocol="cohere"`: `POST /v1/rerank` with `{model, query, documents, top_n}`, returning
  `{results: [{index, relevance_score}]}`. Cohere's v1, Jina, vLLM and several gateways serve it.
  `top_n` on the wire is the request's document count, so every score comes back; the provider
  orders them (descending score, ties by index) and only then cuts to the caller's `top_n`. A
  server's own tie order never decides which hit survives the cut, in one request or in a group.
- Further shapes (TEI's `/rerank`, DashScope's own rerank API) are added as protocols when a
  deployment needs one (row 10).
- Over `max_documents_per_request`, the provider scores in groups, adds each group's starting
  offset to the indices it returns, so every hit points into the call's own `documents`, and merges
  by score. That is only
  sound for models whose scores are absolute rather than normalized per call, so grouping needs
  `scores_comparable_across_requests=True` (row 11). Without it the route still wires, and a call
  with more documents than `max_documents_per_request` is refused before it is sent: `validation`,
  code `rerank_request_too_large`.

### 5.4 The mock

- Embeddings: `MockHashEmbeddingsProvider` already exists and stays the default.
- Rerank: `MockRerank` scores by the share of the query's lowercased words present in each text, so
  the order is deterministic and a test can predict it, and `MockRerankRegistry.on(name, scorer)` lets
  a test program its own, as `MockInferenceRegistry` does.

### Alternatives considered

- **An `openai_embeddings` dialect on `InferencePort`, as asked.** It fits the plane's protocol
  interface. But inference is typed per task over Pydantic models, so vector search, which takes an
  `EmbeddingsProviderPort`, could not use it, and an app would hold two embedding paths. Rejected; the
  provider reuses the plane's client and guarantees instead of its contract.
- **Rerank as an `InferenceSpec`.** `In = {query, documents}`, `Out = {scores}` would work today. It
  loses the ordering semantics, the `max_documents` refusal and a type search can depend on.
  Rejected.
- **A separate `forze_embeddings` package.** Cleaner name, but a second HTTP client, egress gate and
  meter path for the same servers. Rejected.

## 6. Tests

- **Embeddings:** unit tests over an `httpx.MockTransport` fake: batching and order, `index`-ordered
  responses, the dimension and index refusals, `send_dimensions`, prefixes and kind fields,
  `extra_body` conflicts, usage on the meter, the egress refusal, and tenancy wiring. An integration
  test against a real `/v1/embeddings` server in a container (TEI or Ollama with a small model), and
  pgvector search end to end through the provider.
- **Rerank:** a conformance battery over the mock and the HTTP provider (ordering, ties, `top_n`, the
  `max_documents` refusal, empty input); unit tests for the `cohere` shape over a fake transport:
  every score requested and ties broken before the cut, grouped calls whose hits index the call's
  own `documents`, the oversized-call refusal without comparable scores, and the wiring refusal of a
  `max_documents_per_request` below 1; an integration test against a served reranker in a container.
- **Embeddings wiring:** a `max_inputs_per_request` below 1 is refused at wiring.

## 7. Docs

- `pages/docs/integrations/inference.md`: an embeddings section (DashScope compatible mode as one
  example) and, in P2, a rerank section.
- The vector search page: wiring a real provider instead of the mock.
- A reference page for the rerank contract, and a `contracts.md` row for `rerank`.

## 8. Out of scope

- **Reranking inside search (P3).** A `SearchOptions` or `FederatedSearchSpec` setting that reranks
  the top candidates by a text field. Demand-gated: it needs P2, and an app that wants search to do it
  rather than calling the port itself.
- **A local cross-encoder (P4).** A `RerankPort` over a user-supplied scoring callable under
  `run_cpu`, like the local inference adapter. Demand-gated.
- **Base64 vectors.** `encoding_format: "base64"` halves the response size. Added if a deployment
  measures the need.
- **Engine-side embedding** (`auto_embed` on search). A search engine embedding its own documents is
  RFC 0044's territory.

## 9. Risks

- **A provider that differs on the edges.** Compatible servers vary: some ignore `dimensions`, some
  cap inputs per request lower than OpenAI, some reject `encoding_format`. The dimension check catches
  the first, `max_inputs_per_request` covers the second, and the integration tests run one real
  server.
- **Query and document encodings.** Models trained with prefixes (E5, BGE) score worse without them,
  silently. The docs say to set `input_prefixes` or `input_kind_body` per model.
- **Reranker scores read as probabilities.** The docs and `RerankHit.score` say a score orders texts
  within one call only.

## 10. Unresolved questions

- **Which rerank shapes P2 ships** (row 10): `cohere` first; whether DashScope serves rerank on its
  compatible endpoint or only on its own API is checked when P2 starts.
- **The integration test server** (row 13): TEI or Ollama, settled by which runs a small model
  reliably in CI.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | Embeddings are served through the existing `EmbeddingsProviderPort`, not an inference dialect. Vector search already consumes that port; a second path would split the app's embeddings in two. |
| 2 | `ASSUMED` | The provider lives in `forze_inference.http` and reuses its client, routed client, egress gate, error mapping and usage recording. A separate package would duplicate all of them for the same servers. |
| 3 | `ASSUMED` | One wire shape: OpenAI's `POST /v1/embeddings`, `encoding_format: "float"`. `base_url` leaves out `/v1`, as for `openai_chat`. |
| 4 | `LOCKED` | Every vector's length must equal the spec's `dimensions`, and `data` must hold exactly one vector per input by `index`; otherwise `infrastructure`, code `embeddings_dimension_mismatch`. A wrong-shaped vector would corrupt an index or a query silently. |
| 5 | `ASSUMED` | `input_kind` maps through `input_prefixes` and `input_kind_body` per route; with neither, the kind is ignored, as the port allows. |
| 6 | `ASSUMED` | Inputs go in sequential groups of `max_inputs_per_request`, which must be at least 1, and return in input order; an empty list makes no call. |
| 7 | `ASSUMED` | Token usage goes to `record_inference_usage`, so `ctx.inference.metered()` counts embedding spend. |
| 8 | `LOCKED` | A route refuses to wire without `acknowledge_data_egress=True`. Embedding sends the text itself in plaintext. |
| 9 | `ASSUMED` | Rerank is a contract of its own: `RerankPort.rerank(query, documents, *, top_n)` returning `RerankHit(index, score)` best first, on a read-plane `rerank` dep key, with `ctx.rerank.model(spec)`. |
| 10 | `OPEN` | Rerank wire shapes: P2 ships `cohere` (`/v1/rerank`). TEI and DashScope's own API are added when a deployment needs them; whether DashScope's compatible endpoint serves rerank is checked when P2 starts. |
| 11 | `ASSUMED` | Over `max_documents_per_request`, the provider groups, offsets each group's indices back into the call's input, and merges only with `scores_comparable_across_requests=True`; otherwise such a call is refused before it is sent (`rerank_request_too_large`), while smaller calls on the route still work. Merging normalized scores would misorder. The wire asks for every score and the provider applies the tie order before cutting to `top_n`. |
| 12 | `ASSUMED` | More documents than `RerankSpec.max_documents` is a `validation` error before any call, never a truncation. |
| 13 | `OPEN` | The integration test server for each provider (TEI, Ollama, vLLM), settled by what runs a small model reliably in CI. |
| 14 | `ASSUMED` | The rerank mock scores by query-word overlap, deterministic, and `MockRerankRegistry` lets a test program a scorer. |
| 15 | `ASSUMED` | The embeddings module's client has its own dep key and lifecycle step (`EmbeddingsHttpClientDepKey`, `embeddings_http_lifecycle_step`); the inference module's key holds one client, and embeddings often come from a different server than generation. |

## 12. Phasing

- **P1:** the embeddings provider, its module, docs and tests (§5.1).
- **P2:** the rerank contract, the `cohere` HTTP provider, the mock, docs and tests (§5.2–§5.4).
- **P3 (demand-gated):** reranking the top candidates inside search.
- **P4 (demand-gated):** a local cross-encoder adapter.
