# Unit 62 · RFC 0089 P2 — rerank over a Cohere-style `/v1/rerank` (#1069)

Branch `feat/http-rerank`, PR #1069. §12's P2 in full: the rerank contract, the `cohere` HTTP
provider, the mock, docs and tests (§5.2–§5.4). Row 10 was `OPEN` and is settled here, with a
second protocol for DashScope's compatible endpoint; row 13 stays unsettled for rerank as it is for
embeddings (D-446). No `LOCKED` row was departed from.

**Drift count: 4.** Fourteen entries, D-529 to D-541 and D-597: six `spec-gap`, four `discovery`,
four `drift`. A review of the PR found the four drifts (D-536 to D-539, each a guarantee the plane or a
row already stated and the providers missed, two of them in P1's embeddings provider) and a test
double that proved less than D-530 claimed (D-540).

## D-529 — DashScope's compatible endpoint serves rerank, so P2 ships it as a second protocol

- **Touches:** row 10 (`OPEN`), "whether DashScope's compatible endpoint serves rerank is checked when P2 starts".
- **Built:** checked on 2026-12-04 against DashScope's published API reference
  (help.aliyun.com/en/model-studio/text-rerank-api, docs.qwencloud.com/api-reference/rerank/openai-rerank).
  It does: `POST {base}/compatible-api/v1/reranks` with `{model, query, documents, top_n, instruct?}`,
  answering `{results: [{index, relevance_score}], usage: {total_tokens}}`. That is the `cohere` request and reply
  at a different path: `reranks`, plural, under `/compatible-api` rather than embeddings' `/compatible-mode`. So
  `protocol="cohere"` cannot reach it. `HttpRerankConfig.protocol` takes `"cohere"` (`/v1/rerank`) or
  `"dashscope_compatible"` (`/v1/reranks`). Both share one adapter; only the path differs (`RERANK_PATHS` in
  `src/forze_inference/http/adapters/rerank.py`). `protocol` is required, with no default, as on
  `HttpInferenceConfig`. DashScope documents its scores as relative to one request, so the docs example leaves
  `scores_comparable_across_requests` off and sets `max_documents_per_request=500`, its documented limit.
- **Evidence:** `tests/unit/test_forze_inference/test_http_rerank.py::TestRerankWire::test_the_dashscope_shape_posts_to_its_own_path`.
  It fails when the `dashscope_compatible` path is set to `/v1/rerank` (sabotage sweep, mutant "dashscope path
  wrong"). No call was made to the real endpoint. The wire shape is taken from the vendor's docs only.
- **Class:** `discovery`: the RFC deferred the check to the start of P2, and the answer (same shape, different
  path) only came from doing it.
- **Proposed row:** `ASSUMED`. Rerank wire shapes: P2 ships `cohere` (`POST /v1/rerank`) and
  `dashscope_compatible` (the same request and reply at `POST /v1/reranks`, under DashScope's `/compatible-api`
  base). TEI's `/rerank` and DashScope's native API are added when a deployment needs them. Supersedes row 10. Awaiting the maintainer.

## D-530 — No served reranker runs in CI either: the provider's conformance leg runs over a fake transport

- **Touches:** row 13 (`OPEN`), §6 "an integration test against a served reranker in a container", and D-446's
  proposed row for embeddings.
- **Built:** no container test. The `cohere` leg of the new `rerank` conformance plane runs the shared battery
  over an `httpx.MockTransport` server. That server scores by the mock's word overlap and answers worst first,
  with ties in reverse, so a provider that kept the server's order would fail. 33 further unit tests cover the
  wire, groups, reply refusals, config refusals, budget, tenancy and lifecycle.
- **Evidence:** D-446 holds for rerank. The candidate servers (TEI, vLLM, Infinity) download model weights from
  the hub when they start, so a CI job depending on them fails whenever that download does. Also, TEI's
  `/rerank` is not the `cohere` shape: it takes `texts` and answers a bare list of `{index, score}`. A TEI
  container would therefore not exercise this protocol at all. The plane's legs are
  `tests/unit/test_forze_mock/test_mock_rerank.py::test_rerank_battery` and
  `tests/unit/test_forze_inference/test_http_rerank.py::test_rerank_battery`. `just conformance-check` passes
  with the plane declared.
- **Class:** `discovery`: carried over from D-446, and confirmed for the rerank servers.
- **Proposed row:** `ASSUMED`. No served embeddings or rerank model runs in CI, for now. Both providers are tested
  over a fake transport speaking their wire shape, because the published server images download weights at start.
  Weights baked into an image or cached in CI would lift this. Widens D-446's proposed row to rerank, and
  supersedes row 13. Awaiting the maintainer.

## D-531 — The rerank module has its own client key and lifecycle step

- **Touches:** §5.3, "`HttpRerankDepsModule(client, models=...)` over the same client"; row 15, by analogy.
- **Built:** "the same client" is read as the same client type (`InferenceHttpClientPort`), not the same key.
  The module binds its client under `RerankHttpClientDepKey` ("rerank_http_client"), which
  `rerank_http_lifecycle_step(base_url)` opens and closes. The key and step are exported from
  `forze_inference.http`.
- **Evidence:** `TestRerankLifecycle::test_rerank_opens_its_own_client` wires the rerank and embeddings modules
  together, opens only the rerank step, and shows that only the rerank client is open. It fails when the factory
  resolves `EmbeddingsHttpClientDepKey` ("shared client key") and when the step opens the wrong key ("step opens
  wrong key"). Sharing `EmbeddingsHttpClientDepKey` would also make the two modules collide on one plain key when
  both are wired.
- **Class:** `spec-gap`: row 15 settled this for embeddings, for a reason that applies to rerank word for word
  (rerank usually comes from yet another server), but no row says it.
- **Proposed row:** `ASSUMED`. The rerank module's client has its own dep key and lifecycle step
  (`RerankHttpClientDepKey`, `rerank_http_lifecycle_step`), as embeddings' does under row 15. Awaiting the maintainer.

## D-532 — A model answer without exactly one finite score per document is refused

- **Touches:** nothing in the table covers this. Row 4 is the embeddings counterpart; row 11's "the wire asks
  for every score" depends on it.
- **Built:** `checked_scores` refuses with `infrastructure`, code `rerank_reply_mismatch`, any of these: a
  `results` that is not a list, a result that is not an object, an index that is not an integer, is a boolean,
  is out of range or is repeated, a score that is not a finite number, or fewer scores than documents sent. The
  mock passes a programmed scorer's output through the same check, so a mis-programmed scorer fails where a
  mis-shaped reply would.
- **Evidence:** `TestRerankReplyRefusals` (9 cases) and
  `test_mock_rerank.py::TestMockRerankRegistry::test_a_scorer_that_does_not_fit_fails_as_a_reply_would`
  (3 cases). Mutants removing the range, repeat, boolean, finite, count and list checks each fail at least one.
- **Class:** `spec-gap`: without the check, a server that drops scores leaves the tie order and the group merge of
  row 11 resting on whatever came back, and the spec does not say what to do.
- **Proposed row:** `ASSUMED`. A rerank reply must hold exactly one finite score per document sent, by `index`.
  Otherwise it is `infrastructure`, code `rerank_reply_mismatch`. The mock checks a programmed scorer the same way. Awaiting the maintainer.

## D-533 — Call refusals: a `top_n` below 1 is refused, and both refusals carry codes

- **Touches:** row 12 (`ASSUMED`), which names the kind (`validation`) but no code; nothing covers `top_n`'s range.
- **Built:** `check_rerank_call` runs before any budget check, model resolution or call. It refuses a `top_n`
  that is not an integer of at least 1, booleans included (`validation`, `rerank_invalid_top_n`), and more
  documents than `RerankSpec.max_documents` (`validation`, `rerank_too_many_documents`). A `top_n` larger than
  the document count returns every hit. `RerankSpec.max_documents` below 1 is refused at construction
  (`configuration`).
- **Evidence:** battery checks `check_a_top_n_below_one_is_refused_first` and
  `check_more_documents_than_the_spec_allows_are_refused_first` on both legs, and
  `test_rerank.py::test_a_spec_cap_below_one_is_refused`. Mutants "no top_n refusal", "bool top_n allowed",
  "no max_documents refusal" and "spec cap unchecked" each fail.
- **Class:** `spec-gap`: the port takes `top_n: int | None`, and the spec does not say what 0 or a negative means.
- **Proposed row:** `ASSUMED`. `top_n` is `None` or an integer of at least 1, otherwise `validation`
  (`rerank_invalid_top_n`) before any call. Over `max_documents` is `rerank_too_many_documents`. Awaiting the maintainer.

## D-534 — Rerank token usage reaches the inference meter, from `prompt_tokens` or `total_tokens`

- **Touches:** §4's goal "usage on the meter"; §5.3 is silent.
- **Built:** each request's `usage.prompt_tokens`, or `usage.total_tokens` when the server reports only that
  (vLLM, DashScope), goes to `record_inference_usage(model, input_tokens=...)` and onto the span as input tokens.
  Every token a rerank spends is input. Cohere's `meta.billed_units.search_units` is not tokens, and is not
  recorded.
- **Evidence:** `TestRerankWire::test_usage_reaches_the_meter_per_request[prompt]` and `[total-only]`. The second
  fails without the fallback (mutant "no total_tokens fallback").
- **Class:** `spec-gap`: the goal states it, but the section on the provider does not say which field counts.
- **Proposed row:** `ASSUMED`. Rerank token usage goes to `record_inference_usage` as input tokens, from
  `usage.prompt_tokens`, else `usage.total_tokens`. Search units are not recorded. Awaiting the maintainer.

## D-535 — The ordering and checks are public helpers on the contract

- **Touches:** §5.2 (the contract surface), row 9.
- **Built:** `forze.application.contracts.rerank` exports `check_rerank_call`, `checked_scores`, `rank_hits` and
  `reply_mismatch`, with the three codes, beside the port, spec, hit and key. The mock and the HTTP provider both
  use them, so the order (descending score, ties by index, applied before the cut) exists in one place, ready for
  P3 and P4. The HTTP provider appends each group's scores in input order, so group offsets come from the
  positions and are not added by hand.
- **Evidence:** the battery runs against both adapters through these helpers. Mutants in `rank_hits` ("ties by
  higher index", "no sort", "no top_n cut") fail on both legs, and "groups lose offsets" fails
  `test_grouped_hits_index_the_calls_own_documents`.
- **Class:** `spec-gap`: the spec defines the port but not where its shared rules live.
- **Proposed row:** none. This is a placement choice, and it is reversible without breaking callers of the port.

## D-536 — A token count that is negative, fractional or a bool is not metered, by one rule for every adapter

- **Touches:** §4's goal "the same operational guarantees as the inference plane: ... usage on the meter"; row 7. D-534.
- **Built:** `usage_count(value)` in `forze_inference/http/protocols/generation.py` returns a non-negative,
  non-bool int, or `None`. The generation dialects' `token_usage`, `HttpEmbeddingsAdapter._account` and
  `HttpRerankAdapter._account` all use it. Before this, the embeddings and rerank providers metered any int, so
  `prompt_tokens: 50` followed by `-45` recorded 5. Rerank still falls back to `total_tokens` when `prompt_tokens`
  is not a count. A `prompt_tokens: 0` is a count, so it wins over `total_tokens`, as the review's probe f1b showed.
- **Evidence:** `test_http_rerank.py::TestRerankWire::test_a_count_that_is_not_a_token_count_is_not_metered` (4
  cases) and `test_http_embeddings.py::TestEmbeddingsWire::test_a_count_that_is_not_a_token_count_is_not_metered`
  (3 cases). The `negative` cases failed before the fix, and mutants "usage_count allows negatives", "rerank meters
  raw ints" and "embeddings meters raw ints" each fail them.
- **Class:** `drift`, from a review of the PR: the inference plane already refused negative counts, and both providers were built without
  that rule. The embeddings gap dates from P1.
- **Proposed row:** none. Row 7 stands, and the plane's existing rule now covers the two providers.

## D-537 — A reply number too large for a float is refused as a mismatch, not a raw `OverflowError`

- **Touches:** row 4 (`LOCKED`, embeddings: a reply that does not fit is `infrastructure`,
  `embeddings_dimension_mismatch`). D-532.
- **Built:** `checked_scores` in `contracts/rerank/ranking.py` and the embeddings vector check each convert a value
  to float first, through a local `_finite`, and treat an `OverflowError` as "not a finite number". A 401-digit
  integer score or vector value now raises `rerank_reply_mismatch` or `embeddings_dimension_mismatch`, not a raw
  `OverflowError`. The row is honoured now. Before the fix it was broken by an exception escaping the refusal path.
- **Evidence:** the `huge-integer` cases in `TestRerankReplyRefusals` and `TestEmbeddingsReplyRefusals` failed with
  `OverflowError` before the fix. Mutants "rank overflow unguarded" and "embeddings overflow unguarded" fail them.
- **Class:** `drift`, from a review of the PR: row 4 covers every reply that does not fit, and this one escaped it.
- **Proposed row:** none.

## D-538 — A text value for a boolean switch is refused at construction

- **Touches:** row 11 (`ASSUMED`: grouping only with `scores_comparable_across_requests=True`).
- **Built:** `HttpRerankConfig` refuses a `scores_comparable_across_requests` that is not a bool (`configuration`).
  The text `"false"`, as configuration read from the environment gives it, used to merge groups. The same class
  existed in P1's `HttpEmbeddingsConfig.send_dimensions` (`"false"` sent the dimensions), which now refuses a non-bool
  the same way. `acknowledge_data_egress` was already safe through the egress gate. The inherited `tenant_aware` is
  left alone; see the report.
- **Evidence:** `TestRerankConfigRefusals::test_a_merge_switch_that_is_not_a_bool_is_refused` and
  `TestEmbeddingsConfigRefusals::test_a_dimensions_switch_that_is_not_a_bool_is_refused` (3 cases each) failed
  before the fix. Mutants "merge switch read truthily" and "dimensions switch read truthily" fail them.
- **Class:** `drift`, from a review of the PR: row 11 says merging needs `True`, and a truthy string merged.
- **Proposed row:** none.

## D-539 — The provider sends the documents it checked

- **Touches:** row 12 (`ASSUMED`: more documents than `RerankSpec.max_documents` is a `validation` error before
  any call).
- **Built:** `HttpRerankAdapter.rerank` takes `tuple(documents)` before `check_rerank_call` and uses only that
  snapshot afterwards. The caller's list was checked, then the model name was awaited, then the same list object
  was sent. A list appended to in between reached the wire over the cap, with texts no check had seen.
- **Evidence:** `TestRerankTenancy::test_documents_changed_while_the_model_resolves_are_not_sent`. Its model
  resolver appends a third text to a two-text call on the capped spec. Before the fix the request carried three
  texts. Mutant "no documents snapshot" fails it.
- **Class:** `drift`, from a review of the PR: row 12 promises the cap holds for what is sent, and it did not.
- **Proposed row:** none.

## D-540 — The fake rerank server lists each tie against index order, so the tie checks prove something

- **Touches:** row 11 ("the provider applies the tie order before cutting to `top_n`"). This corrects the
  **Evidence** of D-530, and of the battery's docstring.
- **Built:** the fake server in `test_http_rerank.py` sorted its reply by `(score, index)`, so ties already arrived
  in index order. D-530's claim that it answered "with ties in reverse" was false. A provider breaking
  ties by the server's order passed the whole battery and `test_ties_are_broken_before_the_cut`. The server now
  sorts by `(score, -index)`. `test_the_fake_server_lists_each_tie_from_the_highest_index` pins the double, and
  the comments say what it does. The provider's code was right throughout.
- **Evidence:** the review's mutant, a provider taking the server's list and stable-sorting by score only, now
  fails `check_ties_go_to_the_lower_index`, `check_top_n_cuts_after_the_order` and `test_ties_are_broken_before_the_cut`
  (probe `test_f4_mutant_passes_*` in `scratchpad/test_review-0089_rerank.py`, run against HEAD). The pin test fails
  on the old sort, and mutant "fake server ties ascending" fails it. A stable sort by score alone inside `rank_hits`
  remains an equivalent mutant for both adapters: each builds its scores in input order, so a stable sort keeps
  ties in index order.
- **Class:** `discovery`, from a review of the PR, not counted as drift, because the code met row 11. The defect was in the test double and in D-530's evidence.
- **Proposed row:** none.

## D-541 — `rank_hits` says it trusts its `top_n`

- **Touches:** nothing in the table covers this. It concerns D-535.
- **Built:** the smaller of the review's two options. `rank_hits`'s docstring and the rerank reference page say to
  run `check_rerank_call` first, because a negative `top_n` slices hits from the end. No runtime check was added.
- **Evidence:** documentation only; no test.
- **Class:** `spec-gap`, from a review of the PR: the helpers' preconditions were not stated.
- **Proposed row:** none.

## D-597 — The model mocks refuse an untenanted call on a tenant-aware route

- **Touches:** nothing in the table names the mock's tenancy for model routes; row 11's parity
  between the mock and the providers is the nearest.
- **Built:** `ConfigurableMockRerank`, `ConfigurableMockInference` and `ConfigurableMockEmbeddings`
  read the route's `MockRouteConfig` and refuse a tenant-aware route with no tenant bound
  (`tenant_required`), through one `_route_tenant` helper the document scope now shares. A route
  that is not tenant-aware, or has no config, needs no tenant, as before.
- **Evidence:** `tests/unit/test_forze_mock/test_mock_model_tenancy.py`: the refusal, a bound tenant
  served and an untenanted route served, for each of the three ports. Removing the check from any
  one factory fails its case.
- **Class:** `discovery`, from a review of the PR: the rerank mock skipped the refusal the HTTP
  adapter makes when it resolves its model per tenant, and the inference and embeddings mocks,
  from P1 and before, skipped it the same way.

---
