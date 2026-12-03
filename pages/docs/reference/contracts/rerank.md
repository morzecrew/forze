---
title: Rerank
icon: lucide/list-ordered
summary: The rerank contract — order candidate texts by their relevance to one query
---

A reranker is the second stage of retrieval: vector or text search finds candidates, and a
rerank model scores each one against the query and puts the best first. The port is
**read-plane**, so a read-only (`QUERY`) operation may rerank what it retrieved. Wiring a
served model is in [Inference → Rerank](../../integrations/inference.md#rerank-v1rerank).

```python
hits = await ctx.rerank.model(RerankSpec(name="rerank")).rerank(query, passages, top_n=5)
best = [passages[hit.index] for hit in hits]
```

## Spec

`RerankSpec` names one logical reranker; the wiring binds the name to a model:

| Field | Type | Default | Meaning |
|-------|------|---------|---------|
| `name` | `str \| StrEnum` | required | logical name / route |
| `max_documents` | `int \| None` | `None` | the most texts one call may score; `None` leaves it to the provider. At least 1 |

## Surface (`ctx.rerank.model(spec)`)

| Method | Signature | Returns |
|--------|-----------|---------|
| `rerank` | `rerank(query, documents, *, top_n=None)` | `Sequence[RerankHit]`, the best first, at most `top_n` |

Each `RerankHit` carries:

| Field | Type | Meaning |
|-------|------|---------|
| `index` | `int` | position of the text in the call's `documents` |
| `score` | `float` | relevance; comparable only within one call, and not a probability |

## Guarantees

- **Order.** Hits come by descending score, ties by index, and each index appears once.
  The order is applied before the cut to `top_n`, so which of two tied texts survives never
  depends on the order a model returned them in.
- **Refusals before any call.** More documents than `max_documents` is a `validation` error
  (`rerank_too_many_documents`), never a silent truncation, and so is a `top_n` below 1
  (`rerank_invalid_top_n`). No documents return `[]` without calling the model.
- **A reply that does not fit is refused.** A model answer without exactly one finite score
  per document is `infrastructure`, code `rerank_reply_mismatch`.

`check_rerank_call`, `checked_scores` and `rank_hits` are these rules as functions, for a
custom adapter registered under `RerankDepKey`. Run `check_rerank_call` first: `rank_hits`
trusts the `top_n` it is given.

## Implemented by

| Backend | Notes | Integration |
|---------|-------|-------------|
| HTTP, `cohere` | `POST /v1/rerank`: Cohere v1, Jina, vLLM and several gateways | [Inference](../../integrations/inference.md#rerank-v1rerank) |
| HTTP, `dashscope_compatible` | the same request and reply at `POST /v1/reranks` | [Inference](../../integrations/inference.md#rerank-v1rerank) |

`MockRerank` implements it for tests: it scores each text by the share of the query's
words it holds, so a test can predict the order, and `MockRerankRegistry.on(name, scorer)`
programs a route's own scorer.
