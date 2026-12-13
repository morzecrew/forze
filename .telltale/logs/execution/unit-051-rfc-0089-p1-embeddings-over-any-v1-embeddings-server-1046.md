# Unit 51 · RFC 0089 P1 — embeddings over any `/v1/embeddings` server (#1046)

Branch `feat/http-embeddings`, PR #1046. §5.1 in full: the provider, its module, docs and tests.
Row 15, the provider's own client key, was found while building and was appended to the RFC in
its own PR (#1035) before that merged, so it has no entry here.

**Drift count: 0.** One entry, D-446: one `discovery`.

## D-446 — No served model runs in CI; the provider is tested over a fake transport

- **Touches:** row 13 (`OPEN`), "the integration test server for each provider (TEI, Ollama,
  vLLM), settled by what runs a small model reliably in CI", and §6's container test.
- **Built:** no container test. The provider's 32 unit tests run over a fake transport that
  answers in the `/v1/embeddings` wire shape: body and index order, grouping, prefixes and
  per-kind fields, metering, eight reply refusals and the config refusals.
- **Evidence:** TEI and Ollama, run from their published images as the RFC's test would, download
  model weights from the hub when they start, so a CI job that depends on them fails whenever
  that download does. Serving a model from a local directory avoids the download, but needs its
  weights baked into an image or cached in CI, which this unit did not set up.
- **Class:** `discovery`: what runs reliably in CI could only be learned by trying.
- **Proposed row:** `ASSUMED` — **No served embeddings model runs in CI, for now**: the provider
  is tested over a fake transport speaking the wire shape, because the published server images
  download their weights at start. A model served from weights baked into an image or cached in
  CI would lift this. Supersedes row 13. Awaiting the maintainer.

---
