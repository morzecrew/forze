# Unit 48 · RFC 0087 P1 — the series contract and the SQLite store

Branch `feat/sealed-series`. This unit covers all of RFC 0087 P1:

- the contract and `ctx.series`;
- the shared engine;
- `DDSketch.to_bins` and `from_bins`;
- the mock rows and `forze_sqlite`;
- the conformance battery on both, run sealed and unsealed;
- the docs page and the recipe.

Rows 11, 19 and 20 are settled as leaned.

**Drift count: 0.** Eight entries, D-434 to D-441: one `discovery`, seven `spec-gap`.

## D-434 — `reencrypt` returns its own report

- **Touches:** row 12's "returning `ReencryptReport`"; §5.8.
- **Built:** `SeriesAdminPort.reencrypt` returns `SeriesReencryptReport`. It carries
  `rewritten`, `skipped_missing` and `quarantined`, and lives in the contract layer.
- **Because:** `ReencryptReport` lives in `forze.application.integrations.crypto`, and the
  import-linter layers forbid a contract from importing an integration. It also has no field
  for the rows `reencrypt` moves into the quarantine.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** `reencrypt` returns `SeriesReencryptReport`, which adds
  `quarantined` to `ReencryptReport`'s two counts. It overrides row 12's return type only.

## D-435 — No transaction spans a compaction step

- **Touches:** §5.5's "runs the compaction step in a transaction of its own"; §5.9's
  transactions bullet.
- **Built:**
  - Each row operation of a store is one transaction. Most are one statement; a quarantine's
    move reads, inserts and deletes, and a drop deletes rows and their quarantined
    counterparts, each in one transaction.
  - `append` commits its raw row before its compaction step starts.
  - A rollup's insert ignores a duplicate, and a drop is bounded by the next tier's watermark.
    So a step cut short is redone by the next call.
  - An in-process lock per store serializes appends and compactions. Without it, a round could
    land in a bucket being rolled up.
- **Because:** the engine opens and seals rows through the async keyring between its reads
  and its writes. A SQLite transaction held across those awaits on the one shared connection
  would take in every other caller's statements.
- **Evidence:** the battery's bounded catch-up check and its retention check.
- **Class:** `discovery`: the keyring's awaits between the statements only showed up once the
  code existed.
- **Proposed row (`ASSUMED`):** each row operation is its own transaction. Compaction steps
  are idempotent and serialized in process, so none spans a transaction.

## D-436 — Which failures set a store aside, or move a row into the quarantine

- **Touches:** §5.7's "a store whose canary fails authentication", §5.5's "a finer row that
  does not open", row 14.
- **Built:**
  - A canary or row does not open when opening it raises `validation` (tampered, misplaced,
    malformed, or sealed under another key) or `not_found` (an unknown master key).
  - Any other failure propagates and moves nothing: `core.crypto.locked`, an unreachable key
    backend, or SQLite's `OperationalError`, such as a locked file.
  - Only damage reported by `PRAGMA quick_check`, or a file that is not a database, counts
    against the file itself.
- **Because:** an outage raising `infrastructure` must not set a sound store aside.
- **Evidence:** the battery's locked-keys check refuses with `core.crypto.locked` on an empty
  store and on a used one, and sets the used one aside only once other keys unlock it. The
  SQLite tests cover a garbage file and a store sealed under a recreated key.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** a store is set aside, and a row quarantined, only when opening
  it raises `validation` or `not_found`, or when SQLite reports the file damaged or not a
  database. Every other failure propagates.

## D-437 — The caps, the quarantine's lifetime and a tier's coverage, as leaned

- **Touches:** rows 11, 19 and 20.
- **Built:**
  - **Caps:** at most 10,000 points per round, keys of at most 256 characters, and a default
    `max_steps` of 5,000.
  - **Quarantine:** a quarantined row is deleted with its tier's rows past `keep`.
  - **`step_unserved`:** a tier's coverage starts at its oldest row.
  - **Error codes:** a bad round, or a naive append time, raises
    `core.series.points_invalid`. A naive or unaligned bound, a bad step or too many steps
    raises `core.series.range_invalid`.
- **Class:** `spec-gap`. These are the OPEN rows, settled as their leans said.
- **Proposed rows:** rows 11, 19 and 20 become `ASSUMED` as leaned.

## D-438 — Only a lost master key counts as `not_found`; the proposal in D-436 narrows

- **Touches:** D-436's proposed row; §5.7; row 14.
- **Built:** a row or canary does not open when opening it raises `validation`, or
  `not_found` with the code `core.crypto.master_key_unknown`. Any other `not_found` propagates
  and moves nothing.
- **Because:** found in review. The KMS port documents `not_found` for an unreachable or
  unresolvable key too, and a cloud backend outage must not set a sound store aside.
- **Evidence:** a keyring stub answering `not_found` with another code leaves the store, and
  its canary, untouched. Widening the classification back is caught.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** it supersedes D-436's proposal. A store is set aside, and a row
  quarantined, only on `validation`, the local KMS's `core.crypto.master_key_unknown`, or SQLite
  reporting the file damaged or not a database.

## D-439 — The `required_reach` floor refuses only an unsealed series

- **Touches:** row 2's "it is checked against `validate_required_reach`".
- **Built:** with a floor wired, an `encryption="none"` series is refused
  (`core.series.reach_floor`). A sealed series meets any floor.
- **Because:** found in review. The floor is the messaging reach ladder. Applied as written,
  an `end_to_end` floor, meant for brokers, would refuse every series, which has no consumer
  past its store and so no `end_to_end` level.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** a series meets any `required_reach` floor by sealing at rest,
  and only an unsealed series falls below one.

## D-440 — A row already in the quarantine is counted, by rollups and by reads

- **Touches:** §5.5's "a row that `reencrypt` moves aside leaves no `missing` count", row 25.
- **Built:**
  - The row store lists a tier's quarantined seconds in a range (`quarantined`).
  - A rollup adds the finer tier's quarantined rows in its bucket to `missing`.
  - A read adds the quarantined rows of the tiers it reads to each step's `Bucket.missing`.
  - Compaction writes its own losses into the rollup before it quarantines those rows, so none
    is counted twice.
  - A bucket holding only quarantined rows still rolls up. `reencrypt` opens and decodes every
    row, sealed or not, and moves any that fails aside, so it sweeps the rows compaction has
    passed, such as one whose move failed after its rollup was stored.
- **Because:** found in review. A row `reencrypt` moved aside before its bucket rolled up would
  otherwise leave that bucket reading as complete, and so would a rollup insert that failed
  after its rows had moved.
- **Evidence:** a battery check reads a step from raw rows and then from its rollup, and gets
  `missing == 1` both times. Dropping either count is caught.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** quarantined rows count toward `missing` wherever their step is
  read or rolled up, once. This overrides §5.5's sentence on rows `reencrypt` moves aside.

## D-441 — `relative_accuracy` is at least 0.01

- **Touches:** §5.2's "`relative_accuracy` outside `(0, 1)`" refusal; row 6.
- **Built:** `SeriesSpec` refuses `relative_accuracy` below 0.01, with `configuration`.
  `DDSketch` itself refuses only an accuracy whose `gamma` rounds to 1.
- **Because:** found in review. A sketch's 2,048 buckets span about `gamma ** 2048`. That is
  10^17 at 0.01, but only about 60 times at 0.001, so realistic values would collapse the low
  quantiles past the bound the spec promises. The sketch's own default is 0.01.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** `relative_accuracy` lies in `[0.01, 1)`.

## Decision-row outcomes — 2026-12-02 (RFC 0087 P1)

The maintainer accepted every row proposed by Unit 48. D-436's proposal was narrowed by D-438
before acceptance, and the two became one row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0087 | 27 | Accepted | `ASSUMED` | `reencrypt` returns `SeriesReencryptReport` | D-434 |
| 0087 | 28 | Accepted | `ASSUMED` | No transaction spans a compaction step | D-435 |
| 0087 | 29 | Accepted | `ASSUMED` | Which failures set a store aside or quarantine a row | D-436, D-438 |
| 0087 | 30 | Accepted | `ASSUMED` | The caps, the quarantine's lifetime and a tier's coverage, as leaned | D-437 |
| 0087 | 31 | Accepted | `ASSUMED` | The `required_reach` floor refuses only an unsealed series | D-439 |
| 0087 | 32 | Accepted | `ASSUMED` | Quarantined rows count toward `missing` once; `reencrypt` sweeps | D-440 |
| 0087 | 33 | Accepted | `ASSUMED` | `relative_accuracy` is at least 0.01 | D-441 |

---
