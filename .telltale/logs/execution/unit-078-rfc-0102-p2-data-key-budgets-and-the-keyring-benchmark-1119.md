# Unit 78 · RFC 0102 P2 — data-key budgets and the keyring benchmark (#1119)

Branch `feat/keyring-cache-p2`, PR #1119, after #1108 (Unit 69) and #1116 (Unit 75). §12's P2:
the `DataKeyBudget` type and its aliases (§5.3) and the benchmark (§6). `Keyring(budget=...)` and
`CryptoDepsModule(budget=...)` take it, the decrypt TTL bounds the tenant-to-key map as row 14
says for P2, and `Keyring.budget` is readable (row 15). The benchmark is
`tests/perf/test_forze_keyring_perf.py`. P3 is not built. Row 8 (`OPEN`) stays open, as the row
itself says execution does not choose its numbers (D-969). Row 1, the one `LOCKED` row, is not
touched. Release A holds: no default changes and no boot that worked before is refused
(D-960, D-962). Nothing a deployment stores changes.

**Drift count: 9.** Eighteen entries, D-960 to D-977: eight `spec-gap`, nine `drift`, one
`irreducible`. All nine drifts are defects of this branch, fixed on it. Two were found by tests
written while building: a seal's read-back copy expired at the
decrypt TTL from the key's fill, so a late seal under a decrypt TTL shorter than the encrypt TTL
could not read its own write back (D-963); and the inline fill of a synchronous backend generated
a fresh key whenever a scope's lookup had expired, so the decrypt TTL capped encrypt reuse there
(D-965). Five were raised by a review of the branch, which also ran 300 concurrency and
cancellation trials over 25,599 seals and found no budget overrun: a warm passed a key whose bytes
were spent, so a write failed at every byte rotation (D-971); a later seal in the same scope did
not extend its read-back copy (D-972); a TTL alias at or under zero no longer expired a key at once
(D-973); D-965's fix changed the key backend's calls under defaults (D-974); and the aliases
stopped being settable (D-975). Two were raised by a review of the PR: a warm, which seals
nothing, kept a seal's read-back copy past the decrypt TTL from that seal (D-976); and a budget
took a float or NaN for a count, which bounded at its ceiling or at nothing (D-977). The
departures are D-960 (the aliases are not validated as a budget is, so they refuse nothing they
took; its zero-TTL mapping is replaced by D-973, and its use mapping extended by D-977) and D-962
(`stream_max_chunks` has no default bound). Twenty-eight deliberate breaks of the first build's
checks, twenty-six of the review fixes', three of D-976's and nine of D-977's, at least one per
new check, were each committed first, applied with an asserted replacement, run, and restored
with `git checkout --`; each failed at least one test. A first run of twenty-seven left eight unseen: one break changed nothing and was rewritten,
tests for six landed in `e624fd467`, and one clause no input reaches was dropped in `58330e64b`
with its break. Every new test function failed before its change or under a break.

## D-960 — The aliases refuse nothing they accepted before

- **Touches:** row 6 (`ASSUMED`): "`max_dek_messages` and `dek_ttl_seconds` remain as aliases";
  §5.3: "The aliases build a budget" and "Values are validated in `__attrs_post_init__`:
  integers positive, TTLs above zero"; Release A: no boot that worked before is refused.
- **Built:** `DataKeyBudget` validates what it is given and refuses a use, byte or chunk bound
  under one and a TTL at or under zero with `configuration` `core.crypto.bad_data_key_budget`.
  The aliases are mapped, not validated, because the keyring never checked them:
  - a `max_dek_messages` under one becomes one. Both seal each value under a fresh key. The one
    difference: `warm` under 0 raised `core.crypto.cache_purged` on every call, since its key
    never had a use left, and under 1 it warms;
  - a `dek_ttl_seconds` at or under zero becomes one microsecond, the shortest a `timedelta`
    holds. Both expire a key once the clock moves;
  - a `dek_ttl_seconds` that is NaN, infinite or past `timedelta.max` becomes no TTL. None of them
    ever reached a deadline: NaN compares false and the others never arrive.
- **Evidence:** `test_keyring_budget.py::test_a_use_alias_under_one_seals_each_value_under_a_fresh_key`
  (red before the change: `warm` raised `cache_purged`),
  `::test_a_ttl_alias_at_or_under_zero_expires_a_key_once_the_clock_moves` and
  `::test_a_ttl_alias_past_any_deadline_never_expires_a_key`. Breaks: passing the use alias
  through unmapped, dropping the microsecond floor, flooring no negative before `timedelta`, and
  dropping the ceiling each failed a test, the first three with `bad_data_key_budget` or
  `OverflowError` where the keyring used to build.
- **Class:** `spec-gap`: §5.3 validates the aliases as a budget without noting that the keyring
  accepted every value of them.
- **Action:** departed from §5.3's validation for alias input only.
- **Proposed row:** amend row 6, `ASSUMED`: the aliases map every value they took before (a use
  bound under one to one, a TTL at or under zero to one microsecond, a TTL past any deadline to
  none); `DataKeyBudget` validates what it is given. Validating the aliases too is a breaking
  release's decision.

## D-961 — Setting an alias means passing one, and the keyring reads them back from its budget

- **Touches:** row 6 (`ASSUMED`): "setting an alias together with `budget` refuses with
  `configuration`".
- **Built:** the aliases default to `None` on `Keyring` and on `CryptoDepsModule`, so "set" means
  passed, and passing either beside `budget` raises `configuration` `core.crypto.budget_and_alias`
  when the keyring is built (for the module, when its `Deps` are). The check runs first in
  `__attrs_post_init__`, before the keyring registers with a lockable backend. On the keyring the
  alias names read back from the budget in force: `max_dek_messages` is `encrypt_max_uses`, and
  `dek_ttl_seconds` is the longer of the two TTLs, `None` when either path has none, which is
  §5.4's bound on how long a cached key stays live. Both read as before for every keyring built
  without a budget. On the module the alias fields read `None` when unset, where
  `max_dek_messages` read `2**20`; nothing in `src` reads them.
- **Evidence:** `test_keyring_budget.py::test_a_budget_and_an_alias_together_are_refused`,
  `::test_the_aliases_read_back_from_the_budget`, `::test_a_keyring_with_no_budget_keeps_today_s_bounds`;
  `test_crypto_module.py::test_a_budget_and_an_alias_together_are_refused_when_the_deps_are_built`,
  `::test_the_budget_is_forwarded`, and the existing `::test_keyring_cache_and_ttl_knobs_are_forwarded`,
  unchanged. Breaks: never refusing, `max_dek_messages` a constant, the shorter TTL for
  `dek_ttl_seconds`, `None` only when both TTLs are, and the module dropping `budget=` each failed
  a test.
- **Class:** `spec-gap`: row 6 does not say how a default-valued alias is told from a set one, or
  what the alias names read once a budget can differ per path.
- **Proposed row:** fold into row 6.

## D-962 — `stream_max_chunks` has no default bound

- **Touches:** §5.3's code block (`stream_max_chunks: int = 1 << 32`); row 7 (`ASSUMED`):
  "Defaults stay at today's values"; §10 ("2^32 is a placeholder"); Release A.
- **Built:** `stream_max_chunks: int | None = None`. Today nothing bounds a stream's chunks, and a
  default of `2**32` would refuse a stream of more chunks, which a chunk size of 1 reaches past
  4 GiB, where none is refused now. Set, it is validated like the other bounds.
- **Evidence:** `test_data_key_budget.py::test_the_defaults_are_the_keyring_s_own` pins every
  default; `test_keyring_budget.py::test_a_stream_is_refused_at_the_chunk_past_its_bound` and
  `::test_each_stream_seals_up_to_its_chunk_bound` the bound when set.
- **Class:** `spec-gap`: §5.3's default and row 7 disagree.
- **Action:** departed from §5.3's default, following row 7.
- **Proposed row:** amend row 7, `ASSUMED`: `stream_max_chunks` defaults to no bound; `2**32`
  stays a §10 placeholder for P3.

## D-963 — A seal's read-back copy first expired from the fill, and late seals lost it

- **Touches:** §5.3: "The decrypt cache keeps a retired key until `decrypt_ttl` or eviction, so a
  read-after-write still hits"; D-715 (each seal seeds its own scope) and D-718 (a seed expires
  with the active key).
- **Built:** the first build carried D-718 over as "the decrypt TTL counted from the key's fill".
  Under a decrypt TTL shorter than the encrypt TTL, every seal after that point left a copy that
  had already expired, so a write path that decodes the rows it just wrote with no pre-pass (the
  path D-715 names) raised `cipher_not_warm` while the key still sealed. Fixed in commit
  `4314db3b2` by D-964's rule.
- **Evidence:** `test_keyring_budget.py::test_a_short_decrypt_ttl_drops_opened_keys_while_the_active_key_seals_on`
  (a seal at 11 under a decrypt TTL of 10 reads back) and
  `::test_each_scope_reads_its_write_back_for_the_decrypt_ttl_from_its_seal`, both paths, all
  four red against the first build.
- **Class:** `drift`: §5.3 promises the read-after-write, and the first build broke it.

## D-964 — A read-back copy lives the decrypt TTL from its seal, capped at the longer TTL from the fill

- **Touches:** §5.3 (as in D-963); §5.4: "The bound is the longer of the two TTLs"; D-718.
- **Built:** a copy a seal leaves expires at the earlier of its own seal plus the decrypt TTL and
  the key's fill plus the longer of the two TTLs (`None` when either path has none). A present
  copy is left as it is, as D-715 has it. With one TTL on both paths the cap is the key's own
  deadline, so D-718 is unchanged. The cap keeps §5.4's bound: no plaintext data key stays cached
  longer than the longer TTL after the key backend was last asked. It can end a copy sooner than
  "`decrypt_ttl`" after a late seal, which §5.3 does not measure from any point; the immediate
  read-after-write still hits.
- **Evidence:** `test_keyring_budget.py::test_no_read_back_copy_outlives_the_longer_ttl_from_the_fill`
  (encrypt TTL 10, decrypt TTL 5: a seal at 8 reads back at 9 and not at 11, both paths), and
  the existing `test_keyring_lifecycle.py::test_a_scope_seeded_from_a_cached_key_loses_the_entry_when_the_key_expires`.
  Breaks: taking the cap for the seal's own deadline, dropping the cap, and the shorter TTL as
  the cap each failed a test.
- **Class:** `spec-gap`: §5.3 and §5.4 each bound a copy, from different points.
- **Proposed row:** none; amend §5.1's seeding sentence, as D-715 and D-718 propose, to "each seal
  seeds its own scope for the decrypt TTL, never past the longer TTL from the fill".

## D-965 — The inline fill reused no cached key, so the decrypt TTL capped encrypt reuse there

- **Touches:** §4 Goals: "Encrypt reuse and decrypt residency are bounded separately"; row 14
  (`ASSUMED`): the tenant-to-key map expires with the decrypt TTL.
- **Built:** with a fully synchronous backend (a sync KMS and a sync directory: the mock, or
  `LocalKeyManagement` with a static directory) `encrypt_sync` fills a miss inline. That fill
  resolved the key again and always generated a data key. With one TTL the scope's lookup and
  the key expired together, so this never showed; once the lookup expires with the decrypt TTL
  alone, a sync seal past it dropped a usable active key. Fixed in commit `62095ebfc`: the fill
  takes a cached key the seal fits under, counted as a hit, and retires one it does not fit,
  counted in `budget_rotations`. The fill had never counted that retirement, with one TTL too.
- **Evidence:** the `[sync]` cases of `test_keyring_budget.py::test_a_short_decrypt_ttl_drops_opened_keys_while_the_active_key_seals_on`
  and `::test_each_scope_reads_its_write_back_for_the_decrypt_ttl_from_its_seal`, red against the
  first build with two data keys generated; `::test_a_sync_seal_whose_lookup_expired_with_its_key_counts_the_key_it_retires`,
  red with no rotation counted. Breaks: never reusing and never counting each failed a test.
- **Class:** `drift`: the Goals bound the two paths apart, and the first build tied them on this
  path. The missed count is older than this RFC.

## D-966 — `warm` cannot reserve bytes, so a sync seal crossing the byte bound meets a cold cache

- **Touches:** §5.3: "`warm()` still does not consume" and the byte bound; D-721 (a pre-pass
  returns once the sync call after it would hit).
- **Built:** `warm` checks that the active key has one more use and its TTL, and counts no bytes,
  since it cannot know the size of the values to come. A sync seal whose value would cross
  `encrypt_max_bytes` retires the key; under a backend that cannot fill inline it then raises
  `cipher_not_warm` until the next `warm`, as the use bound already did when a batch ran past it.
  The write gateways warm once before encoding a batch, and the search snapshot warms again on
  that error. The
  docstrings of `warm` and `encrypt_sync` say so.
- **Evidence:** `keyring.py` `warm` (`self._fits(active, 0)`) and `encrypt_sync`; the byte-bound
  tests run the sync path under the local backend, which fills inline.
- **Class:** `spec-gap`.
- **Proposed row:** none for P2, where every bound is opt-in and the defaults are unchanged.
  **For P3:** a preset that requires finite uses or bytes meets this on every synchronous batch
  larger than one key's budget. At `2**16` uses, a `create_many` of 10,000 rows with seven
  encrypted fields is 70,000 sync seals after one `warm`. P3 needs either numbers above the
  largest sync batch or a codec that warms again mid-batch.

## D-967 — The refusals' codes

- **Touches:** §5.3: "refuses with `configuration`", "`encrypt_stream` refuses past
  `stream_max_chunks`" (no code), and the proposed `core.crypto.value_over_budget`.
- **Built:** `core.crypto.bad_data_key_budget` (`configuration`) for a bound that admits nothing,
  and `core.crypto.budget_and_alias` (`configuration`) for a budget beside an alias. A value
  longer than `encrypt_max_bytes` raises `validation` `core.crypto.value_over_budget` on `encrypt`
  and `encrypt_sync` before the key is looked up, so no directory read and no KMS call. A stream
  reaching one chunk past `stream_max_chunks` raises the same code at that chunk, after its header
  and earlier chunks were yielded, since a stream's length is unknown up front.
- **Evidence:** `test_data_key_budget.py::test_a_bound_that_admits_nothing_is_refused`;
  `test_keyring_budget.py::test_a_value_longer_than_the_byte_bound_is_refused_before_any_kms_call`
  (both paths), `::test_a_value_longer_than_the_byte_bound_reads_no_key`,
  `::test_a_stream_is_refused_at_the_chunk_past_its_bound`. Breaks on each check failed a test.
- **Class:** `spec-gap`.
- **Proposed row:** none; a stream past its bound shares `value_over_budget`.

## D-968 — `Keyring.budget` is readable, and the evidence records do not carry it

- **Touches:** row 15 (`ASSUMED`): "The keyring exposes its budget"; §5.6: "`Keyring.budget` is
  readable as an input to RFC 0100's evidence. This RFC adds no posture rule"; D-706, which left
  the budget to P2; D-890 (the keyring reports its own records).
- **Built:** `Keyring.budget` returns the budget in force, given or built from the aliases. The
  keyring's `crypto.keyring/*` records are unchanged: putting the budget in them would give a
  requirement something to judge, which is the posture rule this RFC leaves to RFC 0100's
  presets. `DataKeyBudget` holds no key backend and no AEAD, so it reports nothing itself.
- **Evidence:** `test_keyring_budget.py::test_the_aliases_read_back_from_the_budget`;
  `test_crypto_assurance_wiring.py::TestTheFreezeCollectsEvidence::test_a_budgeted_keyring_reads_the_same_over_the_module_and_its_built_deps`
  (the same findings and the same records over `DepsRegistry.from_modules(m)` and
  `DepsRegistry.from_deps(m())` with a budget set).
- **Class:** `spec-gap`: §5.6 says "readable", not where.
- **Proposed row:** fold into row 15: the budget is a property of the keyring, outside its
  evidence records until a preset reads it.

## D-969 — Row 8 stays open; the benchmark records the cost side

- **Touches:** row 8 (`OPEN`): "Settled by the §6 benchmark and an external cryptographic review
  ... Execution does not choose them"; §10.
- **Built:** no number is chosen and no default moves. The steady-load scenarios measured, on one
  developer machine (i7-11700KF, Python 3.14.8, `cryptography` 50.0.2), `2**18` seals spread
  evenly over ten virtual minutes, with a reader in another process opening every 64th value as
  it is written and the first value again each time:

  | Budget | KMS generate | KMS unwrap (reader) | Seal p50 / p95 / p99 |
  | --- | --- | --- | --- |
  | `2**20` uses, no TTL | 1 | 1 | 3.6 / 4.1 / 4.8 µs |
  | `2**20` uses, 5 min TTLs | 2 | 3 | 3.8 / 4.2 / 4.9 µs |
  | `2**16` uses, no TTL | 4 | 4 | 3.7 / 4.0 / 4.7 µs |
  | `2**16` uses, 5 min TTLs | 4 | 5 | 3.8 / 4.2 / 4.8 µs |

  The KMS requests are the local backend's, so they cost microseconds here. A network KMS adds
  its round trip to the seal or open that misses, a few per ten minutes at these rates. The
  hot path, with tuple cache keys: a sync seal of 64 bytes at p50 3.7 µs and an open at 2.7 µs;
  a field batch decrypt of two fields per row at 9.2 ms for 1,000 rows and 97 ms for 10,000.
- **Evidence:** `tests/perf/test_forze_keyring_perf.py::test_keyring_kms_requests_under_steady_load`
  asserts the four request counts; the percentiles are in each benchmark's `extra_info`.
- **Class:** `irreducible`: the numbers need a security target, which no design here sets.
- **Action:** decided: ship the information, not the numbers.

## D-970 — The load scenarios stay out of the perf gate, and the A/B against main ran locally

- **Touches:** §6: "A new `tests/perf/test_forze_keyring_perf.py`, measured with the
  repository's interleaved A/B gate against the merge-base".
- **Built:** the hot path and the batch decrypt carry `perf_gate`. The steady-load scenarios do
  not: each is one round of about a second whose result is a count, which the test asserts, not a
  time to compare. A new file has no baseline at its merge-base, which the CI gate reports as
  head-only, so the A/B was run here: three interleaved rounds of the hot path and the batch
  decrypt over this branch's source and `origin/main`'s, compared by `tests/perf/gate_compare.py`
  (median of per-round minimums): seal +2.0%, open +0.7%, 1,000 rows +0.7%, 10,000 rows +2.1%,
  all under the 15% bar. After the review fixes (D-971 to D-975), which touch the seal path, the
  same run read seal +2.7%, open +0.1%, 1,000 rows +1.8%, 10,000 rows -4.2%.
- **Evidence:** `tests/perf/test_forze_keyring_perf.py`; the comparator's output above.
- **Class:** `spec-gap`: the gate compares files the merge-base has.
- **Proposed row:** none.

## D-971 — A warm readies the next key under a byte bound, so no write fails at the rotation

- **Touches:** §5.3: the byte bound and "`warm()` still does not consume"; D-966; D-721 (a
  pre-pass returns once the sync call after it would hit).
- **Built:** `warm` checked `_fits(active, 0)`, so it passed a key whose bytes were spent. Under a
  byte bound and a key backend that cannot fill inline, the first sync seal after it raised
  `cipher_not_warm`, and the field codec warms once per write without retrying, so one write
  failed at every byte rotation. Now, once the active key has sealed anything under a byte bound,
  `warm` also generates the next key and keeps it on the active key as its spare
  (`_ActiveDataKey.spare`). A sync or async seal the active key cannot fit takes the spare in its
  place, counted as a rotation; a spare past its encrypt TTL is dropped instead. So a write whose
  values together fit one key never fails at the rotation, whichever path wrote it: the write
  gateways' encodes, an update's late seal, a procedure, a search index, an analytics ingest, a
  graph property. The spare is generated in the fill under the same stripe lock as a fill, so
  concurrent warms ask the key backend once, and a purge or revoke during that call attaches
  nothing. Purge, revoke, fork and eviction drop it with its key. With no byte bound, or where a
  sync seal fills inline (a sync KMS and a sync directory), no spare is made and nothing changes.
  Fixed in `f80037fcf`. Raised by a review of the branch.
- **Rejected:** a re-warm on `cipher_not_warm` at each caller, as the search snapshot does. The
  sync seals run inside about ten callers across the core and four backends, an update's late
  seal among them, and the retry would also turn into successes the writes that fail today when
  a use bound or a TTL rotates mid-write, a change to default behaviour. A warm that leaves
  headroom without a second key would need an empty key, one key per write.
- **Cost:** each key is generated a write or more before it is needed. With an encrypt TTL as
  well, a spare filled just after its key expires just after it, so a keyring whose bytes never
  run out generates about twice the keys per TTL period. Under defaults nothing changes.
- **Limits:** a write whose values together pass one key's bytes still meets a cold cache once
  the spare is spent, as a batch past the use bound does (D-966, still for P3). A write whose
  warm and seal are separated by awaits, an update's, can find its spare taken by another task's
  rotation, as it can find a TTL or a purge in between today.
- **Evidence:** `test_keyring_budget.py::test_a_warm_readies_the_next_key_so_no_sync_seal_within_the_byte_bound_fails`
  and `test_field_codec.py::test_writes_cross_byte_rotations_without_failing` (ten writes through
  the codec across four byte rotations), both red before the change;
  `::test_a_warm_with_no_byte_bound_readies_no_second_key`,
  `::test_a_warm_readies_no_second_key_where_a_sync_seal_generates_its_own`,
  `::test_a_spare_past_its_encrypt_ttl_is_not_taken`,
  `::test_a_warm_readies_the_key_its_scope_names_when_a_later_lookup_answered_first`. The review's
  `t5_readback_warm.py` case B: `['ok', 'cipher_not_warm', 'ok']` before, `['ok', 'ok', 'ok']`
  after.
- **Class:** `drift`: §5.3 has a bound retire a key, and this one refused the write.
- **Proposed row:** none; amend §5.3: "under a byte bound, `warm` also readies the next key".

## D-972 — A later seal in the same scope extends its read-back copy

- **Touches:** D-964 ("A present copy is left as it is").
- **Built:** a seal skipped a scope whose copy was already cached, so a second seal in the same
  scope did not extend it: with an encrypt TTL of 100 and a decrypt TTL of 10, a write sealed at
  9 could not be read back at 11, against D-964's "the decrypt TTL from its seal". Each seal now
  writes the copy with the earlier of its own seal plus the decrypt TTL and the cap from the fill.
  A cached copy that already lives longer is kept: an unwrap's copy is the decrypt TTL from the
  unwrap, which asked the key backend, so the cap from the fill does not bind it. The review asked
  for the copy to be written always; keeping the longer one differs only there, where writing it
  would shorten a copy the key backend vouched for and cost an unwrap. Fixed in `dfebc0415`.
  Raised by a review of the branch.
- **Evidence:** `test_keyring_budget.py::test_a_later_seal_in_the_same_scope_reads_back_for_the_decrypt_ttl_from_it`
  (both paths, red before the change), `::test_a_seal_keeps_the_longer_lived_copy_an_unwrap_left`,
  `::test_a_seal_keeps_a_copy_cached_before_any_ttl_was_set`. `t5_readback_warm.py` case A:
  `cipher_not_warm` on both paths before, `ok` after.
- **Class:** `drift`: D-964 states the rule, and the build kept D-715's skip.
- **Proposed row:** none; D-964's §5.1 sentence stands without "a present copy is left as it is".

## D-973 — A TTL alias at or under zero expires a key at once, as it did

- **Touches:** D-960 (a TTL alias at or under zero became one microsecond); row 6; Release A.
- **Built:** under that mapping a key stayed cached until the clock moved, where before the budget
  it expired the moment it was cached: under virtual time `main` generated two keys for two seals,
  unwrapped twice for two opens, and its `warm` raised `cache_purged`; the branch made one key, no
  unwrap, and warmed. The budget the alias builds now holds `timedelta(0)` on both paths, so
  `_is_expired`'s `>=` expires each key at once again. A `DataKeyBudget` given a zero TTL is still
  refused: only the alias path builds one, through a context flag that `__attrs_post_init__`
  reads, set and reset around that one construction (a pre-commit hook bans
  `object.__setattr__` in `src`). A positive TTL under one microsecond still becomes one
  microsecond, the shortest a `timedelta` holds, so `1e-7` keeps a key until the clock moves a
  microsecond where it used to keep it a tenth of one. `dek_ttl_seconds` reads `0.0` for any alias
  at or under zero. Fixed in `5f56f244d`; the refusal of a negative TTL under the flag, which
  nothing reaches, dropped in `58330e64b`. Raised by a review of the branch.
- **Evidence:** `test_keyring_budget.py::test_a_ttl_alias_at_or_under_zero_expires_a_key_at_once`
  (0, -1, -1e30 and -inf, under virtual time with no clock move, red before the change),
  `::test_only_the_alias_builds_a_zero_ttl`,
  `::test_a_positive_ttl_alias_under_a_microsecond_keeps_a_key_until_the_clock_moves`. The review's
  `t2_ttl0.py`: `main` and the branch now both print `(2, 2, 'core.crypto.cache_purged')`.
- **Class:** `drift`: D-960 kept every value accepted but changed what zero did.
- **Proposed row:** amend D-960's proposed row 6: a TTL alias at or under zero expires a key at
  once; one under a microsecond becomes a microsecond.

## D-974 — The sync fill reuses a cached key only once the scope's lookup expired

- **Touches:** D-965; Release A (no default changes); row 1 (`LOCKED`, scoping) as a check only.
- **Built:** D-965's fix let the inline fill take any cached key the seal fit. Under defaults that
  changed the key backend's calls: with a local backend, a static directory, `enc_cache_max=1` and
  two tenants alternating, five sync seals made one key where `main` made five. The reused key
  was looked up under the caller's own fresh directory answer, by key id, version and suite, the
  encrypt cache's key on `main` too: `main`'s async seals and its sync hits already share an active
  key across the scopes one key-encryption key serves (checked with a script on both trees), and
  each scope seeds its own decrypt copy. So no scope reached a key another scope's directory answer
  named; there is no scoping regression. The fill now reuses a cached key only when the scope's
  lookup was remembered and its TTL dropped it, the case a decrypt TTL shorter than the encrypt
  TTL creates and D-965 was about. A first seal, an evicted lookup and a repointed key generate a
  key as on `main`. Fixed in `26563c2e8`. Raised by a review of the branch.
- **Evidence:** `test_keyring_budget.py::test_a_sync_seal_whose_lookup_was_evicted_generates_a_key_as_it_always_did`
  (five keys, red before the change), `::test_a_sync_seal_whose_key_was_repointed_generates_one_for_the_new_key`,
  and D-965's `[sync]` cases, unchanged. Two two-scope tests now warm the second scope first, since
  its first sync seal generates a key again. The review's `t1_defaults.py`: `sync_lru_evict`
  `((1, 0, 0, 4), 1)` before, `((5, 0, 0, 0), 5)` after, as on `main`.
- **Class:** `drift`: Release A keeps every default, and D-965's fix moved one.
- **Proposed row:** none; D-965's built line narrows to the lapsed lookup.

## D-975 — The aliases can be set after construction again, and the module's reads its default

- **Touches:** D-961; row 6 (`ASSUMED`): the aliases remain; Release A.
- **Built:** D-961 made `Keyring.max_dek_messages` and `dek_ttl_seconds` read-only properties, so
  `ring.max_dek_messages = 5` and `ring.dek_ttl_seconds = 30.0`, which worked on `main`, raised
  `AttributeError`. Each now has a setter that rebuilds the budget through the alias mapping,
  keeping the other alias. On a keyring given a budget it refuses with `configuration`
  `core.crypto.budget_and_alias`, as construction does; no keyring had a budget on `main`.
  `CryptoDepsModule.max_dek_messages` is `int = 2**20` again. An explicit `2**20` cannot be told
  from unset, so only another value beside `budget` is refused, and the default is not forwarded
  to the keyring: `CryptoDepsModule(budget=b, max_dek_messages=2**20)` builds. Fixed in
  `8018cd5ff`. Raised by a review of the branch.
- **Evidence:** `test_keyring_budget.py::test_the_aliases_set_after_construction_rebuild_the_budget`,
  `::test_an_alias_set_on_a_keyring_given_a_budget_is_refused` and
  `test_crypto_module.py::test_the_use_alias_reads_its_default_and_only_another_value_conflicts_with_a_budget`,
  all red before the change. The review's `t8_setattr.py`: `AttributeError` for both before,
  `('set', 5)` and `('set', 30.0)` after, as on `main`.
- **Class:** `drift`: row 6 keeps the aliases, and they stopped being settable.
- **Proposed row:** fold into row 6: a module alias at its default stands beside a budget.

## D-976 — A warm seeds no read-back copy of a key it found cached

- **Touches:** D-964 ("the decrypt TTL from its seal"); D-972; §5.3.
- **Built:** a warm seals nothing, but it seeded the decrypt cache from the cached key, on a plain
  hit and when it readied a spare (D-971). With a decrypt TTL of 10 and no encrypt TTL, a write
  sealed at 0 still read back at 15 after a warm at 9, since D-972 lets a seed extend a shorter
  copy, and after a warm at 11, which seeded a new copy once the old one lapsed. The second case
  dates from the first build: a decrypt TTL shorter than the encrypt TTL leaves the key cached
  after its copy lapses. With one TTL on both paths, as `main` and the aliases have it, the cap
  from the fill stops both, and `main`'s seed skipped a present copy, so this is not `main`'s
  behaviour. Only a consuming call seeds a cached key now. Each seal seeds on its own: the async
  seal through the fill, and the sync seal on its hit and in its inline fill. A warm that fills a
  fresh key still seeds it, as on `main`: nothing was sealed under it, so that copy ends before
  any later seal's. Fixed in `37524487c`. Raised by a review of the PR.
- **Evidence:** `test_keyring_budget.py::test_a_warm_seals_nothing_and_extends_no_read_back_copy`
  (both paths, red before the change), `::test_a_warm_that_readies_a_spare_extends_no_read_back_copy`
  (red under a break that restores the spare path's seed). A script under virtual time, a seal at
  0 and a read at 15: `ok` after a warm at 9 or 11 before the change, for a decrypt TTL of 10
  alone, beside an encrypt TTL of 100, and beside a byte bound, on both paths;
  `cipher_not_warm` in all twelve after. The first build gave `cipher_not_warm` for the warm at 9
  and `ok` for the warm at 11. `main` under `dek_ttl_seconds=10`, warm at 9, read at 10.5:
  `cipher_not_warm`, as on the branch.
- **Class:** `drift`: D-964 and D-972 measure a copy from its seal, and a warm renewed it.
- **Proposed row:** none; D-964's rule stands, with "a seal" meaning a call that seals.

## D-977 — A budget's counts are ints and its TTLs timedeltas; the use alias maps any number

- **Touches:** §5.3: "Values are validated in `__attrs_post_init__`: integers positive, TTLs above
  zero"; D-960; row 6 (`ASSUMED`): the aliases remain; Release A.
- **Built:** `DataKeyBudget` checked only that a count was at least one, so it took any number. A
  float bounded at its ceiling: `stream_max_chunks=1.5` sealed two chunks, and
  `encrypt_max_uses=1.5` gave three keys for six seals, as 2 does. NaN passed the check and
  bounded nothing as a chunk bound, while as a use or byte bound it gave every seal a fresh key
  and the sync seal `cache_purged`. `True` counted as 1. A TTL that was not a `timedelta` raised a
  bare `TypeError` from the comparison. Now `encrypt_max_uses`, `encrypt_max_bytes` and
  `stream_max_chunks` refuse anything but an `int`, `bool` included, and both TTLs anything but
  a `timedelta`, with `configuration` `core.crypto.bad_data_key_budget`.
  `max_dek_messages` passed `max(value, 1)` into the budget, and `main` took any number there
  (`uses < max_dek_messages`), so the alias now maps a number to the whole bound it enforced. For
  a whole count of uses, `uses < x` holds exactly when `uses < ceil(x)`. NaN never compared true,
  so it maps to one seal per key (`max(nan, 1)` is NaN, so the old mapping passed it through).
  Under one stays one, as D-960 has it. Infinity, and any value at or past `sys.maxsize`, maps
  to `sys.maxsize`: no count reaches it, and it keeps the bound a machine-sized int. The setter
  and `CryptoDepsModule.max_dek_messages` go through the same mapping. The alias reads back as
  that int (`2` for `1.5`, `sys.maxsize` for infinity), where `main` read back what was set; for
  a value under one the branch already read back `1`. On `main` the sync seal under NaN raised
  `cache_purged`, as under 0 and -3, and the branch seals there one value per key, as D-960
  already does under one. Fixed in `1ba313e3d`. Raised by a review of the PR.
- **Evidence:** `test_data_key_budget.py::test_a_bound_of_the_wrong_type_is_refused` (16 cases:
  floats, NaN, infinity, `True`, `None` and a string for the counts; a float, an int and a string
  for the TTLs; red before the change), `test_keyring_budget.py::test_a_use_alias_of_any_number_keeps_the_keys_it_took`
  (1.5, 2.0, 2.5, NaN, infinity, 1e300, 0, -3, -infinity and `True`, set at construction and
  through the setter, on both paths: the keys six seals take, pinned from `main`, and the int the
  alias reads back; the reads back of the non-integers were red before the change, and the key
  counts already matched),
  `test_crypto_module.py::test_a_use_alias_of_any_number_builds_the_keyring_it_did`. A script over
  six seals counted the keys generated: `main` 3, 3, 6, 1, 6 and 6 for 1.5, 2.0, NaN, infinity, 0
  and -3 through the keyring, the setter and the module, async; the branch the same after the
  change on both paths.
- **Class:** `drift`: §5.3 validates integers, and the budget took any number.
- **Proposed row:** fold into D-960's proposed row 6: a use alias maps any number to the ceiling
  of it, NaN and anything under one to one, infinity to `sys.maxsize`.

## Close-out: `LOCKED` rows

- **Row 1, honored.** P2 changes no scope rule: the budget bounds lifetimes and counts, and every
  key-id check runs as #1108 left it. A spare hangs on the encrypt-cache entry of its key and is
  dropped with it (D-971); the sync fill reuses only a key the caller's own directory answer names
  (D-974). The scope battery passes unchanged:
  `test_keyring_scope.py`, `test_decrypt_scope_census.py`.
- **Release A, honored.** Every default is today's (`test_data_key_budget.py::test_the_defaults_are_the_keyring_s_own`,
  `test_keyring_budget.py::test_a_keyring_with_no_budget_keeps_today_s_bounds`), and so are the key
  backend's calls under defaults (D-974). The new refusals need a new argument: a `DataKeyBudget`,
  or one beside an alias that is not at its default. The aliases refuse nothing they took, do what
  they did (D-960, D-973, D-977), and can be set after construction (D-975). No stored shape changes.

---
