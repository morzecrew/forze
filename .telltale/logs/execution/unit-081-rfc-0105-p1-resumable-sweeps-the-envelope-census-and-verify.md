# Unit 81 · RFC 0105 P1 — resumable sweeps, the envelope census and verify (#1136)

Branch `feature/rfc0105-p1`, after #1125 (Unit 80) and #1122. This is §12's P1:

- the resumable sweep options (`after`, `after_key`, `on_batch`);
- outcome accounting and item isolation (`contended`, `unreadable_items`, `superseded`, `last`);
- the read-back (`read_back`);
- the envelope census (`observe_envelopes`, hooked into the field codec, the storage adapter, the
  series codec and the sealed SQLite gateway);
- a library verify (`verify_documents`, `verify_objects`);
- the §6 tests that need no kit, on the mock and directory planes, with Postgres, Mongo and S3
  legs of the shared battery.

Nothing from P2 or P3 is built: no kit, durable driver, migration record, inventory evidence,
runbook, reader generation or rollback floor. Release A holds. No envelope byte changes, every new
option defaults to today's behaviour, and no new check runs unless a caller binds a census or
calls verify. Of the `LOCKED` rows P1 can touch, row 2 is honoured; rows 1, 3 and 4 are not
reached.

**Drift count: 2.** There are eighteen entries, D-1100 to D-1117: eleven `spec-gap`, five
`discovery` and two `drift`. Both drifts are defects of this branch, raised in review of #1136 and
fixed (D-1116, D-1117). No entry departs from a `LOCKED` row. Two needed a reviewer's eye, and the
maintainer decided both on 2026-12-07 (D-1112, D-1113):

- D-1101: past its retry budget a conflicting item counts as `contended` only when the sweep
  isolates; otherwise it stops the pass, as today. §5.4 and row 6 disagree at the defaults.
- D-1110: §3 says sealed SQLite documents can be rewritten through `reencrypt_documents`. They
  cannot: an unchanged update writes nothing there. Verify reports it; nothing was changed in
  SQLite.

There were twenty-four deliberate breaks of the new checks, one at a time, each restored before
the next. Twenty-three failed a unit test. The twenty-fourth, letting the read-back's write merge
onto a newer revision, passed every unit test: the mock keeps no revision history, so every
update there is strict and `merge` changes nothing. A Mongo test with history, added for it,
fails on that break (D-1102).

## D-1100 — `on_batch` hands a script each batch's report

- **Touches:**
  - row 6 (`ASSUMED`): the options the sweeps gain, which do not include a way to see the
    checkpoint while a pass runs;
  - §5.4, checkpoint: "The checkpoint is a plain id or key";
  - §12, P1: "usable from scripts at once".
- **Built:**
  - `reencrypt_documents` and `reencrypt_objects` take keyword-only `on_batch`, awaited with the
    run's `ReencryptReport` so far after each batch (`maintenance.py:758`, `maintenance.py:877`).
    Its `last` is the checkpoint to pass back as `after` or `after_key`.
  - A document batch is one `find_stream` chunk, or the rows of an isolated batch. An object batch
    is `page_size` keys of the sorted listing (`maintenance.py:859`).
  - The Postgres and Mongo gateways clamp a stream's `chunk_size` to at least 10, so a smaller
    `chunk_size` there gives batches of 10. The shared battery uses 10 for that reason.
- **Evidence:**
  - `test_migration_sweeps.py::TestResuming::test_a_pass_killed_after_each_batch_resumes_to_the_end`
    kills a pass in `on_batch` after every batch and resumes from the stored `last`. Three batches
    take three runs and a fourth finds nothing; every row ends resealed.
  - `::test_a_pass_killed_between_its_writes_and_their_checkpoint_redoes_that_batch` and
    `::test_an_object_pass_resumes_past_its_last_key`.
  - `check_a_failed_write_stops_the_pass_and_it_resumes` runs on mock, Postgres and Mongo: a write
    failing in the second batch stops the pass after one checkpoint, and the resumed run completes
    the count exactly.
- **Class:** `spec-gap`: P1 must be usable from scripts, and the durable driver that stores
  checkpoints is P2. Without a hook a script sees `last` only when a pass finishes, which is the
  one time it is not needed.
- **Proposed row:** "The sweeps take keyword-only `on_batch`, awaited with the run's report after
  each batch. A script stores its `last`; P2's driver stores it in the migration record."

## D-1101 — A conflict past its budget counts as `contended` only when the sweep isolates

- **Touches:**
  - row 6 (`ASSUMED`): the options come "with today's defaults";
  - §5.4, contention: "Past that, it counts as `contended`, never as rewritten";
  - the existing behaviour: a document conflict stops the pass; an object replaced twice stops it
    after one retry.
- **Built:** `_rewrite_document` (`maintenance.py:428`) and `_rewrite_object`
  (`maintenance.py:594`) retry a conflict up to `max_conflict_retries`, re-reading the item each
  time (defaults 0 and 1, as today). Past the budget they return `contended` when
  `isolate_unreadable` is set, and raise otherwise. A re-read that finds the item deleted counts it
  skipped; one that finds it unreadable lists it under isolation.
- **Evidence:**
  - `test_migration_sweeps.py::TestContention::test_a_row_still_racing_past_the_budget_is_contended_never_rewritten`:
    three attempts, one `contended`, the app's last write kept; the same race without isolation
    raises `revision_mismatch`.
  - `::test_an_object_replaced_twice_mid_rewrite_is_contended` and
    `::test_a_racing_write_survives_and_its_row_ends_sealed`.
  - `TestWhatAConflictReReadFinds`, three cases.
- **Class:** `spec-gap`: at the default settings the two statements cannot both hold. Counting
  `contended` by default would turn today's failing pass into a passing one.
- **Proposed row:** "Past `max_conflict_retries` an item counts as `contended` when
  `isolate_unreadable` is set; otherwise the conflict stops the pass, as before. The kit always
  isolates."

## D-1102 — The read-back is opt-in, per item, and compares the values the update named

- **Touches:**
  - row 10 (`ASSUMED`): "Each batch is read back and compared against an in-memory digest of the
    written encrypted fields";
  - row 6 (`ASSUMED`), which lists no read-back option;
  - §5.4, read-back, which places it in "the driver".
- **Built:**
  - Keyword-only `read_back=False` on both sweeps. With it on, `_rewrite_document` writes with
    `update(…, merge=False)` (`maintenance.py:451`). On a spec with revision history a stale
    revision otherwise merges, and the merge seals the newer revision's value for the fields the
    update names. The comparison would report that value as a change. Refused instead, the item
    is read again and retried under D-1101.
  - It then gets the item again (`skip_cache=True`). A missing item, or a revision other than the
    one written, counts as `superseded`. Otherwise it compares the fields the update DTO set, as
    stored and as read before the rewrite. A difference raises `core.crypto.readback_mismatch`
    (`READBACK_MISMATCH_CODE`) naming the item in its details, and the pass stops at its last
    checkpoint.
  - The comparison is direct, not a digest: both values are already in memory for one item, and
    nothing is kept past it.
- **Evidence:** `test_migration_sweeps.py::TestReadBack`, five cases:
  - a healthy pass reads every row back unchanged;
  - a write path that changes one value stops the pass with `readback_mismatch` naming that row,
    after the previous batch's checkpoint only;
  - a write landing between the rewrite and the read-back counts as `superseded`;
  - plus `::test_a_row_deleted_before_its_read_back_is_superseded`.
  - `test_mongo_crypto_migration.py::test_a_read_back_write_is_never_merged_onto_a_newer_revision`
    races the sealed field on a Mongo spec with history. The row is read again, rewritten and
    resealed, holding the app's value. With the write merged, the pass stops with a false
    `readback_mismatch`. The mock keeps no history, so only a backend with history shows this.
- **Class:** `spec-gap`: P1 lists the read-back in core, but row 6 gives core no option for it,
  and on by default it would add one read per item to every existing sweep.
- **Proposed row:** "The read-back is the core sweeps' keyword-only `read_back=False`. Per item,
  it compares the values the update DTO set, as stored and as read; the write it checks is never
  merged onto a newer revision. The kit turns it on."

## D-1103 — An object read-back has no written ETag to compare

- **Touches:** row 10 (`ASSUMED`): "only while the item's revision or ETag is still the one the
  sweep wrote. A newer one counts as `superseded`".
- **Built:** `overwrite_stream` returns a `StoredObject` with no ETag, so the sweep cannot tell its
  own write from a replace that lands after it. `_rewrite_object` compares the head (content type,
  metadata, tags) taken before the rewrite with one taken after (`maintenance.py:649`). Any
  difference stops the pass with `readback_mismatch`. Only a deletion counts as `superseded`.
- **Evidence:** `test_migration_sweeps.py::TestReadBack::test_an_object_whose_head_changes_stops_the_pass`
  and `::test_an_object_deleted_before_the_read_back_is_superseded`.
- **Class:** `discovery`: the storage port's return shape decides this, and the RFC assumes an
  ETag it does not carry.
- **Proposed row:** "An object read-back compares the head before and after the rewrite. With no
  ETag from the overwrite, any difference stops the pass and only a deletion counts as
  `superseded`, until the storage command port returns the written ETag."

## D-1104 — What counts as a data error, and a cloud backend's missing key stops the pass

- **Touches:**
  - §5.4, isolating unreadable items: data errors include "a KMS `not_found` for the named key";
  - row 2 (`LOCKED`): "Infrastructure errors stop the pass and count as nothing".
- **Built:** `_is_data_error` (`maintenance.py:224`) accepts a `validation` error whose code starts
  `core.crypto.`, which covers the envelope parse errors, `unknown_suite`, `policy_denied`,
  `aead_auth_failed` and `key_id_unauthorized`, plus `core.crypto.master_key_unknown` (the local
  backends' unknown key) and `sqlite_row_unreadable`. Every other kind stops the pass.
  - The AWS and GCP adapters report a missing key as `configuration`, with no code of its own
    (`forze_kms/aws/kernel/client/errors.py:124`, `forze_kms/gcp/kernel/client/errors.py:109`). A
    disabled key and a misconfigured client look the same, so treating it as data would list every
    item of a misconfigured pass as unreadable. It stops the pass instead.
- **Evidence:**
  - `check_a_sweep_lists_each_unreadable_row_and_goes_on`, on mock, Postgres and Mongo: a tampered
    tag, a relabelled suite and a stranger's key id are each listed with their own code, and the
    good rows are rewritten.
  - `test_migration_sweeps.py::TestResuming::test_a_kms_outage_stops_the_pass_and_lists_nothing`
    locks the key backend mid-pass (`core.crypto.locked`): nothing is listed and no checkpoint is
    stored. The pass completes once the keys are unlocked.
  - `check_a_failed_read_stops_the_pass_and_counts_nothing` and the two service-failure cases in
    `TestWhatAnItemReReadFinds`.
- **Class:** `discovery`: what the cloud adapters raise for a missing key was settled by an
  earlier fix for crash-looping consumers, and the RFC's list assumes a code they do not emit.
- **Proposed row:** "A data error is a `validation` error under `core.crypto.`, a local backend's
  `master_key_unknown`, or `sqlite_row_unreadable`. A cloud backend's missing key stops the pass
  until its adapter reports it with a code of its own."

## D-1105 — Every unreadable item is listed, and `unreadable` is their number

- **Touches:**
  - row 2 (`LOCKED`): "Each is listed by id and error code";
  - §5.4's report sketch: `unreadable_items` "capped, count stays exact", and `unreadable` as a
    field;
  - row 6 (`ASSUMED`): `ReencryptReport` gains `unreadable`.
- **Built:** `unreadable_items` holds every item met, in order, as `UnreadableItem(id, code)`.
  `unreadable` is a property, its length (`maintenance.py:105`), so the two cannot disagree.
- **Evidence:** the battery's `check_a_sweep_lists_each_unreadable_row_and_goes_on` compares the
  whole list, ids and codes. `VerifyReport.unreadable_items` is the same list.
- **Class:** `spec-gap`: a cap drops ids, and row 2 is `LOCKED` on listing each one. Honouring row
  2, the list is not capped.
- **Proposed row:** "`unreadable_items` lists every item and `unreadable` is its length. Bounding
  the list waits for P2's migration record, which can page it."

## D-1106 — The census counts where each decoder opens a value; per row on two paths

- **Touches:**
  - row 11 (`ASSUMED`): "hooks batch pre-passes … It costs one context-variable read per batch
    when unbound";
  - §5.7, the census's hook points.
- **Built:**
  - The field codec counts in `prepare_decrypt` once per batch when its key backend is async
    (`codec.py:350`). A backend with a sync surface, the mock and local ones, decodes each row in
    `_sync_fill_for`, after the gateway's pre-pass. It counts there, per row, instead
    (`codec.py:574`). Counting in both would double count.
  - While a census is bound, `freeze_for_decrypt` returns `None` for such a codec
    (`codec.py:507`), so a batch of 64 or more rows decodes inline, where it is counted, rather
    than in the thread offload, which is not context-bound.
  - The storage adapter counts each object at its magic dispatch, whole or ranged
    (`adapter.py:950`, `adapter.py:1012`). The series codec counts each row it opens
    (`series/codec.py:102`), since there is no batch pre-pass there. The sealed SQLite gateway
    counts each row in `_open` (`documents.py:197`).
  - A reader marks its surface as hooked, and its key backend's evidence sets `synthetic`
    (`census.py:127`).
  - Unbound, every hook costs one `ContextVar.get`: per batch on the async field path, per row on
    the sync field and series paths, per object on storage.
- **Evidence:**
  - `test_envelope_census.py`: the async pre-pass counts each batch once; the sync path counts
    each row once; a bound census keeps the sync decode inline; storage counts whole and streamed
    objects and plaintext; a series sweep and a sealed SQLite read count every row.
  - Before and after against `main`, three interleaved rounds, median of minimums, census unbound:
    - `test_keyring_field_batch_decrypt[1000]` 9.241 → 9.030 ms, `[10000]` 95.03 → 93.23 ms;
    - `test_inline_batch_decrypt_stall[1024]` 17.32 → 17.07 ms, `[64]` 1.080 → 1.062 ms;
    - `test_frozen_snapshot_decode_cost[1024]` 15.30 → 15.00 ms;
    - `test_codec_pydantic_trusted_decode_benchmark[complex]` 4.932 → 4.986 ms;
    - a sealed series range over 2,000 rows 15.55 → 15.61 ms, and a 4 KiB directory download
      0.0946 → 0.0933 ms, by a scratch timer, since no benchmark covers either.

    Every difference is within ±2.5%, inside run-to-run noise. The unbound cost is not
    measurable.
- **Class:** `discovery`: the sync pre-pass and the thread offload split one batch's decode
  across three places, which the RFC's single hook per batch does not see.
- **Proposed row:** "The census counts where each decoder opens a value: the async field pre-pass
  per batch, the sync field decode and the series codec per row, storage per object, sealed SQLite
  per row. A bound census keeps a sync decode inline. Unbound, each hook costs one context-variable
  read."

## D-1107 — The census keys an envelope by suite, key id and key version, with no namespace

- **Touches:** §5.7: "a suite id with key namespace, key id and version"; RFC 0104 row 31.
- **Built:** `CensusEntry(surface, suite, key_id, key_version)` (`census.py:48`). A label outside
  the v1 table counts with `suite=None`, which no target names. A header that does not parse is not
  counted; the read fails on it anyway.
- **Evidence:** `test_envelope_census.py::TestTheScope::test_a_value_whose_header_does_not_parse_is_not_counted`
  and every census assertion, which compare whole entries.
- **Class:** `spec-gap`: a v1 header carries no key namespace, and RFC 0104 row 31 adds
  `key_namespace` to `ParsedEnvelope` only with v2.
- **Proposed row:** "The census keys an envelope by suite, key id and key version. The key
  namespace joins when a v2 header carries one."

## D-1108 — Verify names suites and a key, runs once, and has no contended check

- **Touches:**
  - row 5 (`ASSUMED`): "a verify before execute is the survey";
  - row 12 (`ASSUMED`): the conjunction, "no contended item", "Each run emits `CryptoEvidence`";
  - §5.7: verify "walks every rewrite surface with the sweeps' isolation and checkpointing".
- **Built:**
  - `verify_documents(query, *, suites, key, filters=None, chunk_size=500)` and
    `verify_objects(query, *, suites, key, prefix=None, page_size=100)` (`maintenance.py:885`,
    `maintenance.py:991`).
  - `suites` is a collection: one AEAD seals whole values and streams under two suite ids, and a
    storage surface holds both. `key` is a `KeyRef`; with a version set, envelopes must carry it.
  - A verify isolates like a sweep but takes no checkpoint. It is one read-only pass, and rerun
    from the start.
  - It writes nothing, so it has no conflicts and no `contended` count.
  - Plaintext always fails: no legacy declaration exists yet (RFC 0103).
  - `VerifyReport.failures` names the checks that fail; `passed` is its emptiness. `synthetic`
    comes from the census. No `CryptoEvidence` is emitted; §12 places the inventory evidence in P2.
- **Evidence:** `test_migration_verify.py`:
  - `TestEachCheckAlone`: a migrated store passes; each of one unreadable row, one plaintext value,
    one old-key value, another suite, another key version, one unread row and a surface with no
    census hook fails alone, with that check named;
  - rows inserted and deleted during the pass count in `new` and `gone` and do not fail it;
  - `TestRetirement`: with the old key dropped, a migrated store passes and one old value fails
    with `key_id_unauthorized`. A backup restored elsewhere fails without the old key, passes
    against it with it, and a post-cutover backup passes with the new key alone;
  - a verify on a real key backend is not synthetic.
- **Class:** `spec-gap`: the RFC gives verify's conjunction but not its call shape, and a
  checkpointed verify needs P2's record to hold the census between runs.
- **Proposed row:** "Verify is `verify_documents` and `verify_objects`, naming a collection of
  suites and a `KeyRef`. In P1 it is one read-only pass, not resumable, and its report names the
  failing checks. The inventory evidence is P2."

## D-1109 — No series verify; its sweep runs under the census

- **Touches:**
  - §5.7: verify walks "every rewrite surface", which §5.2 says includes sealed series;
  - row 6 (`ASSUMED`): "No port changes".
- **Built:** nothing new for series beyond the census hook (D-1106). `SeriesAdminPort` has only
  `compact` and `reencrypt`, and the query port reads buckets, not rows, so walking every row needs
  a port change. `reencrypt` run inside `observe_envelopes()` counts every row it opens, the
  quarantine included. The docs show this.
- **Evidence:** `test_envelope_census.py::test_a_series_sweep_counts_every_row_it_opens`. The
  census then holds what the rows were before the pass; a second pass shows them after.
- **Class:** `spec-gap`: the RFC classes series as a rewrite surface but names no read path that
  verify could walk without a port change.
- **Proposed row:** "A series verify waits for a read-all-rows path on the series admin port.
  Until then an operator runs `reencrypt` twice under `observe_envelopes()` and reads the second
  census."

## D-1110 — A sweep over sealed SQLite documents re-seals nothing

- **Touches:**
  - §3: sealed SQLite documents "can still be rewritten through `reencrypt_documents`, since every
    write seals the whole row";
  - §5.2's surface table: sealed SQLite documents, "rewrite";
  - row 9 (`ASSUMED`), on isolating a SQLite row.
- **Built:** nothing in SQLite. The gateway skips a write whose diff is empty
  (`forze_sqlite/adapters/documents.py:747`). The sweep's update repeats each value, so every row is
  counted rewritten and stays under its old key. The SQLite page already says there is no
  re-encryption for documents yet. Making an unchanged update write there would make every reload
  rewrite every row, which the unchanged-instant battery exists to prevent.
  - Verify sees it: the census counts each row's envelope under the key it is really under. The
    encryption page says the sweep does not re-seal SQLite rows.
  - Row 9 is built as written: an unreadable row stops the spec's sweep with one item and no id
    (`maintenance.py:400`), and fails its verify.
- **Evidence:**
  - `test_migration_verify.py::test_a_sealed_sqlite_spec_holding_one_row_under_the_old_key_fails`:
    one row resealed by a real change leaves one off-target row; a sweep leaves it off target; a
    real change to it makes verify pass.
  - `test_migration_sweeps.py::test_a_sealed_sqlite_spec_with_a_damaged_row_stops_with_one_unnamed_item`.
- **Class:** `spec-gap`: the claim is about code that existed, and reading `_patch` settles it.
- **Proposed row:** "Sealed SQLite documents are a 'no path' surface until RFC 0092 P2's
  `reencrypt`. A `reencrypt_documents` count there is updates issued, not rows resealed, and verify
  reports them off target."

## D-1111 — The mock's projection opened every sealed field

- **Touches:** §5.4, isolation: the listing uses "`project_stream(fields=["id"])`, which opens no
  sealed field".
- **Built:** the mock document adapter decrypted the whole row for any projection, so an ids-only
  listing failed on the first row that did not open, unlike the real gateways. It now opens sealed
  fields only when the projection names one (`forze_mock/adapters/document.py:772`). The changelog
  records it under Fixed.
- **Evidence:** the battery's isolation and verify checks pass on the mock leg only with the fix,
  and fail on its revert (see the breaks above).
- **Class:** `discovery`: a fidelity gap between the mock and the gateways, found by running the
  battery on both.
- **Proposed row:** none; a fix to the mock.

## Close-out: `LOCKED` rows

- **Row 1, not reached.** No compromise mode, rewrap or target refusal is built.
- **Row 2, honoured.**
  - Every unreadable item is listed with its id and error code, uncapped (D-1105). The one item
    with no id is a sealed SQLite spec's, which row 9 allows (D-1110).
  - A verify fails on any unreadable item, any plaintext value and any envelope off target
    (D-1108). Plaintext always fails, as no declaration of legacy plaintext exists yet.
  - Infrastructure, timeout and throttling errors, a locked key backend and a cloud backend's
    missing key stop the pass and count as nothing (D-1104).
- **Row 3, not reached.** No reader generation or issue-suite gate.
- **Row 4, not reached.** No key destruction path, and nothing calls one.

**Rows followed as written:** 9 (isolation by re-reading one item at a time, and SQLite's single
id-less item).

**`OPEN` rows:** 14 is unchanged, as `to_update` stays the app's, per spec. 18, 20 and 21 are not
reached: they govern the kit's driver, cutover and retention.

**Moved to a later phase:** the inventory evidence (row 12, P2), the checkpoint store (row 16, P2),
a bounded `unreadable_items` (D-1105, P2), series verify (D-1109, a port change).

## D-1112 — Decision on D-1110: an update that writes nothing counts as `unchanged`

- **Touches:**
  - D-1110 and its proposed row;
  - §5.2's surface table: sealed SQLite documents, "rewrite";
  - row 6 (`ASSUMED`): the fields `ReencryptReport` gains.
- **Decision:** the maintainer, 2026-12-07. The document sweep counts an update that comes back
  at the revision it read as `unchanged`, never `rewritten`, on every backend. SQLite gets no
  special case, and it stays a "no path" surface until RFC 0092 P2.
- **Built:**
  - `ReencryptReport.unchanged`, defaulted to 0 (`maintenance.py:98`). `_rewrite_document`
    keeps the update's result on both write paths and returns `unchanged` when its revision is
    the one read (`maintenance.py:491`), before any read-back. Object sweeps always write, so
    they never count it.
  - A sealed SQLite spec now reports N unchanged and 0 rewritten. Postgres, Mongo and the mock
    report 0 unchanged on a real rewrite, as before.
  - The encryption page says the sweep reports such SQLite rows as `unchanged`. The changelog
    entry names the field.
  - One test fake returned `None` from `update`; it now returns a copy one revision on, as the
    port does.
- **Evidence:**
  - `test_migration_verify.py::test_a_sealed_sqlite_spec_holding_one_row_under_the_old_key_fails`
    asserts `(unchanged, rewritten) == (2, 0)` for its sweep over two SQLite rows.
  - The battery asserts `unchanged == 0` on a real rewrite in
    `check_a_sweep_lists_each_unreadable_row_and_goes_on`, `check_a_failed_write_stops_the_pass_and_it_resumes`
    and `check_a_failed_read_stops_the_pass_and_counts_nothing`, on mock, Postgres and Mongo.
  - Breaking the check to count every write as `rewritten` failed the SQLite test.
- **Class:** `spec-gap`: the decision settles D-1110's gap.
- **Proposed row:** "Sealed SQLite documents are a 'no path' surface until RFC 0092 P2's
  `reencrypt`. A sweep counts an update that leaves the revision unchanged as `unchanged`, never
  `rewritten`, on every backend; verify reports such rows off target."

## D-1113 — Decision on D-1101: the option is `isolate`

- **Touches:** D-1101 and its proposed row; row 6 (`ASSUMED`), which names
  `isolate_unreadable`.
- **Decision:** the maintainer, 2026-12-07. The option is renamed `isolate`, with no alias, as it
  was never released. It governs both kinds of set-aside item, and its behaviour is as D-1101
  built it.
- **Built:** `reencrypt_documents(isolate=…)` and `reencrypt_objects(isolate=…)`
  (`maintenance.py:688`, `maintenance.py:794`). Each docstring says the option covers an item that
  does not open (`unreadable_items`) and one still conflicting past `max_conflict_retries`
  (`contended`), and that without it either stops the pass. The tests, the encryption page and
  the changelog use the new name. The consumer skill reference never named it.
- **Evidence:** `test_migration_sweeps.py::TestContention::test_a_row_still_racing_past_the_budget_is_contended_never_rewritten`
  and the battery's isolation checks pass under the new name. Breaking the contended branch to
  raise whatever `isolate` says failed that test.
- **Class:** `spec-gap`: the decision settles D-1101's gap.
- **Proposed row:** "Past `max_conflict_retries` an item counts as `contended` when `isolate` is
  set; otherwise the conflict stops the pass, as before. `isolate` also sets aside items that do
  not open. The kit always isolates."

## D-1114 — The mock resealed a field without a new revision when its codecs named the field

- **Touches:** D-1112: the rule that a revision left unchanged means nothing was written.
- **Built:** the mock's update reads its sealed fields off the spec's `encryption` only
  (`_document_command.py:1019`). An adapter wired with encrypting codecs and no spec encryption
  re-encrypted the field when it stored the row, but kept the revision, since its diff was empty.
  Under D-1112 that row counted `unchanged` though it was resealed. The gateways read the sealed
  fields off the patch codec (`gateway_mixins.py`, `_sealed_fields`). The mock now reads both, so
  such an update bumps the revision, as on the gateways. The changelog records it under Fixed.
- **Evidence:** `test_document_encryption_update.py::test_reencrypt_through_mock` wires codecs
  only. It reported `unchanged=1` under D-1112 alone, and reports `rewritten=1` with the fix.
- **Class:** `discovery`: a fidelity gap between the mock and the gateways, shown by D-1112's
  rule.
- **Proposed row:** none; a fix to the mock.

## D-1115 — A sealed SQLite read counts the rows it returns, not the rows it opens

- **Touches:**
  - §5.7: the census hooks "the sealed SQLite gateway's `_open`, which opens each fetched batch of
    rows";
  - D-1106 and its proposed row: "sealed SQLite per row".
- **Built:**
  - Every SQLite read but one by id opens the whole spec, so a count at `_open` counted rows no
    read returned. A verify's keyset walk counted the spec once per page, and a filtered verify
    counted rows outside its filter: one off-target row there failed it.
  - `_open` now holds each row's stored value in the census, by record id
    (`EnvelopeCensus.hold`, `census.py:177`). A read counts only the rows it returns
    (`EnvelopeCensus.returned`, `census.py:186`, called from `_returned`, `documents.py:323`):
    after the filter, the offset and limit, and without the row a keyset page fetches past its
    limit (`documents.py:477`). A held value is counted once. It is never merged, so a row opened
    and not returned leaves with its read's scope.
- **Evidence:**
  - `test_migration_verify.py::test_a_sealed_sqlite_census_counts_only_the_rows_each_read_returns`.
    Before the fix, 26 rows paged by 10 counted 78 envelopes and 3 off target; it now counts 26
    and 1. A verify filtered to one row counts that row and passes.
  - Counting at `_open` again, or counting the row fetched past the limit, each fails that test.
- **Class:** `spec-gap`: §5.7 placed the hook where SQLite opens rows, which is not where its
  reads select them.
- **Proposed row:** "The census counts where each decoder opens a value: the async field pre-pass
  per batch, the sync field decode and the series codec per row, storage per object. Sealed SQLite
  holds each row it opens and counts those a read returns. A bound census keeps a sync decode
  inline. Unbound, each hook costs one context-variable read."

## D-1116 — The census counts a searchable value held in plaintext

- **Touches:**
  - §5.7: decoders record "legacy plaintext", and verify passes only when "no legacy plaintext is
    counted";
  - row 12 (`ASSUMED`): the conjunction;
  - D-1106: the field codec's hooks.
- **Built:**
  - The codec's hooks counted randomized fields only, and its async pre-pass returned before them
    on a codec with searchable fields only. A verify passed a spec holding a searchable value in
    plaintext. A migrated spec with searchable fields only failed as `no_census_hook`.
  - Both hooks now report for any codec with sealed fields. `_count_searchable`
    (`codec.py:608`) counts a searchable value as plaintext when its decode would take it as
    legacy plaintext: not a string, not base64, or base64 without the ciphertext's shape
    (`_plaintext_searchable`, `codec.py:104`). It is judged without decrypting: a value of the
    ciphertext's shape opens or fails its read. A searchable value names no suite or key, so it
    adds no envelope.
  - The review offered a second option: narrow verify's claim and exempt searchable-only specs
    from `no_census_hook`. It was not taken. It is no smaller, and it would document the false
    pass instead of closing it.
- **Evidence:**
  - `test_migration_verify.py::TestSearchableFields`: a spec with searchable fields only passes,
    and one plaintext searchable value fails `plaintext`, with or without randomized fields. Both
    failed before the fix.
  - `test_envelope_census.py::TestTheFieldCodec::test_a_searchable_field_counts_its_plaintext_and_no_envelope`,
    over an async and a sync key backend, with randomized fields and without.
  - Dropping the count from either hook, or restoring the early return, each fails a test.
- **Class:** `drift`: §5.7 covers every legacy plaintext value a decoder reads, and this branch
  left searchable slots out.
- **Proposed row:** none; the code now does what §5.7 says.

## D-1117 — An object replaced while it is read is read again, by verify and by the sweep

- **Touches:**
  - §5.7: verify "walks every rewrite surface with the sweeps' isolation", and passes only when
    `contended == 0`;
  - D-1108: "It writes nothing, so it has no conflicts and no `contended` count";
  - D-1101, for objects.
- **Built:**
  - A read of an object pins its ranged reads to one ETag. If the object is replaced between two
    of them, the read raises `core.storage.read_precondition_failed`. D-1108 was wrong that a
    verify meets no conflict: `verify_objects` stopped the pass on it. The sweep did too, as
    `main` does: it retried a replace only when it landed before the overwrite.
  - `_is_replaced` (`maintenance.py:260`) takes both codes. `verify_objects` reads such an object
    once more from a fresh head. If it is replaced again, it is listed in `unread`, which fails
    the surface, and the pass goes on (`maintenance.py:1074`). The sweep retries it within
    `max_conflict_retries`, then counts it `contended` or raises, as `isolate` says.
  - A document verify reads without a token, so it meets no such conflict.
- **Evidence:**
  - `test_migration_sweeps.py::TestAnObjectReplacedWhileRead`: verify reads an object replaced
    once, and lists one replaced twice as unread and reads the rest. The sweep retries an object
    replaced once and counts one replaced twice as `contended`. All three raised before the fix.
  - Taking the read code out of `_is_replaced` fails all three. Dropping verify's second read
    fails the first.
- **Class:** `drift`: §5.7 gives verify the sweeps' isolation, and this branch built a verify that
  stopped on a conflict.
- **Proposed row:** "Verify writes nothing, but an object read can conflict with a replace. Verify
  reads it once more, then lists it as unread and goes on. It has no `contended` count."

## Close-out: drift total

**Drift count: 2.** There are eighteen entries, D-1100 to D-1117: eleven `spec-gap`, five
`discovery` and two `drift`. The first close-out counted twelve, and the second fifteen. D-1112
and D-1113 record the maintainer's decisions on D-1110 and D-1101, and D-1114 is a discovery made
building D-1112. D-1115 to D-1117 come from review of #1136.

That review raised two more defects, which change no decision, so they have no entry:

- `reencrypt_documents` took `after` as a `UUID`, while `ReencryptReport.last` is a string. A
  documented resume failed type checking, though every parser took the string. `after` now takes
  either and converts it once.
- Verify's presence check asked for the ids its walk missed in `in` lists of `chunk_size` ids.
  Firestore refuses more than 30, so a pass missing more than 30 ids failed after its walk. The
  lists now hold 30 ids. A user filter of its own with `$in` or `$or` can still exceed
  Firestore's 30 disjunctions when combined with one.

## D-1118 — Correction to D-1109: the second census cannot show a quarantined row

- **Corrects:** D-1109, which said "`reencrypt` run inside `observe_envelopes()` counts every row
  it opens, the quarantine included", and whose proposed row had an operator run `reencrypt`
  twice under `observe_envelopes()` and read the second census. D-1109 stays as written.
- **Found:** a row that does not open is moved into the store's quarantine. `reencrypt` and
  `compact` walk only the live rows (`SeriesEngine.reencrypt` reads `self.rows.rows`), so no
  later pass opens a quarantined row. The second census can be clean while rows sit in the
  quarantine. Each report's `quarantined` counts only the rows its own pass moved, so rows moved
  by earlier runs show in none of the two reports either.
- **Built:** no code. The encryption page now says to require `quarantined == 0` in the report of
  every `compact` and `reencrypt` run on the series, earlier runs included.
- **Evidence:** `test_envelope_census.py::test_a_second_series_sweep_does_not_see_a_row_the_first_quarantined`:
  one tampered row; the first pass reports `quarantined == 1`, the second reports 0, and its
  census counts the three live rows, all on target, while the row stays in the quarantine.
- **Class:** `discovery`.
- **Proposed row:** "A series verify waits for a read-all-rows path on the series admin port.
  Until then an operator runs `reencrypt` twice under `observe_envelopes()`, reads the second
  census, and requires `quarantined == 0` in every `compact` and `reencrypt` report since the
  series began. The censuses alone cannot show a quarantined row."

## D-1119 — Out of scope: the object listing can skip a live key while another is deleted

- **Touches:**
  - §5.7: verify's start set is "the object listing";
  - the object sweep's enumeration, which `main` already had.
- **Found:** `_list_keys` pages `StorageQueryPort.list(limit, offset)`. A key deleted from an
  earlier page before the next request moves every later key back one place. The next page then
  starts past a live key, which is never listed. The sweep does not rewrite it, and verify does
  not put it in its start set, so neither reports it. `main` lists the same way, with the comment
  that called the listing stable (`git show origin/main:src/forze/application/integrations/crypto/maintenance.py`,
  lines 204-218). This branch adds a second caller, `verify_objects`, which has the same gap.
- **Evidence:** a probe over the mock bucket with keys `a`, `b`, `c` and a page size of 1, deleting
  the first key the listing returns: two keys stay live and `_list_keys` returns one of them.
- **Built:** no code. The comment in `_list_keys` now states the guarantee: stable only while
  nothing deletes under the prefix. The encryption page says an object sweep or verify can miss an
  object while another under its prefix is deleted, and to run them while nothing deletes there, or
  to verify again.
- **Belongs:** P2's driver or a follow-up issue. A listing a delete cannot shift needs the storage
  query port to page after a key (S3 `StartAfter`, GCS `startOffset`), which is a port change.
- **Class:** `discovery`.
- **Proposed row:** "Object enumeration pages after the last key it returned, so a concurrent
  delete cannot move a live key past the listing."

## Close-out addendum: drift total

**Drift count: 2.** There are now twenty entries, D-1100 to D-1119: eleven `spec-gap`, seven
`discovery` and two `drift`. D-1118 corrects D-1109, and D-1119 records a gap `main` already had,
left for P2.

The second review of #1136 raised more defects, which change no decision, so they have no entry:

- A cursor page's look-ahead row was counted on two pages (Postgres, Mongo, Firestore).
- The census did not ask the searchable fields' cipher whether it was a test double.
- A census stayed open to a task started in its block after the block exited.
- A conflict retry and an isolated one-row read re-read a document without the pass's filters.
- Verify's presence check used the filters, so a row that left them counted as gone.
- A negative `max_conflict_retries` retried for ever, and an object whose write failed under
  `isolate` was listed as unreadable instead of stopping the pass.

## D-1120 — Out of scope: a census copies a whole envelope's body to read its header

- **Touches:** §5.7's storage hook, "once per object read, whole or streamed".
- **Found:** with a census bound, `census.blob` calls `classify`, which calls `unpack_envelope`.
  That parse slices out the ciphertext body (`ciphertext = blob[offset:]`), so a verify makes one
  extra full copy of each whole-envelope object it reads, streamed (`_decrypt_stream`) or
  buffered (`_decrypt_full`). The streamed path also copied its buffer twice, once for the census
  and once for the decrypt.
- **Built:** the streamed path copies its buffer once and hands the same bytes to both. The slice
  remains.
- **Why not here:** no parse reads a whole envelope's header alone, and the keyring's port opens
  only packed bytes, so the decryptor's own parse cannot be handed over. A `memoryview` does not
  help: `unpack_envelope` decodes its text fields with `bytes.decode`, which a `memoryview` lacks.
  Each way needs a new parser or a port change. Only a read under a census pays the copy, once per
  whole-envelope object; a chunked object is counted from its header.
- **Belongs:** P2's driver: a header-only parse in `forze.base.crypto` that the census and the
  keyring share.
- **Class:** `discovery`.
- **Proposed row:** "The census reads a whole envelope's header without copying its body."

## D-1121 — Correction to D-1115: the census holds nothing per row

- **Corrects:** D-1115, which said `_open` "holds each row's stored value in the census, by record
  id (`EnvelopeCensus.hold`)", that "a row opened and not returned leaves with its read's scope",
  and whose proposed row said "Sealed SQLite holds each row it opens and counts those a read
  returns". D-1115 stays as written.
- **Found:** a held value stayed in the census until its scope ended. A read opens the whole spec,
  so a verify kept every row's ciphertext it had opened and not returned for the rest of the pass.
  Two reads of one row in one scope could also swap held values, and the pair counted one.
- **Built:** 64be672ca removed `EnvelopeCensus.hold`, `returned` and the held map. `_open`
  classifies each row it opens (`classify`, `census.py`) into a map that its read alone holds. The
  read counts the entries of the rows it returns (`_returned`, `documents.py`), and the map goes
  when the read returns. What is counted is unchanged.
- **Evidence:**
  - `test_envelope_census.py::test_a_filtered_sealed_sqlite_read_keeps_nothing_of_the_rows_it_does_not_return`:
    25 rows and a read returning one; nothing reachable from the census is bytes. On a0280a34d
    the census kept 24 ciphertexts.
  - `test_envelope_census.py::test_concurrent_sealed_sqlite_reads_of_one_row_each_count_it`: two
    reads still opening the row at once count 2. With a0280a34d's census and gateway they
    counted 1.
  - `test_migration_verify.py::test_a_sealed_sqlite_census_counts_only_the_rows_each_read_returns`
    passes unchanged.
- **Class:** `discovery`.
- **Proposed row:** "The census counts where each decoder opens a value: the async field pre-pass
  per batch, the sync field decode and the series codec per row, storage per object. A cursor
  page's look-ahead row is decoded with none bound. Sealed SQLite classifies each row a read
  opens, in a map that read alone holds, and counts those it returns. A bound census keeps a sync
  decode inline. Unbound, each hook costs one context-variable read."

## Close-out addendum: after the review's body findings

**Drift count: 2.** There are now twenty-two entries, D-1100 to D-1121: eleven `spec-gap`, nine
`discovery` and two `drift`. D-1120 records a copy left for P2, and D-1121 corrects D-1115.

## Close-out: accepted rows

The maintainer accepted every row proposed by Unit 81 on 2026-12-08. They are RFC 0105 rows 24 to
37. Where a later entry replaced a proposal, only the later one is a row: D-1113 for D-1101,
D-1112 for D-1110, D-1118 for D-1109, and D-1121 for D-1106 and D-1115. Rows 35 and 36 record
D-1119 and D-1120, which nothing in P1 builds. D-1111, D-1114 and D-1116 proposed no row.

## D-1122 — Correction to RFC 0105 rows 33 and 34, from a review of the acceptance

- **Corrects:** rows 33 and 34 as first written from D-1117 and D-1118. D-1117 and D-1118 stay
  as written.
- **Found:**
  - `verify_objects` reads a replaced object once more from a fresh head and lists it in
    `unread` only when it is replaced again; a second read that succeeds is counted and its
    census merged. Row 33 read as listing every replaced object.
  - `SeriesEngine.append` runs `_compact` after it stores a round and keeps no report
    (`engine.py:336`), so a compaction there can quarantine a row that no returned report
    counts. D-1118's "every `compact` and `reencrypt` report since the series began" cannot be
    gathered, and `SeriesAdminPort` has no way to list the quarantine.
- **Built:** no code. Row 33 states the second read. Row 34 says no report history proves the
  quarantine empty until the admin port can list it.
- **Belongs:** a quarantine listing on `SeriesAdminPort`, with the read-all-rows path row 34
  already waits for. The encryption page's series paragraph gives D-1118's instruction and has
  the same gap; that is a docs follow-up.
- **Class:** `drift` in the log's own reasoning for row 33, not in the code; `discovery` for
  row 34.

---
