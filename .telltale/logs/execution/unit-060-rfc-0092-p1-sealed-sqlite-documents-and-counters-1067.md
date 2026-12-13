# Unit 60 · RFC 0092 P1 — sealed SQLite documents and counters (#1067)

Branch `feat/sqlite-documents`, PR #1067. §12's P1 in full: the helpers moved into core, the
sealed-file kernel, the documents file and its gateways, the transaction manager, the counters
file and port, the deps module, the conformance legs and waivers, the durability, sealing and
lock tests, the format-1 fixture and the payload gate, and the docs and the example. Row 18 was
`OPEN` and is settled here; row 24 stays open. No `LOCKED` row was departed from. An independent
review found a cancellation during `BEGIN` that left the connection in a transaction, a second
client in the same process that dropped the first one's file lock, and writes that outlived their
transaction; D-513 to D-515 record the fixes. A review of the PR and a second independent
review found six more, recorded in D-517 to D-522, and D-557 records one more from a later
review. A further review of the PR found nine, among them counters in an idle spec that were never
reclaimed and unique-index keys that confused a serialized value with stored bytes; D-563 to D-569
record the fixes. A later review of the PR found seven: a close-out row that named one refusal
code for an I/O failure too, corrected in place, and six recorded in D-591 to D-596, among them
another task's write undone with a savepoint it did not own and unique values compared in a form
other than the stored one.

**Drift count: 0.** Thirty-two entries, D-504 to D-515, D-517 to D-522, D-557, D-563 to D-569
and D-591 to D-596: twenty-five `discovery`, six `spec-gap`, one `irreducible`.

## D-504 — A document row's `ref` is a keyed, reversible token of its id (AES-SIV), not an HMAC

- **Touches:** row 7 (`ASSUMED`), so that row 2 (`LOCKED`) can be built as written; §5.2's `ref` column.
- **Built:** a document row's `ref` is AES-SIV over the id's 16 bytes, under the documents file's
  32-byte token key, with the spec name as associated data: deterministic (a `get` computes it),
  32 bytes as §5.2 says, and reversible only with the key. A scan recovers each row's id from its
  `ref`, then opens the row under the AAD row 2 locks, `forze/sqlite/v1/{file}/doc/{spec}/{id}`.
  Counters keep HMAC-SHA256 refs as row 7 says: their AAD names the ref, not the suffix.
- **Evidence:** every scan path (the parity suites, the identity scenarios) opens rows it found by
  scanning; `test_a_blob_copied_to_another_ref_spec_or_file_does_not_open` pins the binding;
  `test_no_identifier_of_a_stored_row_appears_in_the_files` pins that no uuid is in clear.
- **Class:** spec-gap: an HMAC is one-way, so a scan, which does not know a row's id before it
  opens the row, cannot form row 2's AAD. Rows 2, 6 and 7 cannot all hold as written; row 7 is the
  `ASSUMED` one, and its stated reasons (no uuid7 in clear, key never changes) still hold.
- **Proposed row:** 7 `ASSUMED`: "Document refs are AES-SIV tokens of the id under a per-file key
  (the spec as associated data), reversible by the key holder so a scan can open each row under
  its id; counter refs are HMAC-SHA256 tokens of the suffix. The key never changes, so re-sealing
  keeps every ref." (Alternative for the maintainer: change row 2's document AAD to name the ref,
  and keep HMAC; the format is unreleased, so either is cheap now.)

## D-505 — The payload is JSON that keeps the stored types, not plain JSON

- **Touches:** §5.3 "Payload" (no decision row).
- **Built:** the sealed payload is the codec's persistence mapping as compact JSON in which UUIDs,
  datetimes, dates, times, timedeltas, Decimals, bytes, sets and tuples are tagged, and an enum is
  stored as its value (as a column would hold it). Opening a row gives back the mapping the mock
  would hold, without running any model validator.
- **Evidence:** the query-DSL corpus and cursor parity legs (typed comparisons over UUID, datetime,
  Decimal fields); the unbounded-scan leg's rewritten-key checks (sorting must read stored values,
  not what a read validator makes of them); `test_payload_round_trips_every_stored_type`.
- **Class:** discovery: plain JSON turns UUIDs, datetimes and Decimals into strings the shared
  evaluator cannot compare with typed operands, and re-validating through a model would sort on
  what a validator rewrote, which the unbounded-scan parity battery refuses.
- **Proposed row:** none (a §5.3 wording change: "compact JSON that keeps each stored value's type").

## D-506 — `update_matching` is refused at call time

- **Touches:** row 21 (`ASSUMED`), §5.12.
- **Built:** `SqliteWriteGateway.update_matching` raises `precondition`, code
  `core.document.update_matching_unsupported`, the code and kind Firestore already uses. No
  identity kit calls it (§3's inventory lists none), and a filter-driven bulk patch with no
  per-row revision check adds a write path the scan model would have to keep exact.
- **Evidence:** `test_sqlite_documents.py::test_aggregates_and_update_matching_are_refused`.
- **Class:** spec-gap: §5.12 lists the refusals and omits this one.
- **Proposed row:** 21 `ASSUMED`: append "and `update_matching` at call time
  (`core.document.update_matching_unsupported`, as on Firestore)".

## D-507 — A spec declaring a storage guarantee is refused as `precondition`, at resolve

- **Touches:** row 21 (`ASSUMED`), §5.12 ("each at port build, with `configuration`").
- **Built:** nothing of the store's own. The framework's storage-guarantee check refuses the
  port when it resolves, with `precondition`, code `…guarantee_unsupported`, because the store
  declares no guarantee. The store adds no second check of its own.
- **Evidence:** `test_sqlite_documents.py::test_a_storage_guarantee_is_refused` asserts the
  code suffix.
- **Class:** spec-gap: the RFC assumed the store would raise this refusal; the framework already
  does, with another kind.
- **Proposed row:** 21: "Refused at port build: history and field encryption (`configuration`);
  storage guarantees by the framework's guarantee check (`precondition`)".

## D-508 — A spec's read cache is honoured and sealed by the keyring, deployment-wide

- **Touches:** §5.12 (silent on caches); row 20.
- **Built:** a spec that declares a cache gets the usual `DocumentCache`, its values sealed by
  the keyring with `tenant=None` as every route is deployment-wide. Identity specs declare
  none, so nothing in the identity plane changes.
- **Evidence:** the `owned_reads` leg runs uncached and cached
  (`test_sqlite_conformance.py::test_owned_reads_battery[cached-*]`).
- **Class:** discovery: the owned-reads battery has a cached leg, and refusing a cache would
  have cost the plane its cached half for no reason.
- **Proposed row:** none (a §5.12 sentence: "a declared read cache is honoured, sealed").

## D-509 — The deps module lives in `forze_sqlite.execution.deps`

- **Touches:** §5.11 (module location unstated); row 22.
- **Built:** `execution/module.py` moved to `execution/deps/module.py` with a package
  `__init__`, re-exported from `forze_sqlite.execution` and `forze_sqlite` as before.
- **Evidence:** before the move, `just conformance-check` passed with no SQLite leg for the
  document, counter or tx planes: its provider census only walks `{package}.execution.deps.*`,
  so it never saw SQLite register those keys. After it, the census derived SQLite for six
  planes and failed until the legs and waivers existed; it now passes (28 planes, 80 legs).
- **Class:** discovery.
- **Proposed row:** none. (Outside the phase: any package keeping its deps module elsewhere is
  invisible to the ratchet; the series plane's SQLite leg was declared by hand.)

## D-510 — The format fixture is committed as SQL text, with the fields manifest beside it

- **Touches:** row 18 (`OPEN`), §5.10's "committed fixture file per format".
- **Built:** `tests/support/sqlite_formats/`: `format-1.state.sql` and
  `format-1.state.counters.sql` (`iterdump()` plus `PRAGMA user_version`), one row of each of
  the 28 framework document specs `framework_document_specs()` catalogues and one lockout
  counter, sealed under the test master key; `format-1.fields.json`, each spec's stored fields
  and types, nested model fields as `outer.inner`; `DECODES_AS_IS`, empty. The gate fails on a
  changed or added field unless listed, a listed field must have a default, and every
  framework spec must be pinned. The fixture test restores both files, opens them and reads
  every row and the counter back.
- **Evidence:** `test_sqlite_formats.py` (31 tests). Sabotage: a required field and a
  defaulted field added to `TotpCredential` each fail the gate; the required one also fails the
  fixture read.
- **Class:** discovery: the `forbid-binary` pre-commit hook refuses a `.db` file, so the fixture
  is the SQL that rebuilds it.
- **Proposed row:** 18 `ASSUMED`: "A JSON manifest of stored field names and types per framework
  spec per format, beside a committed SQL fixture per format; an explicit decodes-as-is list
  admits a field added with a default."

## D-511 — Rows open on the event loop

- **Touches:** row 24 (`OPEN`).
- **Built:** the lean: decrypt, decode and filter run on the event loop; only SQL runs on the
  client's worker thread. Nothing was measured in this phase.
- **Evidence:** none beyond the identity scenarios passing.
- **Class:** irreducible: settling it needs the measurement row 24 names.
- **Proposed row:** 24 stays `OPEN`, or `ASSUMED` "on the event loop until a measured stall".

## D-512 — The read-only flag reaches the file only through the manager

- **Touches:** row 11 (`ASSUMED`).
- **Built:** `SqliteTxManager.transaction(read_only=True)` runs the root under
  `PRAGMA query_only`, and a write inside it is refused (`sqlite_read_only`). The manager does
  not declare the `ReadOnlyAware` protocol, so whether the framework passes `read_only` depends
  on the caller.
- **Evidence:** `test_sqlite_sealed_kernel.py::test_a_read_only_root_refuses_a_write_and_the_next_root_writes`.
- **Class:** discovery.
- **Proposed row:** none; a P2 note if read-only scopes are wanted through `tx_ctx`.
- **Corrected after review:** the evidence above was vacuous; see "A read-only root begins
  deferred" below.

## D-513 — A second client in the same process is refused before it touches the file

- **Touches:** row 14 (`ASSUMED`), §5.9 "One process".
- **Built:** `open_private_database` keeps a per-process set of the store paths it has open, and
  refuses a second opening with `unavailable`, code `sqlite_store_busy`, before it opens any
  descriptor of the file; `close_private_database` closes the connection and frees the path.
  The documents, counters and series files all open and close through it.
- **Evidence:** `test_a_refused_second_client_leaves_the_first_ones_lock_in_place` (a second
  client is refused twice, then another process still finds the file busy; it found it free
  before the fix). Review proof `review-0092-posix-lock.py`: closing any descriptor of a file
  drops every POSIX lock the process holds on it, which the open path did on each attempt.
- **Class:** discovery: row 14 names a second process; a second client in the same process
  silently released the first one's exclusive lock, so another process could write the file.
- **Proposed row:** 14: "One connection per file: `locking_mode=EXCLUSIVE`, taken at open. A
  second process, or a second client in the same process, is refused with `sqlite_store_busy`."

## D-514 — Writes inside one transaction come from one task at a time, and end with it

- **Touches:** row 11 (`ASSUMED`), §5.6 "Nesting".
- **Built:** a statement of a transaction that has ended is refused on the worker thread
  (`precondition`, `sqlite_transaction_ended`); a savepoint another task left open is undone
  before the commit, so a call caught midway keeps nothing; a task midway through a write of an
  ended transaction cannot open a root of its own. A second task writing while another task's
  write is open in the same transaction is refused (`precondition`,
  `sqlite_transaction_concurrent_write`), instead of interleaving savepoints. A call a task
  starts after its transaction ended still waits for the lock like any other. The root is now
  owned before `BEGIN` is sent, so a cancel landing while it runs rolls it back.
- **Evidence:** `test_concurrent_writes_in_one_transaction_leave_nothing_when_it_fails` (both
  orders, then a restart), `test_a_call_caught_midway_by_the_end_of_its_transaction_is_refused`,
  `test_a_second_task_writing_inside_one_transaction_is_refused`,
  `test_a_task_midway_when_its_transaction_ends_cannot_open_a_root_of_its_own`,
  `test_a_cancel_landing_while_begin_runs_leaves_the_file_usable[root|read_only_root]`. A
  sabotage pass removed each guard in turn; every one fails a test.
- **Class:** discovery: tasks gathered inside a scope inherit its transaction, and their
  savepoints interleaved; 19 rows of a rolled-back transaction reached the file durably.
- **Proposed row:** 11: append "A transaction's writes come from one task at a time (a second
  writer is refused, `sqlite_transaction_concurrent_write`); a call still running when its
  transaction ends is refused (`sqlite_transaction_ended`) and keeps nothing."

## D-515 — A read-only root begins deferred

- **Touches:** row 11 (`ASSUMED`): "The root is `BEGIN IMMEDIATE` … a read-only root runs under
  `query_only`."
- **Built:** a read-only root sets `query_only` and sends a plain `BEGIN`; a writing root sends
  `BEGIN IMMEDIATE` as before. The connection already holds the file's exclusive lock, so the
  deferred form takes nothing away.
- **Evidence:** `query_only` refuses `BEGIN IMMEDIATE` itself (it asks for the write lock), so
  before this every read-only root failed at `BEGIN` with `sqlite_read_only`; the old test
  passed on that refusal. `test_a_read_only_root_refuses_a_write_and_the_next_root_writes` now
  reads inside the root before the refused write.
- **Class:** spec-gap: row 11's two clauses cannot both hold as written.
- **Proposed row:** 11: "The root is `BEGIN IMMEDIATE` (a read-only root, under `query_only`,
  a deferred `BEGIN`)".

## D-517 — A store name too long for its counters file is refused when the module is built

- **Touches:** §5.9, the store's file names.
- **Built:** `SqliteDepsModule` checks `<store>.counters` as a file name when it is built, so a
  store name of 120 to 128 characters, safe itself, is refused there (`sqlite_store_name_unsafe`)
  instead of when a counter route resolves.
- **Evidence:** `test_sqlite_documents.py::test_a_store_name_too_long_for_its_counters_file_is_refused`
  failed before the change.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-518 — Equal mappings hold one unique value whatever their key order

- **Touches:** row 11's unique-index check, §5.5.
- **Built:** an unhashable index value is encoded with every mapping's keys sorted
  (`encode_payload(..., sort_keys=True)`), so two equal mappings written in another key order
  hold one unique value and the second row is refused. The row payload is unchanged.
- **Evidence:** `test_sqlite_documents.py::test_equal_mappings_in_another_key_order_hold_one_unique_value`
  failed before the change.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-519 — A store file is known by its device and inode, not its path

- **Touches:** row 14 (`ASSUMED`); D-513.
- **Built:** the open-file registry keys on `(st_dev, st_ino)`. An `lstat` before any
  descriptor opens refuses a file this process has open under any name (a hard link, a bind
  mount); a file that does not exist yet cannot be open, and the registry lock is held through
  the open so no other opening runs between check and registration. `close_private_database`
  takes the connection and frees the entry it was registered under, so a `chdir` or a moved
  symlink between open and close no longer frees another client's entry.
- **Evidence:** `test_a_second_client_through_a_hard_link_is_refused_and_the_lock_holds`,
  `test_closing_a_client_frees_its_own_file_whatever_the_directory_is_by_then` (both red before:
  the other process took the first client's file; the relative client's entry leaked).
- **Class:** `discovery`, from a second independent review.
- **Proposed row:** 14 as D-513 proposes, with "under any name" added.

## D-520 — A transaction SQLite rolled back on its own ends there

- **Touches:** row 11 (`ASSUMED`); row 13 (durability).
- **Built:** when a failed statement leaves the connection outside the transaction it ran in
  (SQLite rolls the whole transaction back on a full disk, among other errors), the transaction
  is marked ended and its savepoints dropped. The real error is raised (`sqlite_store_failed`,
  "database or disk is full"), not the failed savepoint undo; every later statement and the
  commit are refused (`sqlite_transaction_ended`), so nothing the caller writes next is
  autocommitted past the root's rollback.
- **Evidence:** `test_a_transaction_sqlite_rolled_back_on_its_own_refuses_what_follows`
  (`max_page_count` stands in for the full disk; red before: `no such savepoint: forze_1`).
- **Class:** `discovery`, from a second independent review.
- **Proposed row:** 11: append "A transaction SQLite rolls back on its own (a full disk) ends
  there: the error is raised, and later statements and the commit are refused."

## D-521 — A savepoint whose caller is cancelled after its body still releases

- **Touches:** row 11 (`ASSUMED`), §5.6 "Nesting".
- **Built:** the savepoint RELEASE is shielded, as the undo and the root's COMMIT are: a
  scope whose body finished keeps its writes even when its caller is cancelled while the
  RELEASE waits for the worker.
- **Evidence:** `test_a_savepoint_whose_caller_is_cancelled_after_its_body_still_releases` (red
  before: the commit rolled back to the open savepoint and returned normally, losing the root's
  later write).
- **Class:** `discovery`, from a second independent review.
- **Proposed row:** none.

## D-522 — The key probe is a file-level call; a scope finalized in another context exits cleanly

- **Touches:** row 15 (`ASSUMED`); row 11's ownership clause.
- **Built:** the probe reads (and, for a new file, creates) outside the caller's transaction,
  so a task that outlived its transaction is not refused when the keys were locked and
  unlocked in between. A scope abandoned and closed by the loop's async generator finalizer
  no longer raises `ValueError` resetting its context variable in a context that is not its
  own; the rollback already ran.
- **Evidence:** `test_a_task_outliving_its_transaction_probes_the_keys_like_any_other_call`,
  `test_a_scope_finalized_in_another_context_leaves_the_file_usable` (both red before; the
  second reproduced the reviewer's unproven note).
- **Class:** `discovery`, from a second independent review.
- **Proposed row:** none.
- **Not fixed, kernel-only:** a root opened on a brand-new file before its first probe makes
  the probe's create fail ("cannot start a transaction within a transaction"). The
  transaction manager probes before it opens a root, so no wired path reaches it.

## D-557 — The transaction manager says when its root is read-only

- **Touches:** row 11 (`ASSUMED`), §5.6; the RFC does not name `ReadOnlyAware`.
- **Built:** `SqliteTxManager.read_only_enforced()` answers `True` while the root open on this
  task began read-only, under `query_only`, which refuses every write to the file whichever port
  sends it; a nested scope takes its root's answer. Without it the kernel treated a read-only
  root's commit as a commit point, so a cancellation there was reported `commit_ambiguous`
  instead of retryable. Counters live in another file and were never part of the transaction.
- **Evidence:** `tests/unit/test_forze_sqlite/test_sqlite_documents.py::test_the_manager_reports_only_a_read_only_root_as_enforced`
  (red before: the manager was not `ReadOnlyAware`; red again with the answer inverted).
- **Class:** `spec-gap`, from a review of the PR.
- **Proposed row:** none.

## D-563 — Lapsed counters of every spec go by a documented purge, beside the per-write sweep

- **Touches:** the counter contract's expiry capability ("reclaimed natively, or by a documented
  purge"); §5 counters file.
- **Built:** `SqliteCounter.purge_expired() -> int` deletes the lapsed counters of every spec in
  `<store>.counters.db`, found by the clear `expires_at` against one cutoff taken at the start, in
  batches of `SWEEP_BATCH` (100), each batch its own transaction so other calls interleave. It
  probes the keys first, so locked keys refuse it like every other counter call. Reached as
  Postgres's is, on the counter admin port (`ctx.counter.admin(spec)`, through the wrappers).
  Documented in the SQLite page and the stores reference's reclaim table. The per-write sweep of
  the written spec stays. No lifecycle step: the app schedules the call.
- **Evidence:** `test_a_purge_deletes_the_lapsed_counters_of_every_spec` (more than one batch, a
  spec never written again, live and ttl-less rows kept); `test_locked_keys_refuse_counter_calls`.
  Sabotage: one batch only, ignoring the expiry, skipping the key probe, all killed.
- **Class:** `spec-gap`, from a review of the PR: the port reported `expiry=True`, but a spec that stops being written kept its
  lapsed rows forever, so the capability's reclaim half did not hold.
- **Proposed row:** none. If a scheduled step is wanted, it is a small follow-up mirroring
  `postgres_counter_purge_lifecycle_step` (one store-wide purge per tick, no tenants).

## D-564 — A stored counter deadline rounds up to the millisecond; reads stay floored

- **Touches:** the counters file's `expires_at INTEGER` (milliseconds); format 1 unchanged.
- **Built:** a new deadline is stored as the ceiling of `now + ttl` in milliseconds; reads, listing
  and both sweeps compare against the floor of now. A positive ttl therefore never stores a
  deadline at or before the write's own millisecond.
- **Evidence:** `test_a_sub_millisecond_ttl_outlives_the_write_that_sets_it` (frozen clock on an
  exact millisecond, `ttl=timedelta(microseconds=1)`: alive within that millisecond, lapsed one
  millisecond on). The format fixture and payload gate are unchanged and green.
- **Class:** `discovery`, from a review of the PR: flooring both sides let the write's own sweep delete the counter it had just
  created.
- **Proposed row:** none.

## D-565 — A counter step is checked against the int64 range before the write

- **Touches:** the counter bounds contract (`validate_counter_value`, "the `by` of an allocation").
- **Built:** `incr`, `incr_batch` and `decr` check the signed step itself (so `decr` checks `-by`)
  with `validate_counter_value`, before any transaction; the result check stays.
- **Evidence:** `test_a_step_outside_the_range_is_refused_even_when_the_sum_is_inside` (stored -1;
  `incr(by=MAX+1)`, `incr_batch(size=MAX+1)`, `decr(by=MIN)`: each refused with
  `counter_value_out_of_range`, the stored value unchanged).
- **Class:** `discovery`, from a review of the PR. None of the Postgres, Redis or mock adapters checks the step up front; the
  mock checks only the sum and so accepts the same input. Reported, not changed here.
- **Proposed row:** none.

## D-566 — Unhashable unique-key members are tagged, and compared in one canonical order

- **Touches:** unique `required_indexes` on the SQLite store; the payload encoder's comparison mode.
- **Built:** each member of a unique key that does not hash is keyed as `(sentinel, canonical
  bytes)`, so it never equals a stored `bytes` value; hashable members (an aware instant's key
  included) stay as they are. The comparison encoding (`encode_payload(sort_keys=True)`, used only
  for these keys) also orders set and frozenset members and the pairs of non-string-keyed mappings.
  The stored encoding is unchanged.
- **Evidence:** `test_an_unhashable_value_never_takes_the_unique_value_of_a_stored_one`,
  `test_equal_unhashable_values_in_another_order_hold_one_unique_value` (colliding set members, so
  the order is really insertion order), `test_a_unique_index_over_an_instant_and_an_unhashable_value_keys_both`
  (the old whole-key serialization crashed on the instant key's sentinel).
- **Class:** `discovery`, from a review of the PR: serializing the whole key made a list and some literal bytes one value,
  left equal unordered values two, and could not serialize an instant's key.
- **Proposed row:** none.

## D-567 — A touch or an update lands on the row as stored, not as decoded

- **Touches:** document writes on the SQLite store (`touch`, `update`, `update_many`, `touch_many`).
- **Built:** the changed fields (with the new revision) are merged onto the stored mapping, so every
  other field stays exactly as stored, as Postgres writes only the changed columns. The coordinator
  named touch; the merge site is shared, so update gets the same rule.
- **Evidence:** `test_a_touch_or_an_update_leaves_the_fields_it_does_not_change_as_stored` (a
  domain model that lowercases on read; stored "A" stays "A" through a touch and an update, neither
  refused over the unique index). Sabotage of each leg separately, both killed.
- **Class:** `discovery`, from a review of the PR: re-encoding the decoded model rewrote normalized fields and could trip a
  unique index the write did not touch.
- **Proposed row:** none.

## D-568 — A kernel call outside any transaction waits for the file's lock

- **Touches:** `SealedFile.run`.
- **Built:** with no transaction in the task's context, `run()` waits for the file's lock, as
  `fetch()` does, so it never runs inside another task's open root on the shared connection.
  Chosen over refusing because the kernel tests call it unscoped; every adapter call already runs
  inside a transaction, and a stale transaction is still refused (`sqlite_transaction_ended`).
- **Evidence:** `test_a_call_outside_any_transaction_waits_for_another_tasks` (the loose write
  waits, then survives the holder's rollback).
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-569 — A format-1 store missing its metadata table is unopenable, not a store failure

- **Touches:** the store-format read (`sqlite_store_unopenable` versus `sqlite_store_failed`).
- **Built:** the `forze_store` columns are checked before the token is read; a missing table or
  `value` column is refused untouched as "it holds no token key", like a missing row. I/O failures
  stay `sqlite_store_failed`.
- **Evidence:** `test_a_file_with_no_token_key_is_refused_untouched` (no row, no table, no column);
  `test_a_store_path_that_is_a_directory_is_a_store_failure` keeps the I/O case distinct.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-591 — A counter holds an integer, never a bool

- **Touches:** the counters file's payload; the counter bounds contract (`validate_counter_value`).
- **Built:** a write whose value would be a bool (`reset(True)`, or `incr(by=True)` and
  `incr_batch(size=True)` creating the counter) is refused with `precondition` inside its
  transaction, so nothing is stored. A stored JSON `true` fails the read as `sqlite_row_unreadable`
  ("its payload is malformed"). An `incr(by=True)` on a live counter stores the integer sum.
- **Evidence:** `test_a_boolean_is_never_stored_as_a_counter_value[reset|incr|incr_batch]`,
  `test_a_counter_that_does_not_open_fails_the_call_and_names_why[a boolean value]` (all red
  before). Sabotage of each guard, both killed.
- **Class:** `discovery`, from a review of the PR: a bool passes the range check and `isinstance(…,
  int)`. The shared `validate_counter_value` and the mock accept a bool too. Reported, not changed
  here.
- **Proposed row:** none.

## D-592 — A counter listing reads the clock once it holds the file

- **Touches:** `SqliteCounter.list_counters`.
- **Built:** the expiry cutoff is read inside the query, after the file's lock is taken, not
  before the wait for it. A purge still takes its one cutoff at the start: a counter it misses
  already reads as absent.
- **Evidence:** `test_a_counter_lapsing_while_the_listing_waits_for_the_file_is_not_listed` (red
  before: the counter that lapsed during the wait was listed). Sabotage, the pre-lock time in the
  query, killed.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-593 — A written unique value is compared in its stored form

- **Touches:** unique `required_indexes` on the SQLite store, §5.5.
- **Built:** the unique check runs the written rows through the payload encoding first, so they
  hold what a row read back holds: a plain `Enum` member's value, an address's text, any value
  kept in its JSON form. Before, the pending member never equalled the stored value, and a second
  row took a unique value already stored. `StrEnum` and `IntEnum` members already compared equal.
- **Evidence:** `test_a_value_stored_in_another_form_still_holds_its_unique_value[shade|address]`
  (both red before). Sabotage killed.
- **Class:** `discovery`, from a review of the PR. The class covers every type the encoder turns
  into another form, not only enums.
- **Proposed row:** none.

## D-594 — A payload tag's value must have the shape the encoder writes

- **Touches:** §5.3 "Payload"; D-505.
- **Built:** each tag's value is checked against the JSON type the encoder writes for it before
  it decodes: a string for `u`, `dt`, `d`, `t`, `n`, `b`; a list for `fs`, `s`, `tp`; an object
  for `o`; a list of two-item lists for `m`; three integers for `td`. A string under a tuple, set
  or mapping tag, or a number under `n`, is refused (`sqlite_row_unreadable`) instead of decoding
  as its characters or as a Decimal. Empty containers still decode.
- **Evidence:** eight new cases in `test_a_payload_it_did_not_write_is_refused` (all red before);
  `test_an_empty_container_tag_still_decodes`. Sabotage of the type check and of the `td` and `m`
  checks, each killed.
- **Class:** `discovery`, from a review of the PR, which named the tuple tag.
- **Proposed row:** none.

## D-595 — An escaped mapping is plain data in the comparison encoding

- **Touches:** the comparison encoding of unique keys (D-566).
- **Built:** under the `o` tag, which escapes a stored mapping whose only key is `"$"`, the
  values are canonicalized as data, never read as a tag. `{"$": ["s", [2, 1]]}` and
  `{"$": ["s", [1, 2]]}` are now two unique values, and `{"$": 5}`, `{"$": None}`, `{"$": []}` or
  `{"$": {"x": 1}}` in a unique field no longer raise `TypeError`, `IndexError` or `KeyError` out
  of the write. A real set inside the mapping is still ordered.
- **Evidence:** `test_a_mapping_holding_the_tag_key_keeps_its_own_unique_value` (red before).
  Sabotage killed.
- **Class:** `discovery`, from a review of the PR, which named the collision; the crashes are
  the same defect.
- **Proposed row:** none.

## D-596 — Another task's bare write inside an open savepoint is refused

- **Touches:** row 11 (`ASSUMED`); D-514, D-568; `SealedFile.run`.
- **Built:** `run()` refuses a call from a task that does not own the innermost open savepoint
  (`sqlite_transaction_concurrent_write`), the check a nested scope already made. Before, the
  root's statement landed inside a child's savepoint, returned normally, and was undone with it.
  Reads through `fetch()` still run, the shielded RELEASE (a task of its own) skips the check,
  same-task nesting is unchanged, an unscoped call still waits for the lock, and a call of an
  ended transaction is still refused as ended.
- **Evidence:** `test_a_write_from_outside_an_open_savepoint_is_refused` (both directions; red
  before: the root's write returned, and the committed file held none of it). The existing
  nesting, waiting, ended and cancelled-release tests pass unchanged. Sabotage of the check, of
  the read path and of the RELEASE path, each killed.
- **Class:** `discovery`, from a review of the PR. No adapter reached it: every adapter write
  opens a nested scope first, which was already refused.
- **Proposed row:** none.

## Close-out: `LOCKED` rows

- **Row 1, honored.** No contract changed. The sort and keyset helpers moved into
  `forze.application.contracts.querying.internal.ordering` (internal, not a contract), and the
  mock re-imports them; every identity scenario runs on the store unchanged.
- **Row 2, honored.** Each row is one keyring envelope of the whole stored mapping under
  `forze/sqlite/v1/{file}/doc/{spec}/{id}` (counters `…/counter/{spec}/{ref}`); no document
  field is a column. The `ref` encoding that makes this buildable is the row 7 entry above.
- **Row 3, honored.** `<store>.db` holds every document spec and the transaction manager;
  `<store>.counters.db` holds counters on its own connection
  (`test_an_allocation_survives_the_callers_rollback`).
- **Row 4, honored.** The format is `PRAGMA user_version` (1); a new file is created, keyed and
  versioned in one transaction; a higher version is refused (`sqlite_store_newer`) untouched;
  version 0 holding tables is refused, and so is a negative version (`sqlite_store_unopenable`,
  untouched). There are no migrations yet: format 1 is the first.
- **Row 16, honored.** A store whose key or format does not open is refused
  (`sqlite_store_unopenable`) and its bytes are unchanged
  (`test_a_store_sealed_under_a_recreated_key_file_is_refused_untouched`); nothing is renamed or
  set aside. An I/O failure, such as a store path that is a directory, is `sqlite_store_failed`
  instead (D-569, `test_a_store_path_that_is_a_directory_is_a_store_failure`).
- **Row 28, met by its own change.** The purge of expired sessions is #1065 (Unit 58). P1
  should not ship in a release before it merges; until then the docs here say that nothing
  deletes expired sessions.

---
