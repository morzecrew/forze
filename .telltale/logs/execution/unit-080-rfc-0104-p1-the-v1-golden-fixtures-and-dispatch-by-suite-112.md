# Unit 80 · RFC 0104 P1 — the v1 golden fixtures and dispatch by suite (#1125)

Branch `feat/envelope-dispatch`, after #1116 (Unit 75) and #1119 (Unit 78). This is §12's P1:

- the v1 golden fixtures;
- `parse_envelope` with the closed v1 table;
- suite dispatch in the keyring, `EnvelopeCipher`, the codec pre-pass and the snapshot;
- multi-AEAD reads from policy;
- the custom-`Aead` warning.

Nothing from P2 or P3 is built: no v2 bytes, no format freeze, no provider context. Of the
`LOCKED` rows P1 can touch, rows 1, 2, 3 and 20 are honored, and row 4 is not reached. Release A
holds: no default changes, no boot that worked before is refused, and no byte written changes.
The fixtures were written from `main` before any change, in `07c2998c0`.

**Drift count: 2.** There are ten entries, D-1050 to D-1059: seven `spec-gap`, one `discovery` and
two `drift`. Both drifts are defects of this branch, raised by an independent review of it and
fixed in `67126f71b`:

- the frozen decryptor read the cache before it checked the envelopes' suites (D-1058);
- a keyring's `aead` and `policy` could be reassigned after its dispatch was compiled from them
  (D-1059).

The same review changed one decision. The first build applied a policy's read set to the wired
AEAD's own suites, which refused a keyring's own writes under a read set that left them out.
They now always open (D-1051).

The departures are:

- D-1051: §5.1's policy step does not apply to the wired AEAD's suites in P1;
- D-1052: §5.6's codec and snapshot rows, and row 17's `EnvelopeCipher` clause, wait for P2;
- D-1054: §5.1's issue-set refusal waits for P2;
- D-1055: row 25 is not applied on open, because row 2 forbids it.

There were twenty-seven deliberate breaks of the final code's checks, at least one per new check.
Each was committed first, applied with an asserted replacement, run, and restored with
`git checkout --`. Every break failed at least one test, and so did each of the twenty-one breaks
run against the first build.

## D-1050 — With no policy a reader opens its own AEAD's suites; a policy adds the other framework suites it reads

- **Touches:**
  - row 2 (`LOCKED`): "stays readable while policy permits";
  - row 3 (`LOCKED`): "The policy check runs before any KMS call";
  - §5.1, read order, step 2;
  - Release A: no default changes.
- **Built:**
  - `SuiteDispatch` (`cipher.py:102`) compiles a read table once, when a reader is built
    (`cipher.py:67`). It always holds the wired AEAD's v1 pair. With a policy it also holds every
    other framework suite that `policy.permits("read", …)` allows (`cipher.py:91`).
  - `aead_for` (`cipher.py:144`) finds the header's label and framing in the table and returns
    that suite's one AEAD. On a miss it runs `v1_suite` (`cipher.py:170`), so a label outside the
    table raises `unknown_suite`.
  - A catalogued suite outside the table raises `algorithm_mismatch` with no policy, as before.
    With a policy it raises `policy_denied`, under RFC 0100's fixed summary (`cipher.py:175`).
  - `Keyring(policy=…)` (`keyring.py:550`) builds its dispatch at `keyring.py:646`.
    `EnvelopeCipher(policy=…)` builds its own, and `CryptoDepsModule` passes `required_crypto`
    (`module.py:136`).
  - A policy registered under `CryptoPolicyDepKey` by other means does not reach a keyring built
    without one, so that keyring reads as before. Reading the registered policy at resolve would
    put a per-call value into a keyring cached per process.
- **Evidence:**
  - Tests in `test_suite_dispatch.py`:
    - `::TestAKeyringWithNoPolicy::test_refuses_the_other_framework_suite_as_before`;
    - `::TestAKeyringUnderAPolicy::test_opens_the_other_suite_s_whole_value_on_every_path` and
      `::test_opens_the_other_suite_s_stream_on_every_path`, which read the ChaCha20-Poly1305
      fixtures through an AES-GCM keyring;
    - `::test_removing_one_suite_from_the_read_set_refuses_only_that_suite`;
    - `::TestTheCryptoModule::test_hands_its_policy_to_the_keyring`.
  - Each of these breaks failed a test:
    - ignoring the read set;
    - reading both AEADs with no policy;
    - raising `policy_denied` with no policy;
    - keying the table by label alone, which let a whole-value permission open a stream;
    - skipping `unknown_suite` on a miss;
    - dropping the module's argument;
    - dropping the keyring's policy.
- **Class:** `spec-gap`: §5.1 checks a suite against the policy's read set, but does not say what
  a reader with no policy object reads.
- **Proposed row:** "With no policy a reader opens its wired AEAD's v1 suites only, and refuses
  another with `algorithm_mismatch`. A policy's read set adds the other framework suites it
  opens."

## D-1051 — The wired AEAD's own suites open whatever the read set says

- **Touches:**
  - §5.1, read order, step 2: "The suite must be in the read set … else
    `core.crypto.policy_denied`";
  - row 2 (`LOCKED`): "Whether a deployment may read v1 is policy";
  - Release A.
- **Built:** the read table always holds the wired AEAD's pair (`cipher.py:91`). A read set that
  leaves those suites out refuses nothing a keyring wrote. That includes a mapping with no `read`
  key, which RFC 0100 reads as "none", and an empty mapping. A read set still refuses every other
  suite it leaves out.
  - The first build (`c16d9af7e`) applied the read set to every suite, as step 2 reads.
  - Under that build a keyring sealed under its wired AEAD and then refused to open what it had
    sealed. That held even under a report-mode policy whose `mode` promises to record, not
    refuse.
  - Before this branch `CryptoPolicy.suites` had no runtime effect. Only the freeze's
    review-required finding read it (`registry.py:267`). So a deployment may already declare such
    a read set.
  - Changed in `67126f71b`.
- **Evidence:** `test_suite_dispatch.py::TestAKeyringUnderAPolicy::test_the_wired_aead_s_own_suites_open_whatever_the_read_set_says`
  tests three read sets: one naming the other AEAD only, an issue set with no `read` key, and an
  empty mapping. In each, the keyring reads its own whole value and stream back. The other AEAD
  opens only when the read set names it. Applying the read set to the wired suites failed all
  three cases.
- **Class:** `discovery`: the write side issues the wired pair whatever the policy says (D-1054).
  So a read check on those suites refuses the keyring's own writes, which the RFC does not
  foresee.
- **Action:** departed from step 2 for the wired AEAD's suites. Not a `LOCKED` conflict: row 2
  guarantees readability while policy permits, and row 3's check still runs before any KMS call.
  What waits is the policy's power to refuse the wired suites. **For review:** if P1 must let a
  policy refuse them, the first build's behaviour is one line away. It needs P2's issue-set
  refusal so that a keyring cannot seal what it cannot read.
- **Proposed row:** "P2 refuses at wiring an issue suite outside the read set; from then on the
  read set applies to every suite."

## D-1052 — The codec, the snapshot and `EnvelopeCipher` keep the structural parse; the reader dispatches each envelope first

- **Touches:**
  - §5.6, document fields row: "The codec's pre-pass … and sync decrypt parse through
    `parse_envelope`";
  - row 17 (`ASSUMED`): "`EnvelopeCipher` moves to `parse_envelope`";
  - row 18 (`ASSUMED`): a custom `Aead` "keeps today's single-AEAD path" in release A.
- **Built:**
  - The codec's `_parse_envelope` (`codec.py:132`) and the snapshot's `_open_ids`
    (`snapshot.py:321`, `:333`) still call `unpack_envelope`.
  - Every keyring opener dispatches before its key check, cache read or KMS call:
    `keyring.py:1090`, `:1109`, `:1231`, `:1303` and `:1509`, plus the frozen decryptor's open at
    `:308`.
  - `ensure_unwrapped` and `ensure_unwrapped_sync` dispatch the whole batch before the first key
    check (`keyring.py:1387`, `:1557`). `freeze_decryptor` dispatches its batch before the first
    cache read (`keyring.py:1759`, D-1058).
  - `EnvelopeCipher.decrypt` dispatches before its unwrap (`cipher.py:356`).
  - `parse_envelope` is public, and no reader in `src` calls it.
  - The closed table refuses a custom AEAD's own label with `unknown_suite`. A codec, snapshot or
    `EnvelopeCipher` that parsed through it would refuse the values a custom-AEAD reader wrote,
    and row 18 keeps those readable in release A.
  - The reader knows its AEAD and its policy, so dispatching there keeps §5.1's order: parse,
    policy, authorize, unwrap, open.
- **Evidence:**
  - Tests in `test_suite_dispatch.py::TestTheCodecAndTheSnapshot`:
    - `::test_the_codec_reads_rows_of_both_suites` (synchronous and asynchronous backends, inline
      and frozen);
    - `::test_the_codec_pre_pass_refuses_a_suite_outside_the_read_set`;
    - `::test_the_snapshot_reopens_a_run_sealed_under_the_other_suite`.
  - `::TestAKeyringUnderAPolicy::test_a_suite_outside_the_read_set_is_refused_before_any_key_check_or_kms_call`
    covers every opener on both backends. It records zero directory reads and zero unwraps. A
    permitted envelope ahead of the refused one in a batch is not unwrapped.
  - Each of these breaks failed a test:
    - dropping dispatch from any one opener;
    - checking a batch per envelope after its key check, in both pre-passes;
    - binding the wired AEAD in either fill.
- **Class:** `spec-gap`: §5.6 and row 17 conflict with row 18 in release A.
- **Action:** departed from §5.6's document fields and `EnvelopeCipher` rows, and from row 17's
  `EnvelopeCipher` clause. They move to P2, where row 18's refusal removes the conflict.
- **Proposed row:** amend row 17: "In release A the codec, the snapshot and `EnvelopeCipher` parse
  structurally and the reader dispatches. They move to `parse_envelope` with the custom-`Aead`
  refusal."

## D-1053 — `ParsedEnvelope` carries the v1 fields and the suite only

- **Touches:** §5.1, code shape: `key_namespace`, `wrap` and `associated_prefix`.
- **Built:**
  - `ParsedEnvelope` (`envelope.py:258`) holds `suite`, `key_id`, `key_version`, `nonce`,
    `wrapped_dek` and `ciphertext`.
  - `parse_envelope` (`envelope.py:287`) refuses a label outside the table with `unknown_suite`,
    without echoing the label. It reads whole values only. Stream readers map
    `v1_suite(header.alg, chunked=True)` on their own header, so `ChunkedHeader` is not folded in
    (§10 leaves that open).
  - `WrapScheme` and key namespaces are P2 and P3 types, and the code has neither yet. Giving them
    v1-only constants now would fix their names before row 4's review. Adding the fields later is
    additive.
- **Evidence:** in `test_suite_dispatch.py::TestParseEnvelope`:
  - `::test_a_fixture_parses_to_the_suite_its_label_names`;
  - `::test_a_label_outside_the_table_is_refused_without_echoing_it`, over a case variant, a custom
    label and an arbitrary string; neither the message nor the details carries the label.

  Mapping the label loosely failed both tests.
- **Class:** `spec-gap`: the code shape names P2 and P3 fields without saying which phase adds
  them.
- **Proposed row:** "`ParsedEnvelope` gains `key_namespace`, `wrap` and `associated_prefix` with v2."

## D-1054 — The write side issues the wired AEAD's v1 pair whatever the policy says

- **Touches:**
  - §5.1, write side: "Wiring refuses with `configuration` an issue set that holds two suites of
    one framing, or none for either";
  - row 22 (`ASSUMED`);
  - row 20 (`LOCKED`);
  - Release A.
- **Built:** nothing on the write side. A seal never reads the policy, so a keyring writes the
  same bytes with or without one. The issue-set refusal would refuse boots that work today, such
  as a policy whose issue set lists both AEADs, so it waits for P2. Row 20 holds: v1 stays the
  issue suite.
- **Evidence:**
  - `test_suite_dispatch.py::TestAKeyringWithNoPolicy::test_writes_the_fixture_bytes_with_a_policy_too`
    writes all eleven fixtures under a policy that reads both AEADs.
  - `test_envelope_v1_fixtures.py::test_the_keyring_writes_a_fixture_byte_for_byte` covers the
    ChaCha20-Poly1305 cases with a keyring wired with it and no policy.
- **Class:** `spec-gap`: §5.1 places the refusal in the format's design without phasing it, and
  §12 lists no issue-set work for P1.
- **Action:** moved to P2, together with D-1051's proposed refusal of an issue suite outside the
  read set.

## D-1055 — The data key's length is checked on seal, not on open, for v1

- **Touches:**
  - row 25 (`ASSUMED`): "checked against the suite on seal and on open";
  - row 2 (`LOCKED`).
- **Built:** nothing new.
  - Both framework AEADs already refuse a seal under a key that is not 32 bytes: AES-GCM at
    `ciphers.py:155`, and ChaCha20-Poly1305 through `cryptography`.
  - `AesGcmAead.open` deliberately accepts 16- and 24-byte keys, so values sealed under one keep
    opening (`ciphers.py:166`). An open-side check would refuse v1 values that row 2 keeps
    readable.
- **Evidence:**
  - the golden fixtures open on every path
    (`test_envelope_v1_fixtures.py::test_the_keyring_opens_a_whole_value_on_every_path`);
  - the AES-GCM open's documented behaviour, above.
- **Class:** `spec-gap`: row 25 conflicts with row 2 for v1.
- **Action:** followed the `LOCKED` row and departed from row 25 on open.
- **Proposed row:** amend row 25: "checked on seal for every suite, and on open for v2 suites."

## D-1056 — Cache keys and the read table keep the label as their suite part

- **Touches:** §12's prerequisite, RFC 0102 P1's `suite` cache key; row 3 (`LOCKED`).
- **Built:**
  - The decrypt and encrypt cache keys keep the AEAD label (`keyring.py:115`). The read table is
    keyed by label and framing (`cipher.py:165`).
  - The v1 table maps labels to suites one to one, and every key the read table holds is one of
    its rows. Every path dispatches before it looks a key up. So a label in a cache key always
    names exactly one suite the reader may open, and its cipher was bound with that suite's AEAD.
  - Keying by suite id would cost a table lookup on every read of the hot path, for no change in
    behaviour. v2 carries its suite code and keys by it.
  - The first build keyed the read table by suite id and ran `v1_suite` on every read. The perf
    A/B against `main` put the field batch decrypt at +13.75% (1,000 rows) and +14.34% (10,000
    rows), just under the 15% gate. Keying by label (`627ca9fe9`) cut each read to one lookup.
    The two runs after it measured +4% to +6% and +13% to +14% (Close-out).
- **Evidence:**
  - `test_keyring_scope.py::test_an_envelope_naming_another_suite_misses_the_cached_entry`, now
    with a real second suite under a policy;
  - `::test_an_unscoped_decrypt_still_checks_the_aad_and_the_suite`: the same wrapped key relabelled
    `chacha20-poly1305` raises `unknown_suite`.
- **Class:** `spec-gap`: RFC 0102 names a `suite` part without fixing its representation for v1.

## D-1057 — The custom-`Aead` warning is a log line when a reader is built, not a wiring finding

- **Touches:**
  - row 18 (`ASSUMED`): "warned at wiring in release A";
  - §5.1: "The wiring pass warns, naming the fix";
  - Release A.
- **Built:**
  - Building a reader (`Keyring`, `EnvelopeCipher`) over an AEAD the table does not know logs one
    warning (`cipher.py:135`). It names the class and the fix: wire `AesGcmAead` or
    `ChaCha20Poly1305Aead`, or propose the construction upstream.
  - The test for such an AEAD is `_catalogued_suite` (`cipher.py:56`), the same function
    `aead_storage_evidence` uses (`cipher.py:226`). So the reader that warns is exactly the one
    whose evidence names no suite and carries `unobservable` (D-851).
  - Such a reader opens only its own label, and a policy neither widens nor narrows that. Row 18
    keeps the path and reads it `unknown` under a policy; the assessment's `no_suite` finding is
    the backstop.
  - A class of the application's own that carries a framework label opens its own suite with its
    own instance. Any other suite is opened by the framework's instances (`cipher.py:43`), never
    by anything the application supplied.
  - A wiring finding was ruled out: a production posture refuses every finding no exemption names,
    so it would refuse boots that work today.
  - Evidence comes from the providers in the built `Deps`, and the warning from the reader when it
    is built, so both read the same over every wiring form.
- **Evidence:**
  - Tests in `test_suite_dispatch.py::TestAnUncataloguedAead`:
    - `::test_is_warned_about_once_per_reader_built`;
    - `::test_a_framework_aead_is_not_warned_about`;
    - `::test_keeps_its_single_aead_path` (a policy widens no read for it).
  - `::TestTheCryptoModule::test_an_uncatalogued_aead_reads_and_warns_the_same_however_it_is_wired`
    runs `from_modules`, `from_deps` and both mixed orders. Each yields the same evidence and one
    warning.
  - Removing the warning failed a test, and so did letting the custom path open any label.
- **Class:** `spec-gap`: row 18's "at wiring" has no channel under a production posture that warns
  without refusing.
- **Proposed row:** amend row 18: "warned by a log line when a reader is built in release A".

## D-1058 — The frozen decryptor checks its batch's suites before it reads the cache

- **Touches:** §5.1, read order: the policy step before "any cache lookup or KMS call"; row 3
  (`LOCKED`).
- **Built:**
  - `freeze_decryptor` dispatched nothing itself. It read the decrypt cache for every envelope it
    was given, which reorders the LRU and drops expired entries, and left the suite check to the
    frozen open.
  - No key could leak: every fill checks the suite first, so a refused label never has an entry,
    and the frozen open checks again.
  - It now checks the whole batch first (`keyring.py:1759`). Fixed in `67126f71b`. Raised by an
    independent review of the branch.
- **Evidence:** `test_suite_dispatch.py::TestAKeyringUnderAPolicy::test_a_suite_outside_the_read_set_is_refused_before_any_key_check_or_kms_call`
  freezes a batch holding a permitted envelope and a refused one, which raises `policy_denied`.
  It was red before the fix, and dropping the check fails it.
- **Class:** `drift`: §5.1 orders the policy step before any cache lookup.

## D-1059 — A keyring's AEAD and policy are fixed once it is built

- **Touches:** §5.1: "The keyring keeps one `Aead` per permitted suite, compiled at wiring";
  Unit 78's D-975 (a keyring's aliases are settable).
- **Built:**
  - `Keyring` is mutable, so its aliases can be set after construction (D-975).
  - Its dispatch is compiled from `aead` and `policy` when it is built. Reassigning either would
    have changed the write side alone and left reads on the old table: a keyring that cannot read
    its new writes.
  - Both fields now refuse assignment with attrs' `FrozenAttributeError` (`keyring.py:518`,
    `:550`). Nothing in `src` or `tests` assigned them.
  - Fixed in `67126f71b`. Raised by an independent review of the branch.
- **Evidence:** `test_suite_dispatch.py::TestAKeyringUnderAPolicy::test_its_aead_and_policy_are_fixed_once_built`.
  It was red before the fix, and unfreezing either field fails it.
- **Class:** `drift`: §5.1 compiles the read side at wiring, and the field stayed reassignable
  after it.

## Close-out: `LOCKED` rows

- **Row 1, honored.** No magic or version byte changes. v1 bytes stay what they were, and the
  fixtures pin them (`test_envelope_v1_fixtures.py`, 55 cases).
- **Row 2, honored.**
  - Every golden fixture opens on every reader path through its own AEAD's keyring with no
    policy.
  - The ChaCha20-Poly1305 fixtures also open through an AES-GCM keyring under a policy that reads
    them.
  - A policy refuses only another framework suite it leaves out of `read`. See D-1051 and D-1055.
- **Row 3, honored.**
  - Every opener dispatches on the suite parsed from its header before any key check, cache read
    or KMS call (D-1052, D-1058).
  - A failed open is never retried under another suite.
    `test_suite_dispatch.py::TestOneOpenPerValue::test_a_failed_open_is_never_retried_under_another_suite`
    instruments both framework AEADs. It sees one attempt per value, with that value's suite, for
    a good value, a tampered value of each suite, and a value relabelled with the other suite.
- **Row 4, not reached.** No v2 byte, writer or suite.
- **Row 20, honored.** The issue suite is the wired AEAD's v1 pair (D-1054).
- **Release A, honored.**
  - With no policy every reader behaves as before: `algorithm_mismatch` for the other AEAD.
  - A label outside the table now raises `unknown_suite` for a framework-AEAD reader (row 24). The
    changelog records it under Changed.
  - The custom-`Aead` case only warns.
  - No boot that worked is refused, and no keyring refuses its own writes (D-1051).
  - A policy without `suites`, `COMPATIBLE` among them, now lets a keyring read the other framework
    AEAD's values. That widening is the feature.

**Rows followed as written:**

- 2, 3 and 20;
- 17: the v1 functions keep their meaning, and `ensure_algorithm` stays exported and unchanged;
- 18: a single-AEAD path, `unknown` under a policy, no silent mapping;
- 24.

**Moved to a later phase:**

- the codec, the snapshot and `EnvelopeCipher` move to `parse_envelope` (D-1052, P2);
- the issue-set refusal, and with it the read set's reach over the wired suites (D-1054, D-1051,
  P2);
- the open-side key-length check for v2 suites (D-1055, P2);
- `ParsedEnvelope`'s v2 fields (D-1053, P2 and P3);
- the custom-`Aead` refusal (row 18, P2).

**Perf:** the keyring benchmarks (`tests/perf/test_forze_keyring_perf.py`), interleaved against `main`
over five rounds, median of per-run minimums, 15% gate. Every run passed.

- Field batch decrypt:
  - 1,000 rows: +13.11% (9.01 ms to 10.19 ms);
  - 10,000 rows: +14.30% (93.64 ms to 107.04 ms).

  These are on the final code. An earlier run after `627ca9fe9` measured +5.93% and +4.17%.
- Open hot path: +12.28% (2.5 µs to 2.8 µs).
- Seal hot path: +8.39%.
- The four steady-load scenarios: +9% to +11%.

The seal-side benchmarks run no read dispatch at all, yet they rose 8% to 11% in the same run. So
part of every number in that run is drift across the whole run, not this change. The dispatch
itself measures 0.12 µs a check with `timeit`. A sync codec read checks twice per value: once in
the row's pre-pass and once in the open. The batch decrypt sits closest to the gate. If it ever
trips, the open's check could be dropped on a cache hit, since a cached key exists only for a
suite that was already checked; that would undo D-1058's ordering for the open.

## D-1060 — The keyring's fixed fields stay off a generated `__setattr__`

- **Touches:** D-1059; the close-out's **Perf** paragraph, which read the rise across the seal-side
  benchmarks as drift across the run.
- **Built:**
  - The PR's perf gate failed field batch decrypt at +17.01% (1,000 rows) and +16.27% (10,000
    rows), and again on its re-run. The open hot path was +15.75%, below the gate's floor.
  - The cause was D-1059's fix, not dispatch. `on_setattr=attrs.setters.frozen` on two fields makes
    attrs generate a Python `__setattr__` for the whole class. So every counter write on the read
    and seal paths (`_n_dec_hits`, `_n_enc_hits` and the rest) went through it. A per-call count
    of the benchmark found 2,000 `__setattr__` calls per 1,000 rows, and no other new call. The
    seal-side rise in the close-out's run had the same cause.
  - `aead` and `policy` are now read-only properties over private fields `_aead` and `_policy`,
    whose init names stay `aead` and `policy`. Assignment raises `AttributeError`, and no field
    carries an `on_setattr` hook.
  - The sync pre-pass checks each envelope's label against `SuiteDispatch.whole_labels`, a set of
    the whole-value labels the reader opens. It calls `aead_for` only for a label outside that
    set, where `aead_for` always raises, and resolves an AEAD only on a cache miss. The open does
    the same. The read table is keyed by label for each framing.
  - Fixed in `9536a01c0`.
- **Evidence:**
  - The repo's gate, run locally against `main` (`gate_compare.py`, five interleaved rounds):
    - batch decrypt: +0.13% at 1,000 rows and −0.42% at 10,000 rows;
    - open hot path: −0.79%;
    - seal hot path: +0.20%.
  - `test_suite_dispatch.py::TestAKeyringUnderAPolicy::test_its_aead_and_policy_are_fixed_once_built`
    now expects `AttributeError`.
  - Four breaks, each failing at least one test in the crypto suites:
    - `whole_labels` admitting both framework labels;
    - the pre-pass skipping its check;
    - the open skipping its check;
    - a miss binding the wired AEAD instead of the suite's.
- **Class:** `drift`: D-1059's mechanism cost every keyring instance a slower attribute write, and
  the close-out misread the cost as noise. The drift count is now 3.

## D-1061 — Correction: D-1051 departs from `LOCKED` row 2

- **Corrects:** D-1051's **Action**, which says "Not a `LOCKED` conflict: row 2 guarantees
  readability while policy permits". That paraphrase leaves out row 2's sentence "Whether a
  deployment may read v1 is policy". D-1051 takes that authority away for the wired AEAD's own
  v1 suites: a policy whose read set leaves them out cannot refuse them in P1. That is a departure
  from a `LOCKED` row, not a reading of it. Do not rely on D-1051's classification.
- **Release A requirement relied on:** RFC 0098 §5.6 (Release plan), "Release A, compatible. Nothing a deployment
  stores changes, and every default stays", with its row 12: "No default changes silently".
  - Before this branch, a read set had no runtime effect (D-1051, `registry.py:267`), and a
    keyring always read its own AEAD's values.
  - Applying a read set to the wired suites in P1 would refuse reads that work today, under any
    policy that already declares `suites`, a report-mode one included. It would also refuse the
    keyring's own new writes, since the write side issues the wired pair whatever the policy says
    (D-1054).
  - Keeping those reads is what release A's "every default stays" asks of P1.
- **Built:** unchanged from D-1051 (`cipher.py::_read_table`). The read set governs only the other
  framework AEAD's suites.
- **Status:** halted on the `LOCKED` row and surfaced in the PR. The maintainer accepted the
  departure on 2026-12-07: in P1 the wired AEAD's suites open whatever the read set says. Row 2 is
  not changed. D-1051's proposed row is still only proposed: from P2, an issue suite outside the
  read set is refused at wiring, and the read set applies to every suite.
- **Class:** `drift` in the log's own reasoning, not in the code: D-1051's build is unchanged.

## D-1062 — Correction: a cache key's label names one suite only because the cache holds whole values

- **Corrects:** D-1056's **Built**, which says "The v1 table maps labels to suites one to one" and
  "a label in a cache key always names exactly one suite". A label names two v1 suites:
  `AES-256-GCM` is the label of a whole-value suite and of a chunked one, and so is
  `chacha20-poly1305`. The read table tells them apart by framing as well as by label
  (`cipher.py:180`). Do not read D-1056 as saying a label-only key is safe across both framings.
- **What holds:** both caches hold whole-value data keys only, so their framing is fixed and the
  label names one suite.
  - A decrypt-cache key is built from a whole-value envelope (`keyring.py:112`).
  - A chunked open unwraps its header's data key at every open and never reads the decrypt cache
    (`keyring.py:1246`, `:1318`).
  - A stream seal asks the KMS for a fresh data key and never reads the encrypt cache.
- **Constraint for later work:** a change that caches a chunked stream's data key must add the
  framing to the cache key, or key by suite id.
- **Built:** unchanged.
- **Class:** `drift` in the log's own reasoning, not in the code.

## Close-out: drift total

**Drift count: 5.** There are thirteen entries, D-1050 to D-1062. The first close-out counted 2
over D-1050 to D-1059, and D-1060 made it 3. The two corrections, D-1061 and D-1062, are `drift` in
the log's own reasoning, not in the code, which brings the total to 5.

---
