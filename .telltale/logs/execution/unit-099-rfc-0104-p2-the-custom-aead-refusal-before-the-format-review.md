# Unit 99 · RFC 0104 P2 — the custom-`Aead` refusal, before the format review (#1161)

Branch `feature/rfc0104-p2-custom-aead-refusal`, from `main` at `8a4ba0b2c`. This is the one item
of §12's P2 that needs nothing from the v2 layout: the last sentence of §5.1's custom-`Aead`
paragraph, "In release B (P2), the module refuses it at wiring". It replaces the warning that
Unit 80 built (D-1057, row 33) in the same place, and keeps naming the fix.

- building a reader (`Keyring`, `EnvelopeCipher`) over an AEAD whose label the v1 table does not
  know raises `configuration`, `core.crypto.aead_uncatalogued`; `CryptoDepsModule` refuses when
  it is called, since it builds its keyring then;
- the single-AEAD read path such a reader kept is removed;
- the changelog records the break under `Changed`, and the encryption and errors pages say it.

Nothing else from P2 is built. Row 4 (`LOCKED`) holds that no v2 writer and no v2 suite ships
before an independent review of the format, and that review has not happened. So there is no v2
reader or writer, no v2 fixture, no fuzz gate, no parity run and no spec page. The refusal reads
the AEAD's label through the v1 table, as the warning did, and needs nothing from v2.

**Drift count: 0.** Four entries, D-2000 to D-2003, all `spec-gap`.

## D-2000 — The refusal is raised where the warning was: when a reader is built

- **Touches:**
  - §5.1: "In release B (P2), the module refuses it at wiring";
  - row 18 (`ASSUMED`): "warned at wiring in release A and refused in release B", amended by
    row 33 (`ASSUMED`): the warning is "a log line when a reader is built", naming the class and
    the fix;
  - §9: "a refusal at wiring, with the fix in the message and in the changelog";
  - row 24 (`ASSUMED`), which lists the new codes and does not include this one.
- **Built:**
  - `SuiteDispatch.__attrs_post_init__` (`cipher.py:142`) raises `configuration`
    (`core.crypto.aead_uncatalogued`) where it logged the warning. The test is the warning's,
    `_catalogued_suite` (`cipher.py:56`). The message names the class and the fix: wire
    `AesGcmAead` or `ChaCha20Poly1305Aead`, or propose the construction upstream.
  - Every reader builds a dispatch: `Keyring` at `keyring.py:661`, `EnvelopeCipher` through its
    `_suites` factory. `CryptoDepsModule.__call__` builds its keyring first (`module.py:313`), so
    the module refuses when a deps registry calls it, as a module or as built `Deps`. A
    hand-built `Keyring` or `EnvelopeCipher` refuses too.
  - Refusing in `CryptoDepsModule.__attrs_post_init__` was not chosen. It would refuse the module
    only and leave hand-built readers on the old path. RFC 0108 P2 also edits that method.
  - The single-AEAD read path is removed: `_read_table` no longer returns `None`, `whole_labels`
    has no fallback, and `aead_for` has no `table is None` branch. No reader can hold such an
    AEAD any more.
  - The code is new because `core.crypto.unknown_suite` is documented as a `validation` code for
    a label read from input. This refusal is a `configuration` error raised at wiring.
  - `aead_storage_evidence` keeps its `unobservable` record for an AEAD outside the catalogue.
    Portability's `ArchiveSealer` reads no envelope and still reaches it (`_crypt.py:115`).
- **Evidence:**
  - `test_suite_dispatch.py::TestAnUncataloguedAead::test_is_refused_when_a_reader_is_built_naming_the_class_and_the_fix`:
    a keyring and an `EnvelopeCipher`, each with and without a policy.
  - `::TestTheCryptoModule::test_refuses_an_uncatalogued_aead_however_it_is_wired`: the four
    wiring shapes D-1057's test ran (`from_modules`, `from_deps` and both mixed orders).
  - `test_cipher.py::test_a_record_for_an_aead_outside_the_catalogue_names_no_suite` keeps the
    evidence branch covered, now called directly.
  - A break that returned instead of raising failed eight tests: the four reader cases and the
    four wiring shapes.
- **Class:** `spec-gap`: §5.1 places the refusal on "the module", while row 33 put the warning
  on the reader. Neither names a code.
- **Action:** decided. The refusal follows row 33's carrier, which reaches every wiring form.
- **Proposed row:** amend row 18, with row 33: "In release B, building a reader (`Keyring`,
  `EnvelopeCipher`) over an AEAD outside the catalogue raises `configuration`
  (`core.crypto.aead_uncatalogued`), naming the class and the fix. `CryptoDepsModule` refuses
  when it is called, since it builds its keyring then." Amend row 24: the new codes include
  `core.crypto.aead_uncatalogued`, a `configuration` error.

## D-2001 — The refusal reads the label, so a class carrying a framework label is not refused

- **Touches:**
  - §5.1: a custom `Aead` "writes its own `alg` string";
  - row 18 (`ASSUMED`): "A custom `Aead`";
  - D-1057: "A class of the application's own that carries a framework label opens its own
    suite with its own instance."
- **Built:**
  - The refusal keeps the warning's test, the label. A class whose `algorithm` is `AES-256-GCM`
    or `ChaCha20-Poly1305` builds a reader as before. This covers a wrapper that counts binds or
    opens (`test_keyring.py::_BindCountingAead`, `test_suite_dispatch.py::_OpenLog`).
  - Such a class writes a catalogued label. Dispatch opens its own suites with its own instance,
    and the other framework suites with the framework's (D-1057).
  - Refusing by class was not chosen. It would refuse every such wrapper, and no row says a
    wrapper differs from a construction of the application's own.
  - What stays: a class that carries a framework label but seals another construction writes
    values that a framework reader cannot open. The label is the application's claim, as it was
    under the warning.
- **Evidence:**
  - `test_suite_dispatch.py::TestAnUncataloguedAead::test_a_framework_aead_or_one_carrying_a_framework_label_is_not_refused`.
  - A break that refused every class but the two framework ones failed seven tests: that one,
    five in `test_keyring.py` (the bound-cipher cache and an AEAD without `bind`), and
    `test_suite_dispatch.py::TestOneOpenPerValue::test_a_failed_open_is_never_retried_under_another_suite`.
- **Class:** `spec-gap`: §5.1 defines a custom AEAD by the label it writes, and row 18 by the
  class. The two differ for a class that carries a framework label.
- **Action:** decided. The task turns the warning into a refusal, so its test is kept.
- **Proposed row:** "The refusal reads the AEAD's label. A class of the application's own whose
  label is a framework AEAD's builds a reader, and opens its own suites with its own instance."

## D-2002 — Row 29's issue-set refusal and row 30's move to `parse_envelope` are not built

- **Touches:**
  - row 29 (`ASSUMED`): "P2 refuses at wiring an issue suite outside the read set";
  - §5.1, write side: "Wiring refuses with `configuration` an issue set that holds two suites of
    one framing, or none for either", which D-1054 moved to P2;
  - row 30 (`ASSUMED`): the codec, the snapshot and `EnvelopeCipher` "move to `parse_envelope`
    with the custom-`Aead` refusal".
- **Found:** none of these needs the v2 layout either. Row 30 ties its move to this refusal.
- **Built:** none of them. This unit's scope is the refusal alone.
  - The read-set warning (`SuiteDispatch.__attrs_post_init__`) stays a warning.
  - The codec's `_parse_envelope` and the snapshot's `_open_ids` still call `unpack_envelope`.
    `EnvelopeCipher.decrypt` still dispatches on the label `unpack_envelope` returns.
  - Since every reader's label is now catalogued, `parse_envelope`'s closed table refuses
    exactly the labels dispatch refuses. The conflict D-1052 found is gone, so the move can land
    by itself.
- **Class:** `spec-gap`: §12 lists P2 as one review-gated phase. It does not separate the items
  that need the review from those that do not.
- **Action:** departed from row 30 (`ASSUMED`): its move does not land with the refusal. Two P2
  items need no review and remain: row 29's refusal with §5.1's issue-set checks, and row 30's
  move.
- **Proposed row:** "§12's P2 splits. The custom-`Aead` refusal, the issue-set refusal (row 29,
  §5.1's write side) and row 30's move to `parse_envelope` need nothing from the v2 layout. Each
  may ship before the review, on its own. Row 30's move follows the refusal."

## D-2003 — No release has shipped the warning yet

- **Touches:**
  - row 18 (`ASSUMED`): "The refusal is a breaking change, so it waits for a release of
    warnings";
  - §9: "a release of wiring warnings first, then a refusal at wiring";
  - RFC 0098 §5.6, release B: "a breaking change recorded as one after release A's warning".
- **Found:** Unit 80's `Deprecated` entry for the warning is still under `[Unreleased]`. The
  newest release is 0.28.0, of 2026-12-05 (`git tag`). `git tag --contains d8dc84261`, the
  commit of #1125, prints nothing. No released version has warned yet.
- **Built:** the refusal, with its own `Changed` entry marked **Breaking**. The `Deprecated`
  entry is left alone, because it belongs to the release that carries the warning.
- **Class:** `spec-gap`: the RFC orders the warning and the refusal by release. Release B phases
  are being built into the same `[Unreleased]` as release A's.
- **Action:** flagged. The order of merge and release is the maintainer's. Row 18 holds if this
  merges after a release that carries the warning. If it merges before, no release ever warns,
  and the `Deprecated` entry should be dropped so that `[Unreleased]` does not state both.

## Self-audit findings (2026-12-10)

A pass over the whole branch after the entries above, against `origin/main`. It found three
defects in this log, all fixed on the branch. The code and the docs had none.

- **D-2001 counted six failures for its break.** A re-run over the application, mock and kits
  suites counted seven: the entry left out its own test.
- **D-2000 did not name row 24,** which lists the RFC's new codes. The entry now touches it and
  proposes adding `core.crypto.aead_uncatalogued`.
- **D-2003 cited a changelog line** that this branch's own entry had moved. It cites `git tag`
  instead.

Patch coverage of the new source lines is 6 of 6 (`cipher.py` 5, `module.py` 1), over the
crypto contract, integration and execution suites. The unit suite gives 30,348 passed and 43
skipped. The integration tests for Vault transit, S3 encryption, Postgres document encryption
readers and portability field encryption give 26 passed. `just quality -s` is green, the docs
build reports no issues, and the RFC checker stays at its baseline of 53 problems and 45
warnings.

## Close-out: `LOCKED` rows

- **Row 4, honored by building none of it.** No v2 reader or writer, no v2 suite in the
  catalogue or in any preset, no v2 fixtures, no fuzz gate, no storage or document parity runs,
  no spec page. `git diff origin/main -- src tests | grep -i -E "fzev2|fzec2"` prints nothing.
  The refusal needs nothing from the v2 layout (D-2000).
- **Row 1, honored.** No magic or version byte changes. The golden fixtures in
  `tests/support/envelope_v1/` are untouched, and `test_envelope_v1_fixtures.py` passes.
- **Row 2, honored.** It covers envelopes "a framework AEAD wrote". The refusal reaches only
  AEADs outside the catalogue, and every golden fixture still opens on every reader path.
- **Row 3, honored.** With the single-AEAD path gone, every reader dispatches through the closed
  v1 table, and `aead_for` has one path. `TestOneOpenPerValue` passes unchanged.
- **Row 20, honored.** The write side is unchanged, and v1 stays the issue suite.

**Rows followed as written:** 18, refused in release B as a breaking change recorded in the
changelog (see D-2003 on the release order); 33, the refusal names the class and the fix, as the
warning did.

**Perf:** `aead_for` loses a branch on the read path. The keyring's `perf_gate` benchmarks
(`tests/perf/test_forze_keyring_perf.py`) ran against `main`'s `cipher.py` over five interleaved
rounds, and `gate_compare.py` compared the median of per-run minimums at a 15% gate. It passed:

- field batch decrypt: −2.74% at 1,000 rows (9.49 ms to 9.23 ms), −1.38% at 10,000 rows
  (97.44 ms to 96.09 ms);
- open hot path: −3.29%;
- seal hot path: −2.66%.

## Close-out: drift total

**Drift count: 0.** Four entries, D-2000 to D-2003, all `spec-gap`.
