# Unit 72 · RFC 0101 P1 — ML-DSA primitives, the native self-test and the cryptography floor (#1111)

Branch `feat/mldsa-primitives`, PR #1111. §12's P1: the `cryptography>=50` floor (§5.1, row 4,
which the maintainer accepted on 2026-12-06), `forze/base/crypto/mldsa.py` (§5.2),
`forze/base/crypto/selftest.py` (§5.4), the four codes (§5.6), the vendored ACVP vectors and the §6
suites, the floor CI leg (§5.7) and the §7 pages. P2's SLH-DSA evaluation is not started. No ML-KEM
wrapper is built and nothing public returns a KEM shared secret (row 10): the self-test and the
known-answer tests call pyca's `mlkem` directly. Row 13 is not reached, since no component wires a
primitive yet. The size table holds FIPS 204's literal values, as §5.2's table does. RFC 0100 P1
(#1101) merged on main mid-build and catalogues no ML-DSA suite, so there were no descriptor
parameters to compare it with (D-802). No `LOCKED` row was departed from.

**Drift count: 0.** Eleven entries, D-800 to D-810: one `discovery`, ten `spec-gap`. D-800 is the
discovery: the ML-KEM vectors §5.5 names cannot all be checked against pyca. Its decapsulation keys
load only in seed form, and its `encapsulate()` takes no message, so there is no encapsulation known
answer. D-802 is the one that leaves a row unmet as written: row 7's table cannot equal RFC 0100's
descriptors while none exist. Only the floor commit is breaking. Forty-nine deliberate breaks each failed
a test:

- 48 in a harness: 25 of the wrappers, 4 of the cross-implementation check, 12 of the self-test and
  7 of the vectors and their selection;
- 1 of the floor guard.

Three findings came out of that work:

- `test_a_backend_that_accepts_a_modified_input_is_failed` first passed with both of its checks
  removed. Each double looked up the class it was standing in for from the module the test had
  patched, so it called itself, and the self-test read the `RecursionError` as `failed`. The doubles
  now take the real classes when the test module is imported.
- The loader half of `test_construction_is_refused_unless_the_self_test_passed` was rewritten before
  the first harness run. Reading showed that the post-init gate refuses after a real load, so deleting
  the loaders' own gate would have stayed green. The loaders now meet a backend that refuses.
- One break first read as a miss because Python loaded the previous break's bytecode: same file
  size, same second. The harness now clears bytecode before each run, and all 48 are red.

## D-800 — ML-KEM decapsulation answers come from the seed-format set; encapsulation has none

- **Touches:** §5.5 ("ML-KEM key generation and encapsulation/decapsulation, including the
  decapsulation cases for modified ciphertexts"); row 14 (`ASSUMED`).
- **Built:** the base `ML-KEM-encapDecap-FIPS203` set gives decapsulation keys only in expanded form,
  and pyca loads only the 64-byte seed `d‖z`. The vendored decapsulation cases come from the `-tr1`
  revision's seed-format groups instead: two per reason for ML-KEM-768 and 1024, across "valid
  decapsulation", "modified ciphertext" and "decrypt pass decapsulation fail", twelve in all. Each
  is checked byte for byte. The encapsulation vectors fix the message `m`. pyca's `encapsulate()`
  draws its own `m` and takes none, so encapsulation is checked by round trip only, in the
  self-test and in the tests.
- **Evidence:** `test_mlkem_kat.py::test_decapsulation_gives_the_known_secret`,
  `test_a_seed_generates_the_known_encapsulation_key` (ten cases),
  `test_the_decapsulation_vectors_cover_modified_ciphertexts`. A flipped `k`, a flipped `ek` and a
  re-pull without the modified-ciphertext cases each fail.
- **Class:** `discovery`.
- **Proposed row:** 14 amendment `ASSUMED`: ML-KEM decapsulation answers come from seed-format
  vectors, and encapsulation is checked by round trip, since pyca takes no `m`.

## D-801 — The ML-DSA verification subset: two interfaces, no prehash, through the wrappers

- **Touches:** §5.5 ("with and without context and in the external-mu interface where the vectors
  carry it"); §6 Primitive KAT; rows 3 and 14.
- **Built:**
  - **Groups vendored.** From `ML-DSA-sigVer-FIPS204`, the external pure interface and the internal
    interface with `externalMu`. The prehash groups (HashML-DSA, which row 3 excludes) and the
    internal groups over a raw message (an operation forze does not offer) are skipped.
  - **Selection.** Per group, the shortest message of each reason, plus the shortest
    empty-context test if none was picked. That gives 32 tests: 6 accept and 26 refuse, across
    five reasons, three with an empty context.
  - **Through the wrappers.** Verification runs through `MlDsaVerifyingKey.from_public_bytes` and
    `verify`/`verify_mu`, so a refusal must come out as `signature_invalid`. Key generation runs
    through `MlDsaSigningKey.from_seed(...).verifying_key().public_bytes()`, with `seed()` round
    tripping.
  - **Provenance.** `tests/support/acvp.py` records the ACVP commit, the selection and each
    upstream file's digest, and `repull(COMMIT)` writes the four files again byte for byte.
- **Evidence:** `test_mldsa_kat.py::test_verification_gives_the_known_verdict`,
  `test_a_seed_generates_the_known_public_key`,
  `test_the_verification_vectors_cover_both_interfaces_and_an_empty_context`. Each of the
  following fails it: a flipped verdict, a flipped `pk`, a `verify` or `verify_mu` that swallows a
  refusal, a `verify` that drops the context, or a re-pull without the empty-context case. Running
  the re-pull over a local copy of the upstream files reproduced all four digests.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-802 — The size table equals FIPS 204: RFC 0100's catalogue has no ML-DSA suite

- **Touches:** row 7 (`ASSUMED`: "from a size table equal to RFC 0100's descriptor parameters");
  §5.2; §12 ("it needs only RFC 0100's names for the size table").
- **Built:** `_SIZES` gives (public key, signature) as (1312, 2420), (1952, 3309) and (2592, 4627)
  for ML-DSA-44, 65 and 87. The seed is 32 bytes, mu is 64, and a context is at most 255. These
  are FIPS 204's values and §5.2's table. RFC 0100 P1 merged on main as 27906c188 during this
  build. Its `SUITE_CATALOGUE` holds AEAD, key-wrapping and TLS-group suites, and ML-DSA appears
  there only as the `PQ_SIGNATURE` property, so there are no descriptor parameters to equal. The
  branch does not merge main, because nothing here needs its names.
- **Evidence:** `test_mldsa.py::test_every_size_is_refused_before_the_native_call` reads the
  table. Every vendored public key loads through the size check, and every accepting vector's
  signature passes it.
- **Class:** `spec-gap`.
- **Proposed row:** 7 amendment `ASSUMED`: the table equals FIPS 204. When RFC 0107 catalogues
  its ML-DSA suites, a test compares their parameters with it.

## D-803 — Every construction path runs `ensure_native`

- **Touches:** §5.2 ("`generate`, `from_seed` and `from_public_bytes` call
  `ensure_native(parameter_set)`").
- **Built:** both keys' `__attrs_post_init__` check that the pyca key belongs to the declared
  parameter set (`key_invalid`), then call `ensure_native`. So `MlDsaSigningKey(ps, key=...)` and
  `verifying_key()` are gated too, not only the three loaders. The loaders also call it before the
  native load, so a build that refuses the operation reports `native_unsupported`, not the
  backend's exception.
- **Evidence:** `test_construction_is_refused_unless_the_self_test_passed`, whose loaders meet a
  backend double that raises `UnsupportedAlgorithm`. It fails without the post-init gate and
  without the loaders' gate.
  `test_a_key_of_another_parameter_set_is_refused_at_construction` fails without the type check.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-804 — Two refusals §5.6's table does not name

- **Touches:** §5.6; row 16 (`ASSUMED`).
- **Built:**
  - **Unknown parameter set.** A string outside the three, from a caller past the type checker, is
    `key_invalid`, since the parameter set decides which key bytes are valid.
  - **Long context in `mu_hasher`.** A context over 255 bytes is `pq_argument_invalid`. The
    method is on the verifying key, but computing mu is not a verification, and the signing side
    refuses the same context with the same code.
  - **Long context in `verify`.** It stays `signature_invalid`, as "any verification failure"
    says.
- **Evidence:** `test_an_unknown_parameter_set_is_refused`,
  `test_every_size_is_refused_before_the_native_call`.
- **Class:** `spec-gap`.
- **Proposed row:** 16 amendment `ASSUMED`: an unknown parameter set is `key_invalid`, and an
  over-long context given to `mu_hasher` is `pq_argument_invalid`.

## D-805 — A signing key refuses copying as well as pickling

- **Touches:** row 9 (`ASSUMED`: "refuse pickling"); §5.2.
- **Built:** `__getstate__` raises `TypeError` naming `seed()` as the way out. `copy.copy` and
  `copy.deepcopy` go through the same protocol, so they raise too. That is kept: a copy is a
  second object holding the private key, and the seed export is the one intended route.
- **Evidence:** `test_a_signing_key_is_never_pickled_or_copied` fails once `__getstate__` is gone.
- **Class:** `spec-gap`.
- **Proposed row:** 9 amendment `ASSUMED`: a signing key refuses pickling and copying.

## D-806 — The self-test's report, a missing module, and its per-process memo

- **Touches:** §5.4; rows 2, 11 and 12.
- **Built:**
  - **Read-only report.** `NativeSelfTest.results` is a `MappingProxyType`, so a caller cannot
    change a status in the per-process result.
  - **Missing module.** A missing `mlkem` or `mldsa` module (`ImportError`) is `unsupported`, as
    the missing attribute §5.4 names is.
  - **Unknown primitive.** `ensure_native` reads a primitive absent from the results as
    `unsupported`.
  - **Order.** The checks run in §5.4's order, and the first failure decides.
  - **The memo in tests.** The result is held per process, so a test that arms a double before
    the first `ensure_native` leaves that double's verdict for every later test in its worker. The
    wrapper tests run the self-test before arming, and the self-test tests clear it before and
    after.
- **Evidence:** `test_selftest.py`:
  - `test_the_report_cannot_be_changed_by_a_caller`
  - `test_a_missing_module_is_unsupported`
  - `test_a_missing_attribute_is_unsupported`
  - `test_a_refused_operation_is_unsupported`
  - `test_a_wrong_known_answer_is_failed`
  - `test_a_backend_that_accepts_a_modified_input_is_failed`
  - `test_the_checks_run_once_per_process`
  - `test_importing_the_crypto_package_runs_no_check`, whose subprocess imports with every key
    class armed and records no call and no cache miss.

  Each fails against its break: an exception class dropped from the `unsupported` mapping, the
  digest comparison removed, the tamper check removed, the memo removed, or a check run at import.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-807 — No `forze crypto doctor` yet: the docs point at `native_self_test()`

- **Touches:** §7 (`installation.md`: "which `forze crypto doctor` reports"); §5.4; §9; row 11.
- **Built:** RFC 0099 P1 shipped the census, and main has no doctor command. `installation.md`
  says an OpenSSL older than 3.5 can lack the primitives even at 50, and links
  `encryption.md`'s "Checking the backend", which shows `native_self_test()` and `ensure_native()`
  and the three statuses. When the doctor ships, it calls `native_self_test()` and the page can
  name it.
- **Evidence:** `git grep "crypto doctor" origin/main -- src` finds nothing.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-808 — The floor leg is a leg of `python-compat`, with a guard against drift

- **Touches:** §5.7 ("One job on 3.13"); row 15 (`ASSUMED`).
- **Built:**
  - **The leg.** A matrix `include` of `python: "3.13"`, `cryptography: "50.0.0"`. A base
    dimension `cryptography: ["locked"]` makes the include add a leg rather than amend the 3.13
    one.
  - **Its steps.** The leg installs the floor and checks the installed version. The type check and
    the unit tests then use `uv run --no-sync`, since a plain `uv run` syncs the lock back and
    would undo the install.
  - **Gating.** As a `python-compat` leg, it is under `required-ci`.
  - **The guard.** `test_ci_matrix_guard.py::test_the_cryptography_floor_leg_installs_the_declared_floor`
    compares the leg's version with `pyproject.toml`'s floor.
- **Evidence:**
  - The guard fails with the floor raised to 51.
  - Locally at cryptography 50.0.0 (OpenSSL 4.0.1, Python 3.13.5), the crypto suites, the census
    guard and the CI guard give 211 passed and one skip, the cross-implementation module.
  - The whole unit suite at 50.0.0 gives 27,755 passed, 37 skipped and 2 failed, neither through
    `cryptography`. One is a float32 case: Python 3.13.5's `struct` packs 3.5e38 to infinity where
    3.14 raises. The other is a timing test that passed on rerun.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-809 — The cross-implementation check is a weekly workflow over all three parameter sets

- **Touches:** §6 Cross-implementation ("scheduled, optional extra installed in the job only:
  pyca ML-DSA-65 signatures verify in PyCryptodome and back").
- **Built:**
  - **The workflow.** `.github/workflows/crypto-interop.yml` runs Mondays at 05:00 UTC and on
    demand. It installs `pycryptodome>=4.7` over the locked environment and fails if
    `Crypto.PublicKey.MLDSA` does not import, so a release without ML-DSA cannot turn the run into
    a skip.
  - **Elsewhere.** The module is a skip. The lock's PyCryptodome, 3.23.0 through minio, has no
    ML-DSA.
  - **Not an extra.** No extra is declared, since it would add PyCryptodome to the lock's
    resolution for one scheduled job.
  - **Coverage.** ML-DSA-44, 65 and 87: one seed gives one public key, signatures verify both ways
    with and without a context, and one message gives one mu.
- **Evidence:** 18 passed in a venv with PyCryptodome 4.7.0 and cryptography 50.0.0. Each of
  these fails it: an altered public key, a `sign` or `verify` that drops the context, or a
  `mu_hasher` that drops it.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-810 — The drafted names ship, imported from their modules

- **Touches:** row 23 (`OPEN`); row 6.
- **Built:**
  - **The names.** `MlDsaSigningKey`, `MlDsaVerifyingKey`, `MlDsaMuHasher`, `NativeSelfTest`,
    `native_self_test` and `ensure_native` keep the RFC's names.
  - **Alongside them.** `MlDsaParameterSet`, `NativePrimitive`, `NativeStatus`, `SEED_SIZE`,
    `MU_SIZE` and `MAX_CONTEXT_SIZE`.
  - **No re-export.** None is re-exported from `forze.base.crypto`, as `AesGcmAead` is. A
    package-level name is the harder one to change, and row 23 settles at P1 review, so callers
    import from `forze.base.crypto.mldsa` and `forze.base.crypto.selftest`.
- **Evidence:** `src/forze/base/crypto/__init__.py` is unchanged.
- **Class:** `spec-gap` (an `OPEN` row decided for P1).
- **Proposed row:** none. Row 23 stays `OPEN` for P1 review.

## Close-out: `LOCKED` rows

- **Row 1, held.**
  - **No implementation of its own.** Neither module implements, patches or registers anything.
  - **pyca only.** Every operation is a pyca call.
  - **No algorithm from data.** The parameter set is one of three literals mapped to fixed pyca
    classes, and anything else is refused.
  - **Doubles stay in tests.** Monkeypatching happens only there.
- **Row 2, held.**
  - **Running decides.** Capability is decided by running the §5.4 checks. No version or import
    check stands in for one: an import or attribute error is read as `unsupported`, never as
    available.
  - **Only `passed` passes.** `ensure_native` raises unless the status is `passed`.
- **Row 3, held.** `sign`, `sign_mu`, `verify`, `verify_mu` and `mu_hasher` are separate methods,
  with no prehash or boolean switch and no HashML-DSA. The prehash vectors are not vendored.
- **Row 4, held.**
  - **The floor.** `cryptography>=50` lands in its own breaking commit, with a `BREAKING CHANGE:`
    footer and a **Breaking** changelog entry naming the upgrade.
  - **The lock.** It stays at 50.0.2.
  - **Tested at the floor.** The floor leg runs the unit suite at 50.0.0, and it was run locally
    (D-808).

## Self-audit findings (2026-12-06)

A pass over the whole branch after the entries above. It found four defects, all fixed on the
branch.

- **Two refusals had no test.** Patch coverage of the new source was 97%: 197 of 203 lines. The
  six uncovered lines were the `key_invalid` mapping of a load the backend refuses and the
  self-test's `failed` branch for an unexpected error. The second is the branch the recursing
  doubles had been reaching by accident. Both now have tests, which break three ways in the
  harness, and coverage is 203 of 203.
- **The floor's changelog entry named 49's feature as 50's.** Signing over an external mu came in
  49; what 50 adds is computing that mu incrementally. The entry now says so.
- **The changelog said `ensure_native()` reports.** It refuses; `native_self_test()` reports.
- **`errors.md` left out three facts.** It did not list `mu_hasher()` under
  `pq_argument_invalid`, or a key of another parameter set under `key_invalid`. It also said every
  message names the parameter set, which the fixed `signature_invalid` message does not.

Still open:

- **The first self-test can run twice.** Two threads making the first call at once may both run
  the checks. `functools.cache` keeps one result, and the checks have no side effects.
- **A finalized hasher raises pyca's own error.** Updating or finalizing an `MlDsaMuHasher` a
  second time raises `AlreadyFinalized`, not a forze error.

---
