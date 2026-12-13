# Unit 75 · RFC 0100 P1 follow-up — the keyring reports its evidence (#1116)

Branch `feat/keyring-crypto-evidence`, PR #1116, after #1108 and #1112. These are the P1 pieces Unit 73
moved until #1108 had rewritten `keyring.py` (D-831, D-852). `Keyring.crypto_evidence()` reports
the keyring's two records and passes on its key backend's. `EnvelopeCipher.crypto_evidence()`
reports a record for its own AEAD and passes on its backend's. `CryptoDepsModule` reports no
evidence of its own any more, so a storage requirement reads the same over the module and over the
`Deps` it builds, and the test that pinned the refusal over built `Deps` is inverted. Records come
only from the providers the store kept, which a test now pins over built `Deps`. The posture and
KMS pages drop the advice to give the runtime the module, and #1112's unreleased changelog entry is
revised rather than joined by a second. `key_wrap` stays out of `REPORTED_PURPOSES` (D-894). Row
32 (`OPEN`) is decided for two names (D-893, D-897). No `LOCKED` row was departed from.

**Drift count: 1.** Five entries, D-890 to D-894: three `spec-gap`, one `discovery`, one `drift`.
D-890 builds the row 12 amendment D-852 proposed. D-891 names the helper both holders share.
D-892 records that a backend registered beside a keyring holding it is reported twice. D-893 has
the envelope cipher report its own AEAD and names that record. The drift is D-894: row 36's P1 set
includes `key_wrap`, and it stays out, because the portability archive sealer holds a key backend
that no registry polls. That carries D-831's departure forward for a different reason. Thirteen
deliberate breaks, one per behaviour, were each committed first and restored with
`git checkout --`, and each failed a test. On an earlier pass of this branch, one break survived
until a test pinned it: the keyring reading data-key sizes from records of any purpose (D-890).
Every new test function failed before its change or under a break.

**Drift count: 3.** Nine entries, D-890 to D-898: four `spec-gap`, two `discovery`, three
`drift`. D-895 to D-898 came from a review of the branch. The two new drifts were defects, both
fixed on the branch. A backend whose report held no `key_wrap` record got no presence record
(D-895). Two checks compared purposes by identity where `assess` compares by value (D-896). A
registered archive sealer now reports its AEAD and its backend (D-897), which narrows D-894 to a
sealer that is not registered. The shared `crypto.kms` component is left for a follow-up (D-898).
The fixes added seven breaks, each committed first and restored with `git checkout --`, and each
failed a test.

## D-890 — The keyring reports its own records, and the module none

- **Touches:** §5.6's reporter table (the keyring's records and the presence record from
  `CryptoDepsModule`) and its code block (`crypto_evidence()` on the module, "for components that
  cannot speak"); row 12 (`ASSUMED`) and D-852's proposed amendment; row 13 (`ASSUMED`): the
  presence record.
- **Built:** `Keyring.crypto_evidence()` returns `crypto.keyring/fzev1` and `/fzec1`. Each names
  the suite of the keyring's AEAD and carries every data-key size the backend reports in a
  `key_wrap` record. They are followed by the backend's own records, or by the presence record when
  the backend reports nothing. The logic moved unchanged from the module, which no longer has
  `crypto_evidence()`. With the keyring reporting, the module's records would describe the same
  keyring a second time, and would go on describing it after another registration replaced it.
  The registry polls the keyring as a provider, so only the keyring the store kept reports, whether
  the runtime is given the module or the `Deps` it builds.
- **Evidence:**
  - `test_crypto_assurance_wiring.py::TestTheFreezeCollectsEvidence::test_a_storage_requirement_reads_the_same_over_the_module_and_its_built_deps`
    is inverted from `test_keyring_evidence_comes_from_the_module_until_the_keyring_reports`.
    Built `Deps` read `unknown`/`no_reporter` before the change.
  - `::test_built_deps_report_the_keyring_that_was_kept`: a fallback keyring over a mock backend
    loses to a keyring over `LocalKeyManagement` with ChaCha20-Poly1305, and only the kept
    keyring's records appear.
  - `::test_a_key_backend_held_only_by_a_cipher_is_judged[keyring]`.
  - The module's two record tests moved to `test_keyring_evidence.py`.
  - Breaks: each of these failed a test: dropping the backend's records, dropping the keyring's
    own, ignoring the AEAD's suite, and letting a displaced registration win.
  - Reading sizes from records of any purpose survived on the first pass. The purpose filter came
    from Unit 73 without a test, and it failed once
    `test_keyring_evidence.py::test_data_key_sizes_come_from_the_backend_s_key_wrap_records_only`
    pinned it.
- **Class:** `spec-gap`: as in D-852, §5.6 puts the records on the module without saying who
  reports over built `Deps`. The keyring now reports what its own configuration covers.
- **Proposed row:** 12 amendment `ASSUMED` — a component reports its own evidence where its own
  configuration suffices, the keyring included; `CryptoDepsModule` reports none.

## D-891 — `key_backend_evidence` passes a held backend's records on

- **Touches:** row 13 (`ASSUMED`): the presence record; row 32 (`OPEN`): final public names.
- **Built:** `key_backend_evidence(kms)`, exported from `forze.application.contracts.crypto`,
  returns the backend's records, or the presence record when it reports nothing. `Keyring` and
  `EnvelopeCipher` both call it. A backend counts as reporting only when its `crypto_evidence` is a
  bound method, the same check the registry's `_declares` applies to a provider. A field holding a
  callable therefore gets the presence record instead of being called. The function is public so
  that an application's own component holding a backend can report the same way, as the KMS page
  says.
- **Evidence:** `test_keyring_evidence.py::test_a_backend_that_reports_nothing_is_reported_present_and_unobservable[silent]`
  and `[field]`. Breaks returning nothing for a silent backend and calling any callable each failed
  a test.
- **Class:** `spec-gap`: the RFC names no helper. This adds a public name beside Unit 73's two.

## D-892 — A backend registered beside a keyring holding it reports twice

- **Touches:** row 12 (`ASSUMED`); row 17 (`ASSUMED`): `assess` judges every record, duplicates
  included, and collapses identical findings.
- **Built:** `CryptoDepsModule` registers the backend under `KeyManagementDepKey` and also the
  keyring that holds it. Both report the backend's records, so `crypto_assessment.evidence` lists
  them twice. Each copy is judged, and the identical findings collapse to one, both in the
  assessment and in the posture findings. De-duplicating records was rejected: the two copies
  differ in `observed_at`, and nothing that reads the assessment needs them unique.
- **Evidence:** `TestTheFreezeCollectsEvidence::test_a_backend_registered_beside_a_keyring_holding_it_yields_one_finding`.
  A break keeping `assess`'s findings in a list instead of a set failed it.
- **Class:** `discovery`.

## D-893 — The envelope cipher reports its own AEAD as `crypto.envelope/fzev1`

- **Touches:** row 32 (`OPEN`): final public names, decided here for one component name; §5.6's
  reporter table, which has no row for `EnvelopeCipher`; D-831.
- **Built:** `EnvelopeCipher.aead` is a field, so the cipher's AEAD is configured, not fixed. Had
  the cipher only passed on its backend's records, a keyring's passing records could satisfy a
  storage requirement while the cipher's AEAD was never judged. The cipher now reports
  `crypto.envelope/fzev1` (`aead_storage`, the AEAD's whole-value suite), then its backend's
  records. The name follows the keyring's `crypto.keyring/<format>` pattern; `fzev1` is the only
  format `pack_envelope` writes. Both holders build these records with one helper,
  `aead_storage_evidence` in `contracts/crypto/cipher.py`. It is not exported from the package,
  and it carries the suite, every data-key size and the `unobservable` limitation for an AEAD
  outside the catalogue, as D-890's records do.
- **Evidence:**
  - `test_cipher.py::test_it_reports_its_own_aead_then_its_key_backend_s_evidence`.
  - `::test_its_aead_record_names_the_aead_s_suite[chacha]` and `[uncatalogued]`.
  - `TestTheFreezeCollectsEvidence::test_an_envelope_cipher_s_aead_is_judged_beside_a_keyring_s`:
    an uncatalogued AEAD in the cipher reads `unknown` while the keyring's records pass. Before
    the change this boot was not refused.
  - Breaks: each of these failed a test: dropping the cipher's record, naming the chunked suite,
    dropping the backend's records, and dropping the limitation.
- **Class:** `spec-gap`.

## D-894 — `key_wrap` stays out of `REPORTED_PURPOSES` until every archive sealer is judged

- **Touches:** row 36 (`ASSUMED`): P1's set is `key_wrap` and `kem`, and a purpose joins only when
  every framework component using it reports; D-831 and its proposed amendment.
- **Built:** `REPORTED_PURPOSES` is still `{kem}`. The keyring, the envelope cipher and a
  registered archive sealer now pass on their backend's records (D-897). But the portability
  archive sealer, `forze_kits`' `ArchiveSealer`, is normally built by hand and passed to the export
  and import calls, and no registry polls a sealer that is not registered. So `key_wrap` joins when
  a sealer that is not registered is also judged. Until then, a `key_wrap` requirement that no
  record matches reads `unknown`/`no_reporter`. D-831 counted the keyring and the envelope cipher
  as the components that hold a backend; the sealer, found while building this unit, is a third.
- **Evidence:** `test_crypto_assurance_wiring.py::TestTheFreezeCollectsEvidence::test_a_key_wrap_requirement_nothing_matches_reads_unknown`;
  `test_assurance.py::TestMatching::test_reported_purposes_are_curated_per_release` still pins
  `{kem}`. A break adding `key_wrap` to the set failed both.
  `src/forze_kits/integrations/portability/_crypt.py` (`ArchiveSealer.kms`).
- **Class:** `drift`: row 36 puts `key_wrap` in P1's set, and P1 closes without it.
- **Proposed row:** 36 amendment `ASSUMED` — `key_wrap` joins `REPORTED_PURPOSES` when an archive
  sealer that is not registered in `Deps` is judged too, as a registered one is.

## D-895 — A backend whose report holds no `key_wrap` record is reported present

- **Touches:** row 13 (`ASSUMED`): a wired component that cannot describe itself gets a presence
  record and reads `unknown` under every requirement it matches; §5.6's row for a key backend that
  reports nothing; D-891.
- **Built:** `key_backend_evidence` gave the presence record only to a backend with no
  `crypto_evidence` method. A backend whose method returned no record, or no `key_wrap` record,
  passed on nothing about key wrapping, so a `key_wrap` requirement was decided by other
  components' records alone. The helper now adds the presence record whenever the backend's report
  holds no `key_wrap` record, after whatever the backend does report. It compares the purpose by
  value (D-896). The KMS page says so.
- **Evidence:**
  - `test_keyring_evidence.py::test_a_backend_that_reports_nothing_is_reported_present_and_unobservable[no-record]`
    and `::test_a_backend_reporting_no_key_wrap_record_is_reported_present_beside_its_records`
    both failed before the fix.
  - The review's probe put a keyring over a backend whose report is empty beside an envelope
    cipher over a backend reporting `remote` custody. A requirement for `remote` custody passed
    before the fix. After it, the requirement reads `unknown`/`custody_unknown`, which enforce
    mode escalates.
  - Breaks: restoring the old rule, a presence record only for a backend with no method, failed
    both tests.
- Raised by a review of the branch.
- **Class:** `drift`: row 13 and §5.6 promise the presence record to a backend that reports
  nothing, and D-891 built it only for a backend with no method.

## D-896 — Purposes are compared by value

- **Touches:** §5.6's keyring row (`parameters={"key": n}` when the backend reports its data-key
  size); `CryptoRequirement.permitted_suites` (a suite of another purpose is never permitted);
  row 17 (`ASSUMED`): `assess` matches a record when the purposes are equal.
- **Built:** `CryptoEvidence` and `CryptoRequirement` accept a purpose as its plain text, and
  `assess` matches by value. Two checks compared purposes by identity:
  - the data-key size filter, which came from Unit 73 and now lives in `aead_storage_evidence`;
  - `_judge`'s check that each judged suite has the requirement's purpose, from Unit 67.

  So a backend's `key_wrap` record named in text matched requirements but gave the keyring no
  data-key size. And a requirement naming its purpose in text read a catalogued suite as one of
  another purpose. Both checks now compare by value, and no other comparison by identity on a
  purpose is left in `src`. Normalizing the field at construction was rejected as the larger
  change: converters on two classes, against two comparisons.
- **Evidence:**
  - `test_keyring_evidence.py::test_a_key_wrap_purpose_given_as_text_carries_its_data_key_size`
    and `test_assurance.py::TestMatching::test_a_purpose_given_as_its_text_judges_like_the_member`
    both failed before the fix.
  - The review's probe used a backend whose text record reports 16-byte data keys. A storage
    requirement passed before the fix. After it, the requirement fails with `parameter_mismatch`,
    as it does for the enum member.
  - Breaks: comparing by identity at each of the two sites, and in D-895's presence check, each
    failed a test.
- Raised by a review of the branch.
- **Class:** `drift`: §5.6 carries the backend's size into the keyring's records, and a suite of
  the requirement's own purpose is permitted. Both held only for the enum member.

## D-897 — A registered archive sealer reports its AEAD and its backend

- **Touches:** §5.6's reporter table, which has no row for the sealer; row 12 (`ASSUMED`); row 32
  (`OPEN`): final public names, decided here for one more component name; D-893, D-894.
- **Built:**
  - `ArchiveSealer.crypto_evidence()` reports `crypto.archive/fzec1` for its AEAD, built with
    `aead_storage_evidence`, then `key_backend_evidence(self.kms)`. `fzec1` is the chunked format
    the sealer seals every data file and blob in.
  - `ArchiveSealer.posture_findings()` passes on the backend's posture findings, as the keyring's
    and the envelope cipher's do.
  - The name follows `crypto.envelope/fzev1`.
  - How a sealer is obtained: it is built by hand, as `ArchiveSealer(kms=..., key_ref=...)`, and
    passed as an argument to `export_archive`, `import_archive` or the exporter and importer
    classes. No dep key registers one, and the portability page shows it passed as `sealer=`. So
    it reports only when an application registers it in `Deps` itself.
  - The posture and portability pages say so.
- **Evidence:**
  - `test_portability_encryption.py::test_a_sealer_reports_its_aead_and_its_key_backend` and
    `::test_a_sealer_registered_in_deps_is_judged` both failed before the change.
  - The review's probe registered a sealer over a mock backend beside a reporting keyring. Before
    the change the policy was satisfied and no synthetic record appeared. After it, the mock's
    record is listed and `crypto:synthetic:crypto.kms` is a posture finding.
  - Breaks: each of these failed a test: reporting only the backend, naming the whole-value
    suite, and passing on no posture finding.
- Raised by a review of the branch.
- **Class:** `spec-gap`.

## D-898 — Every key backend's records share the component `crypto.kms`

- **Touches:** row 5 (`LOCKED`): crypto findings ride `Exempt`; §5.6's presence record
  (`crypto.kms`); D-891.
- **Built:** nothing.
  - Every shipped key backend names its records `KeyManagementDepKey.name`, `crypto.kms`: the AWS,
    Google Cloud and Yandex Cloud backends, `LocalKeyManagement`, `LockableKeyManagement`, Vault
    Transit and the mock.
    The presence record does too.
  - A finding's target is `crypto:<requirement>:<component>`. So an `Exempt` written for one
    backend's finding under a requirement also names every other backend's finding under it,
    presence records included, whichever holder passes them on.
  - Since the backends share the name, the presence record keeps it. Renaming the backends here
    would also move the synthetic target `crypto:synthetic:crypto.kms`, which the unreleased
    changelog already tells readers to exempt.
  - The follow-up gives each passed-on backend a component of its own, either qualified by its
    holder or by its implementation, moves the synthetic target with it, and says so in the
    changelog.
- **Evidence:** `src/forze_kms/{aws,gcp,yc,local}/adapters/key_management.py`,
  `src/forze_vault/adapters/key_management.py` and `src/forze_mock/adapters/crypto.py` all report
  `component=KeyManagementDepKey.name`. The review's probe exempted the local backend's finding,
  and that exemption also covered another backend's `unknown` finding; that behaviour is
  unchanged.
- Raised by a review of the branch.
- **Class:** `discovery`.

## Close-out: `LOCKED` rows

- **Row 1, honored.** The keyring's and the cipher's records are judged by `assess` like any
  other, with no score or ordering:
  `TestTheFreezeCollectsEvidence::test_a_storage_requirement_reads_the_same_over_the_module_and_its_built_deps`.
- **Row 2, honored.** A mock backend inside a keyring or an envelope cipher reports synthetic
  evidence through its holder and is refused in production. A presence record and an uncatalogued
  AEAD read `unknown`:
  `test_mock_crypto.py::TestMockKeyManagementUnderAPosture::test_production_refuses_it_inside_a_cipher_in_built_deps`,
  `TestTheFreezeCollectsEvidence::test_a_presence_record_reads_unknown_under_a_requirement_with_every_field_defaulted`,
  `::test_an_envelope_cipher_s_aead_is_judged_beside_a_keyring_s`,
  `test_portability_encryption.py::test_a_sealer_registered_in_deps_is_judged`.
- **Row 3, honored.** Both holders name catalogued suites through `v1_suite`, and an AEAD outside
  the catalogue names none: `test_keyring_evidence.py::test_the_records_name_the_aead_s_suite[uncatalogued]`,
  `test_cipher.py::test_its_aead_record_names_the_aead_s_suite[uncatalogued]`; the sealer names
  `fzec1/aes-256-gcm`: `test_portability_encryption.py::test_a_sealer_reports_its_aead_and_its_key_backend`.
- **Row 4, honored.** Review status is untouched.
- **Row 5, honored.** No new refusal path: findings on the keyring's, the cipher's and a
  registered sealer's records reach `posture_findings` through the freeze step:
  `TestTheFreezeCollectsEvidence::test_a_key_backend_held_only_by_a_cipher_is_judged`. An
  `Exempt` still names a target, which every backend's `crypto.kms` records share (D-898).
- **Row 6, honored.** `required_crypto` is unchanged, and no diff touches `required_reach` or the
  route code.
- **Row 7, honored.** No code is assigned or read here.
- **Row 37, honored.** The presence record carries `unobservable` and no custody, suite or
  parameter: `test_keyring_evidence.py::test_a_backend_that_reports_nothing_is_reported_present_and_unobservable`.

---
