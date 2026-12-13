# Unit 67 · RFC 0100 P1 — the crypto vocabulary (#1101)

Branch `feat/crypto-vocabulary`, PR #1101. §12 builds P1 as two PRs, vocabulary then wiring and
the ledger; this is the first. It adds `forze/base/crypto/suites.py` (the eleven purposes, the
twelve-entry catalogue with the TLS groups at codes 7 to 12, `REVIEW_REQUIRED`, `suite()`,
`suite_by_code()`, `v1_suite()`), `KeyIdentity` beside `KeyRef`, and
`contracts/crypto/assurance.py` (scopes, levels, custody, `Limitation`, `REPORTED_PURPOSES`,
requirements, evidence, findings, the assessment, `CryptoPolicy` with `epoch`, `permits` and
`require`, `COMPATIBLE`, a pure `assess`), with the four §5.10 codes those modules raise. Nothing
is registered or read at runtime. Row 32 (`OPEN`, the final names) is settled by keeping every
RFC name: none collides with an existing public definition in `src`, and `COMPATIBLE.name` is
`compatible/1` after §5.5's `pq-standard/1`. No `LOCKED` row was departed from.

**Drift count: 0.** Fifteen entries, D-619 to D-633, all `spec-gap`; the last five came from reviews of the PR. Three move P1 pieces the
vocabulary cannot use yet into the wiring PR (D-619 to D-621); the rest settle what §5.2, §5.4
and §5.5 leave open: the descriptor strings the catalogue table omits, which reason wins when
two judged suites fail differently, a closed `mode`, the order of the assessment's evidence,
copied mappings, and how lookups and declarations treat malformed input. Sixty-seven deliberate
breaks, one per behaviour, each failed a test: eleven of the catalogue and its lookups, the rest
of the assessment, construction, `permits`/`require` and `COMPATIBLE`. Ten of them were written
after the first fifty-seven to turn red the ten test functions none of those had reached; every
one of the sixty-one test functions failed at least once (48 of the 126 parametrized cases).
Branch coverage of `suites.py`, `assurance.py` and `value_objects.py` is 100%.

## D-619 — `REPORTED_PURPOSES` starts as `{kem}`

- **Touches:** row 36 (`ASSUMED`): P1's set is `key_wrap` and `kem`; §5.4's `REPORTED_PURPOSES`
  docstring ("`key_wrap`, whose every backend reports"); §12's two PRs.
- **Built:** `frozenset({CryptoPurpose.KEM})`. The key-backend reporters and the presence record
  that make every `key_wrap` component report are the wiring PR's. Listed now, a release cut
  between the two PRs would read a `key_wrap` requirement nothing matched as
  `not_applicable`/`no_component`, which `satisfied` counts, instead of `unknown`/`no_reporter`.
- **Evidence:** `test_assurance.py::TestMatching::test_reported_purposes_are_curated_per_release`
  failed with `KEY_WRAP` added; `::test_an_unmatched_requirement_is_unknown_unless_its_purpose_is_fully_reported`
  reads the set and pins the rule for every purpose. No `crypto_evidence()` exists in
  `src/forze_kms` or `src/forze_vault` at 936ffe254.
- **Class:** `spec-gap`: the row fixes P1's set and §12 splits P1, and neither says which PR the
  set follows.
- **Proposed row:** 36 amendment `ASSUMED` — `REPORTED_PURPOSES` starts as `{kem}`; `key_wrap`
  joins in the PR that ships the key-backend reporters and the presence record.

## D-620 — `core.crypto.evidence_unknown` waits for `ensure_evidence`

- **Touches:** row 21 (`ASSUMED`): the error family per §5.10; §5.10's table; §12 ("the codes").
- **Built:** the four codes these modules raise: `unknown_suite` (`suite`, `suite_by_code`,
  `v1_suite`, `require`), `policy_denied` and `key_purpose_mismatch` (`require`), and
  `policy_declaration` (constructing a requirement, a policy or evidence). `evidence_unknown` has
  one raiser, `ensure_evidence`, which is the wiring PR's, so it is not defined here.
- **Evidence:** `grep -rn evidence_unknown src` finds nothing;
  `pages/docs/reference/errors.md` § Crypto codes lists the four.
- **Class:** `spec-gap`.
- **Proposed row:** new, `ASSUMED` — `core.crypto.evidence_unknown` ships with `ensure_evidence`.

## D-621 — `CryptoPolicyDepKey` waits for `required_crypto`

- **Touches:** row 8 (`ASSUMED`): placement per §5.1; §5.6 ("Registered under
  `CryptoPolicyDepKey`"); §12, which lists the key among P1's pieces.
- **Built:** no key. Its one registrant, `required_crypto`, and its one reader, the freeze step,
  are the wiring PR's. A key under `contracts/` must be claimed by the conformance manifest and
  triaged by the mock-coverage guard, and needs a row in `pages/docs/reference/contracts.md`; all
  three would describe a key nothing registers or reads.
- **Evidence:** `pyproject.toml` `[tool.conformance_manifest]` ("Every DepKey under contracts/
  must be claimed exactly once"); `tests/unit/test_mock_coverage_guard.py`;
  `.github/scripts/docs_floors.py` (`check_dep_key_index_completeness`).
- **Class:** `spec-gap`.
- **Proposed row:** new, `ASSUMED` — `CryptoPolicyDepKey` ships with `required_crypto`.

## D-622 — Each suite check runs over every judged suite before the next

- **Touches:** row 17 (`ASSUMED`): §5.4's order; step 6.
- **Built:** step 6 names four outcomes per suite and not which wins when two judged suites fail
  differently. `_judge` runs each over all judged suites before the next: `unknown_suite`, then
  `legacy_expired`, then `suite_not_permitted`, then `no_suite`. The reason therefore does not
  depend on the order `observed_suites` was reported in.
- **Evidence:** `test_assurance.py::TestOrderIndependence::test_findings_do_not_depend_on_input_order`,
  whose pool holds a leg negotiating `x25519` that also observed `x25519mlkem768` and `x448`.
- **Class:** `spec-gap`.
- **Proposed row:** 17 amendment `ASSUMED` — within step 6 the checks run in the listed order,
  each over every judged suite.

## D-623 — `CryptoPolicy` refuses an unknown `mode`

- **Touches:** §5.5's construction refusals.
- **Built:** a `mode` other than `report` or `enforce` raises `policy_declaration`. The list in
  §5.5 omits it, and a misspelt `mode` would otherwise read as not-`enforce` once the wiring PR
  compares it.
- **Evidence:** `test_assurance.py::TestConstruction::test_a_policy_refuses_an_unknown_mode`;
  removing the check failed it.
- **Class:** `spec-gap`.
- **Proposed row:** new, `ASSUMED` — `CryptoPolicy` construction also refuses an unknown `mode`.

## D-624 — The descriptor strings §5.2's table leaves out

- **Touches:** row 3 (`LOCKED`): a suite id names one immutable construction; §5.2's catalogue
  table.
- **Built:** the table gives no encoding for `fzsiv1/aes-256-siv` or `kms/local-v2`, no
  `transcript` for any entry and no `limits`. Encodings: `fzev1`, `fzec1`, `fzsiv1`,
  `kms-local-v2`, `tls13-group`. Transcripts: `caller-aad` (fzev1); `caller-aad+chunk-index+final`
  (fzec1, whose chunk AAD is `base_aad | index | is_final`); `none` (fzsiv1, sealed with empty
  associated data, tenant and field bound through the HKDF info); `key-ref` (kms/local-v2, whose
  AAD is prefix, key id and version); `handshake` (the TLS groups). `fzsiv1` adds
  `kdf=hkdf-sha256` to its parameters. `limits` is empty on every entry. The catalogue snapshot
  pins all of them, so they are fixed from the first release that ships them.
- **Evidence:** `src/forze/base/crypto/chunked.py:18,123-131`;
  `src/forze/application/integrations/crypto/deterministic.py:133,177`;
  `src/forze_kms/local/adapters/key_management.py:225-226`;
  `test_suites.py::TestCatalogue::test_every_released_entry_is_unchanged_under_its_code`, which
  failed under a changed code, a classical group given `pq_kem`, the SIV entry without `equality`
  leakage and a v1 entry claiming `header_authenticated`.
- **Class:** `spec-gap`.
- **Proposed row:** new, `ASSUMED` — the P1 descriptors' encodings, transcripts, the `kdf`
  parameter and empty `limits` as listed; reviewed with the catalogue before release.

## D-625 — The assessment keeps evidence in input order

- **Touches:** row 17 (`ASSUMED`): `assess` collapses identical findings and sorts them; §5.4
  ("the assessment does not depend on the order of its input").
- **Built:** findings are collapsed and sorted; `CryptoAssessment.evidence` is the input, in the
  order given. A record holds mappings, so it can be neither hashed nor ordered without an
  arbitrary key.
- **Evidence:** `CryptoAssessment.evidence`'s docstring; the order-independence test compares
  findings and `satisfied`.
- **Class:** `spec-gap`.
- **Proposed row:** 17 amendment `ASSUMED` — "does not depend on the order of its input" covers
  findings and `satisfied`, not the evidence tuple.

## D-626 — Mapping fields are private frozen copies

- **Touches:** §5.2's `SuiteDescriptor` and §5.4's `CryptoEvidence`
  (`converter=MappingProxyType`); §5.5's `CryptoPolicy.suites`.
- **Built:** a bare `MappingProxyType` wraps the caller's dict, which the caller can still edit
  after construction has validated it. Descriptor `parameters` and `limits` and evidence
  `observed_suites` and `parameters` use the existing `MappingConverter.frozen`, which copies;
  `CryptoPolicy.suites` is copied into a read-only mapping of frozensets, so a policy's
  catalogue check cannot be undone after construction.
- **Evidence:** `test_suites.py::TestCatalogue::test_a_descriptor_keeps_a_private_copy_of_its_mappings`;
  `test_assurance.py::TestConstruction::test_mappings_are_private_read_only_copies`. Each failed
  with the copy removed.
- **Class:** `spec-gap`.
- **Proposed row:** new, `ASSUMED` — every mapping field on the vocabulary's value objects is a
  private read-only copy.

## D-627 — Lookups refuse input of the wrong type as unknown

- **Touches:** row 3 (`LOCKED`): unknown ids refused unechoed; §5.2's lookups.
- **Built:** `suite()` and `v1_suite()` raise `unknown_suite` for input that is not a `str`,
  where a dictionary lookup would raise `TypeError` for an unhashable one; `suite_by_code()`
  refuses a `bool`, which would otherwise resolve as code 1.
- **Evidence:** `test_suites.py::TestSuite::test_a_value_of_another_type_is_refused`;
  `::TestSuiteByCode::test_a_code_that_is_not_an_int_is_refused`. Each failed with its guard
  removed.
- **Class:** `spec-gap`.
- **Proposed row:** new, `ASSUMED` — the lookups answer `unknown_suite` for input of any other
  type.

## D-628 — A declaration refusal never repeats a suite id

- **Touches:** row 3 (`LOCKED`): unknown ids refused unechoed; §5.5's `policy_declaration`.
- **Built:** a `policy_declaration` error names the requirement or policy and the field holding
  the uncatalogued suite, never the suite id itself, as at every other place an uncatalogued
  suite is refused. The requirement and policy names a deployment chose are kept, since they
  locate the mistake.
- **Evidence:** `test_assurance.py::TestConstruction::test_a_malformed_requirement_is_refused`
  and `::test_a_policy_refuses_an_uncatalogued_suite_in_its_suite_table`, which assert the id is
  absent; adding the ids to the message failed them.
- **Class:** `spec-gap`.
- **Proposed row:** none; row 3 already says unknown ids are refused unechoed.

## D-629 — Naive datetimes are refused in evidence and in `assess`

- **Touches:** §5.4 (`CryptoEvidence.observed_at`, `expires_at`; `assess(..., now=)`); §5.5's
  `policy_declaration` ("a naive datetime").
- **Built:** `CryptoEvidence` refuses a naive `observed_at` or `expires_at`, and `assess` refuses
  a naive `now`, both with `policy_declaration`. Only `legacy_allowed_until` was checked before,
  so a naive `expires_at` reached `assess` and raised `TypeError` there instead of a finding.
- **Evidence:** `test_assurance.py::TestConstruction::test_evidence_refuses_a_naive_datetime`
  and `::test_assess_refuses_a_naive_now`, both red before the change. Raised by a review of the
  PR.
- **Class:** `spec-gap`: §5.5 says "a naive datetime" without naming which.
- **Proposed row:** none; the error reference names the fields.

## D-630 — A suite cannot be both permitted and legacy

- **Touches:** §5.4 (`permitted_suites`, `legacy_suites`, `legacy_allowed_until`) and the
  step-6 order (D-622).
- **Built:** `CryptoRequirement` refuses a suite listed in both sets with `policy_declaration`.
  Step 6 judges a lapsed legacy suite before `permitted_suites`, so such a suite passed until its
  date and failed after it while still permitted. The field docs now say a legacy suite fails
  from its date on and cannot also be permitted.
- **Evidence:** `test_assurance.py::TestConstruction::test_a_suite_both_permitted_and_legacy_is_refused`,
  red before the change. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED`: a suite in both `permitted_suites` and `legacy_suites` is a
  declaration error.

## D-631 — A suite of another purpose is not permitted

- **Touches:** §5.4 step 6; `permitted_suites=None` ("any catalogued suite with the
  properties"); row 39 (TLS groups catalogued so they read `suite_not_permitted`).
- **Built:** after the uncatalogued check, a judged suite whose descriptor purpose differs from
  the requirement's fails with `suite_not_permitted`, so a transport group cannot satisfy a
  `kem` or `aead_storage` requirement through its properties. `None` now reads as any suite of
  the requirement's purpose. No new `FindingReason` was added, since the suite is one the
  requirement does not permit.
- **Evidence:** `test_assurance.py::TestAssessment::test_a_suite_of_another_purpose_is_not_permitted`
  (a `pq_kem` requirement over `x25519mlkem768`, and a storage requirement over the same group),
  red before the change. Raised by a review of the PR.
- **Class:** `spec-gap`: `CryptoPolicy.require` refuses a key of the wrong purpose, and `assess`
  had no matching rule for suites.
- **Proposed row:** `ASSUMED`: `assess` fails a judged suite of a purpose other than the
  requirement's as `suite_not_permitted`, whatever `permitted_suites` says.

## D-632 — Expiry and legacy dates are judged as instants

- **Touches:** §5.4 steps 3 and 6 (`expires_at <= now`, `legacy_allowed_until`).
- **Built:** `assess` judges against `now` converted to UTC. Two datetimes sharing one zone
  compare by wall clock and ignore `fold`, so in a repeated hour a record could read as live
  after it expired, and a lapsed legacy suite as still allowed. The assessment keeps the caller's
  `now` as `assessed_at`.
- **Evidence:** `test_assurance.py::TestAssessment::test_dates_in_the_zone_of_now_are_judged_as_instants_across_a_repeated_hour`
  (America/New_York, 2026-11-01), red before the change on each of its two assertions taken
  alone. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-633 — `evidence_ttl` is applied by the reporter, through `expires_at`

- **Touches:** §5.4 (`CryptoPolicy.evidence_ttl`, `CryptoEvidence.expires_at`); §5.8 and row 20
  (the ledger caps `expires_at` at `observed_at + evidence_ttl`).
- **Built:** no code change. `assess` reads only `expires_at`, as §5.4 step 3 has it, and the TTL
  is applied where a runtime record is written, as §5.8 has it. The docstrings now say so on both
  fields; before, `expires_at` said only "`None` for the life of the process", which read as
  contradicting the TTL.
- **Evidence:** the docstrings; the ledger and its cap ship with the wiring PR. Raised by a review
  of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none; row 20 already places the cap in the ledger.

## Close-out: `LOCKED` rows

- **Row 1, honored.** No score, level or `pq` flag exists, and `CryptoAssessment.satisfied` is
  the conjunction of findings that pass or do not apply:
  `test_assurance.py::TestAssessment::test_the_policy_is_met_only_when_every_requirement_is`.
  `COMPATIBLE` is the only preset, so there is nothing to order.
- **Row 2, honored.** `synthetic` is `_judge`'s first check and always fails, and `unknown` never
  counts toward `satisfied`: `TestEachReason::test_reason[synthetic]`,
  `TestCompatible::test_a_test_double_fails_it`,
  `TestLimitations::test_a_limitation_never_lifts_a_fail`.
- **Row 3, honored.** `SUITE_CATALOGUE` is a read-only mapping over a module tuple, with no
  registration API; nothing in this PR dispatches on a name read from data; every lookup refuses
  an uncatalogued id with a fixed summary and no details:
  `test_suites.py::TestCatalogue::test_the_catalogue_cannot_be_edited`,
  `::test_every_released_entry_is_unchanged_under_its_code`,
  `TestSuite::test_anything_uncatalogued_is_refused_unechoed`.
- **Row 4, honored.** `SuiteDescriptor` has no lifecycle field; review status is the
  release-curated `REVIEW_REQUIRED` (empty in P1), and a policy with unset suites never permits
  a suite in it: `test_assurance.py::TestPolicySuites::test_unset_suites_never_permit_a_suite_awaiting_review`.
- **Row 7, honored.** Codes 1 to 12, unique, 0 reserved; `suite_by_code` refuses a code of
  another encoding: `test_suites.py::TestCatalogue::test_codes_are_unique_and_zero_is_reserved`,
  `TestSuiteByCode::test_an_uncatalogued_or_foreign_code_is_refused_unechoed`.
- **Row 37, honored.** Construction refuses a limitation outside the three codes, any limitation
  caps a would-be pass at `unknown`, and none lifts a `fail`:
  `TestLimitations::test_an_unknown_code_is_refused_at_construction`,
  `::test_each_code_caps_a_would_be_pass_at_unknown`, `::test_a_limitation_never_lifts_a_fail`.
- **Rows 5 and 6** are not touched until the wiring PR: no `WiringFinding`, posture or
  `CryptoDepsModule` code changed here.

---
