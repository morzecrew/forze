# Unit 73 · RFC 0100 P1 — crypto assurance wiring and the evidence ledger (#1112)

Branch `feat/crypto-assurance-wiring`, PR #1112. The second of §12's two P1 PRs: `CryptoPolicyDepKey`
and `CryptoEvidenceDepKey`; `required_crypto` and `crypto_evidence()` on `CryptoDepsModule`; the
freeze step that collects evidence, assesses it, keeps `FrozenDepsRegistry.crypto_assessment` and
escalates findings; reporters on the AWS, Google Cloud, Yandex Cloud, local and lockable key
backends, Vault Transit and both mock crypto adapters; `WiringFinding.exemptable`; §5.7's four
refusals; `CryptoEvidenceLedgerPort`, `InMemoryCryptoEvidenceLedger` and `ensure_evidence` with
`core.crypto.evidence_unknown`; §6's wiring tests and §7's pages. PR #1108, open, rewrites the
keyring, so `keyring.py` and `codec.py` are untouched, and the P1 pieces that need the keyring to
report its backend wait for it (D-831). No `OPEN` row is settled here. Row 32 was settled in Unit
67 by keeping the RFC's names; this PR adds two the RFC does not give, `InMemoryCryptoEvidenceLedger`
(D-832) and `synthetic_finding` (D-830). No `LOCKED` row was departed from.

**Drift count: 1.** Twenty entries, D-830 to D-849: seventeen `spec-gap`, two `discovery`, one
`drift`; D-845 and D-846 came from a self-audit of the branch, and D-847 to D-849 from a review
of the PR. The drift is row 36's `key_wrap`, left out of `REPORTED_PURPOSES` because a keyring in
built `Deps` does not report its backend and the file that would make it is held by #1108 (D-831).
One discovery is that #1092 shipped a mock gate under other targets after the RFC's base, so
building §5.7 renames them (D-830), the one breaking change; the other is that `COMPATIBLE` logs a
deterministic finding at every boot without a deterministic root (D-844). The rest settle what
§5.6 to §5.8 leave open: when the ledger is registered, what a policy-less freeze stores, what an
absent runtime record means, how the entropy and review refusals read their inputs, and the
refusal counter, which waits for a caller (D-834). Sixty-seven deliberate breaks, one per
behaviour, each failed a test: twenty-two of the freeze step, six of the posture, nine of
`CryptoDepsModule`, eight of the ledger, eleven of `ensure_evidence`, four of the mocks and seven
of the key backends. Two survived the first pass, the ledger's TTL source and the registry folding
a mock's two findings into one, and failed once their tests were tightened; every one of the
fifty-four new test functions failed at least once. A coverage run over the new lines then found
one no test reached, a suite named in the policy's per-operation map; three more breaks, one per
place a policy names a suite, each failed the widened test. Every other added line in `src` is
covered. The three review fixes added ten more breaks, each of which failed a test.

**Drift count: 3.** Twenty-four entries, D-830 to D-853: eighteen `spec-gap`, three
`discovery`, three `drift`; D-850 to D-853 came from a second review of the PR. The two new
drifts were defects, both fixed on the branch: the keyring records passed a storage requirement
that names no suite for an AEAD outside the catalogue, which §5.2 and row 26 read as `unknown`
(D-851), and the registry's fold of duplicate findings let an exemptable copy lift a finding
row 27 makes unexemptable (D-853). D-831 remains the one deliberate departure. The four fixes
added eight more breaks, each of which failed a test.

## D-830 — The mock gate moves to §5.7's targets

- **Touches:** row 5 (`LOCKED`): crypto findings ride RFC 0061's channel; row 15 (`ASSUMED`):
  the test-double refusal applies from P1; §5.7's first row (`crypto:synthetic:<component>`,
  reported "however they are registered").
- **Built:** `MockKeyManagement` and `MockDeterministicFieldCipher` report `synthetic` evidence as
  `crypto.kms` and `crypto.deterministic`, and the freeze step escalates each as
  `crypto:synthetic:<component>`. #1092, merged after the RFC was written, already refused both
  mocks in production, as `key_management:mock` and `deterministic_cipher:mock`; those targets are
  gone. The mocks keep `posture_findings()`, now returning the same finding from a new public
  `synthetic_finding(component)` in `posture.py`, because a `Keyring` or `EnvelopeCipher` holding
  the mock in built `Deps` reports its backend's posture findings and not yet its evidence (D-831).
  The registry's existing de-duplication by `(target, rule)` folds the two into one. The one
  breaking change: an `Exempt` naming an old target no longer lets a mock boot.
- **Evidence:** `test_mock_crypto.py` (every refusal test now names the new targets, and the
  module test counts each target once); `test_crypto_assurance_wiring.py::TestRefusalsThatNeedNoRequirement::test_a_test_double_fails_compatible_too`,
  `::test_any_synthetic_record_is_refused_in_production`,
  `::test_a_provider_registered_as_built_deps_reports_too`; the break that dropped the escalation failed `::test_any_synthetic_record_is_refused_in_production`, and the one that emptied the mock's `posture_findings()` failed the two built-`Deps` cipher cases in `test_mock_crypto.py`.
- **Class:** `discovery`: the RFC names no existing target because none existed at its base
  commit.
- **Proposed row:** new, `ASSUMED` — a test double's refusal target is §5.7's
  `crypto:synthetic:<component>` only; #1092's targets are retired, and the mocks'
  `posture_findings()` stays as a bridge until every holder of a key backend reports its
  evidence.

## D-831 — `key_wrap` stays out of `REPORTED_PURPOSES` until the keyring reports its backend

- **Touches:** row 36 (`ASSUMED`): P1's set is `key_wrap` and `kem`, a purpose joining "with its
  last reporter"; D-619's proposed amendment (`key_wrap` joins in the PR that ships the
  key-backend reporters and the presence record); row 13 (`ASSUMED`): the presence record.
- **Built:** `REPORTED_PURPOSES` is still `{kem}`. Every key backend now reports, and
  `CryptoDepsModule` writes a presence record for one that does not, but a `Keyring` or an
  `EnvelopeCipher` registered in built `Deps` holds a key backend that is not itself a provider,
  so nothing polls it. Listing `key_wrap` would read a `key_wrap` requirement as
  `not_applicable`/`no_component` for such a deployment, which counts toward `satisfied`, when its
  backend is a mock or reports nothing. The fix is for both to delegate `crypto_evidence()` to
  their backend, as they already delegate `posture_findings()`; `Keyring`'s lives in
  `keyring.py`, which the open #1108 rewrites, and `EnvelopeCipher` delegating alone would not
  make the purpose fully reported. Both delegations and `key_wrap` joining the set are moved until
  after #1108.
- **Evidence:** `src/forze/application/integrations/crypto/keyring.py:403` (`posture_findings`
  reads `self.kms`, and no `crypto_evidence` exists there);
  `src/forze/application/contracts/crypto/cipher.py:47`;
  `test_assurance.py::TestMatching::test_reported_purposes_are_curated_per_release` still pins
  `{kem}`.
- **Class:** `drift`: row 36 puts `key_wrap` in P1's set, and this PR closes P1's list without it.
  The deliberate break is a scheduling one, forced by a file another PR holds.
- **Proposed row:** 36 amendment `ASSUMED` — `key_wrap` joins `REPORTED_PURPOSES` when `Keyring`
  and `EnvelopeCipher` delegate `crypto_evidence()` to their key backend, after #1108.

## D-832 — The ledger is registered only with a policy, and takes the policy's TTL

- **Touches:** row 14 (`ASSUMED`): `required_crypto=None` registers nothing; row 20 (`ASSUMED`):
  the ledger caps at `observed_at + evidence_ttl`; §5.8 ("an in-memory ledger that
  `CryptoDepsModule` registers under `CryptoEvidenceDepKey`").
- **Built:** `CryptoDepsModule` registers `InMemoryCryptoEvidenceLedger(ttl=policy.evidence_ttl)`
  under `CryptoEvidenceDepKey` beside the policy, and neither without one. §5.8 says the module
  registers the ledger and row 14 says no policy registers nothing; the ledger caps by a TTL that
  only a policy carries, so it follows the policy. The class name is new: §5.8 names the port and
  not its in-memory implementation.
- **Evidence:** `test_crypto_assurance_wiring.py::TestWithoutAPolicy::test_nothing_is_registered`
  (failed with the ledger always registered); `TestWithAPolicy::test_the_policy_and_a_ledger_with_its_ttl_are_registered`
  (failed with the ledger at its default TTL, once the test used a 5-minute policy: with
  `COMPATIBLE`'s 15 minutes the break survived the first pass).
- **Class:** `spec-gap`.
- **Proposed row:** 20 amendment `ASSUMED` — the ledger is registered with `required_crypto`,
  with that policy's `evidence_ttl`, and not without it.

## D-833 — Every freeze stores an assessment and logs each finding that does not pass

- **Touches:** row 12 (`ASSUMED`): evidence collected and assessed once at freeze; row 14
  (`ASSUMED`): no policy assesses nothing; §5.6 ("stores `FrozenDepsRegistry.crypto_assessment`
  (read by 0099)"; "logs each non-passing finding once, in either mode, without values").
- **Built:** `crypto_assessment` is set on every freeze, holding the evidence collected and, with
  no policy, no findings, so the inventory export has the evidence whether or not a policy is
  set. It is `None` only on a `FrozenDepsRegistry` built by hand. A finding that does not pass is
  logged once per freeze, with its target, status, reason, policy name and mode and no other
  field of a record; a process that freezes twice logs twice.
- **Evidence:** `TestTheFreezeCollectsEvidence::test_modules_and_providers_report_and_the_assessment_keeps_it`
  and eight more failed with the assessment dropped; `TestWithoutAPolicy::test_posture_findings_are_unchanged_and_the_freeze_logs_nothing`;
  `TestReportVersusEnforce::test_report_mode_logs_each_finding_once_and_escalates_none` and
  `::test_no_value_reaches_a_refusal_or_a_log`.
- **Class:** `spec-gap`: row 14's "nothing assessed" and §5.6's "stores ... (read by 0099)" meet
  at a deployment with reporters and no policy.
- **Proposed row:** 14 amendment `ASSUMED` — with no policy, the freeze still stores the collected
  evidence as an assessment with no findings; nothing is registered, judged or logged.

## D-834 — The `ensure_evidence` refusal counter waits for its first caller

- **Touches:** §5.8 ("each `ensure_evidence` refusal is counted per purpose and mode (RFC 0099's
  metric labels) and logged once per component").
- **Built:** the log, not the counter. No forze component calls `ensure_evidence` yet (its first
  writer and caller is RFC 0112 P1), core metrics are opt-in `instrument_*` functions with no
  crypto instrument to extend, and `observability.py`, where one would go, is touched by the open
  #1108. A counter with no caller would be a series no deployment emits.
- **Evidence:** `grep -rn "ensure_evidence(" src` finds only its definition; the brief's label set
  (`forze.crypto.purpose`, `.operation`, `.outcome` and the rest) is unused here.
- **Class:** `spec-gap`.
- **Proposed row:** new, `ASSUMED` — the refusal counter ships with the first caller of
  `ensure_evidence`, labelled with `forze.crypto.purpose` and the mode.

## D-835 — At a point of use, an absent record is `unknown` for every purpose

- **Touches:** §5.8 (`current`: "absent == expired"; `ensure_evidence` raises for "unknown or
  expired evidence"); row 36 (`ASSUMED`): `REPORTED_PURPOSES` makes an unmatched requirement
  `not_applicable`.
- **Built:** with no current record, every matching requirement reads `unknown`/`expired`, even
  for a purpose in `REPORTED_PURPOSES`. Row 36's rule answers "does anything in this deployment use
  the purpose?" at boot; a caller of `ensure_evidence` is using it, so a missing record is missing
  evidence, never `not_applicable`.
- **Evidence:** `test_evidence_ledger.py::TestEnsureEvidence::test_an_absent_record_is_unknown`,
  `::test_an_expired_record_is_unknown`, `::test_an_absent_record_is_unknown_for_a_fully_reported_purpose_too`
  (failed when an absent record of a reported purpose passed).
- **Class:** `spec-gap`.
- **Proposed row:** none; §5.8's "absent == expired" covers it once read at the point of use.

## D-836 — `ensure_evidence` judges the requirements matching the call, and a fail outranks an unknown

- **Touches:** §5.8's `ensure_evidence` signature (`component`, `purpose`, `scope`); §5.4's
  matching by purpose, `component_prefix` and scopes.
- **Built:** the requirements judged are those `assess` would match to a record with the call's
  component, purpose and scope; with none, nothing is judged and nothing is logged. When some
  requirements fail and others are `unknown`, the call raises `policy_denied`: the evidence is
  known to be wrong, which waiting will not fix. The refusal carries a fixed summary and no
  details.
- **Evidence:** `::test_with_no_matching_requirement_nothing_is_judged` (failed with the filter
  dropped and with the scope ignored); `::test_a_fail_outranks_an_unknown`;
  `::test_a_failing_record_is_denied_unechoed` (failed with the component in the details).
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-837 — `ensure_evidence` logs once per component per process, in either mode

- **Touches:** §5.8 ("logged once per component").
- **Built:** a module-level set of component names; the first refusal or report-mode finding for
  a component logs its status, reason, policy name and mode, and later ones do not. The set is
  per process and nothing clears it, `invalidate` included: a component that logged under one
  policy stays silent under the next until the process restarts. Flagged for RFC 0108 and RFC
  0112, whose policy changes call `invalidate`.
- **Evidence:** `::test_a_component_is_logged_once_without_values[report]` and `[enforce]`
  (failed with every call logging).
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-838 — The ledger's cap is an instant

- **Touches:** row 20 (`ASSUMED`): the cap at `observed_at + evidence_ttl`; §5.8.
- **Built:** `observed_at` and `expires_at` are converted to UTC before the TTL is added and the
  two are compared. Adding a `timedelta` to an aware datetime keeps its wall clock, so a record
  observed in a repeated hour got a cap an hour off.
- **Evidence:** `test_evidence_ledger.py::TestTheLedger::test_the_cap_is_an_instant_across_a_repeated_hour`
  (01:30 on 2026-11-01 in New York, the second time; failed with the sum in local time).
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-839 — Something other than a `CryptoPolicy` under `CryptoPolicyDepKey` is refused at freeze

- **Touches:** §5.6 ("with any policy under `CryptoPolicyDepKey`"); row 21 (`ASSUMED`): the error
  family.
- **Built:** the freeze step raises `configuration`/`core.crypto.policy_declaration` when the key
  holds anything else, instead of judging evidence against it or skipping the assessment.
- **Evidence:** `TestTheFreezeCollectsEvidence::test_a_registered_policy_that_is_not_a_crypto_policy_is_refused`;
  `pages/docs/reference/errors.md` § Crypto codes.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-840 — Non-system secret entropy is refused under its own target only

- **Touches:** row 16 (`ASSUMED`): such entropy "is synthetic evidence"; §5.7's first and second
  rows.
- **Built:** the freeze step adds a synthetic `bearer_secret` record named `entropy.secret` to the
  assessment and escalates `crypto:entropy.secret`, but not `crypto:synthetic:entropy.secret`,
  which §5.7's first row would also produce for the same record: one cause, one target to exempt.
- **Evidence:** `TestRefusalsThatNeedNoRequirement::test_non_system_secret_entropy_is_refused_in_production`
  (failed with the record dropped, and with it recorded under another purpose).
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-841 — Where the review scan looks for a suite

- **Touches:** row 27 (`ASSUMED`): naming or using a `REVIEW_REQUIRED` suite is an unexemptable
  finding; row 17 (`ASSUMED`): an observed suite counts when its count is above zero; §5.7
  ("appears in the policy or in any collected evidence").
- **Built:** evidence names a suite by `configured_suite`, `negotiated_suite` or an
  `observed_suites` entry with a count above zero; a policy names one by a requirement's
  permitted or legacy suites or by its `suites` map. One finding per suite, sorted.
  `REVIEW_REQUIRED` is empty in this release, so nothing is refused today.
- **Evidence:** `TestSuitesAwaitingReview::test_a_reported_suite_is_refused_even_when_exempted`,
  `::test_a_suite_named_only_by_the_policy_is_refused`,
  `::test_an_observed_suite_counts_only_when_it_was_seen[0-False]` (failed when a zero count
  counted), `::test_with_nothing_awaiting_review_nothing_is_refused`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-842 — What each key backend calls itself, and Vault reports no data-key size

- **Touches:** §5.6's reporter table; row 24 (`ASSUMED`): no suite and no network call for a
  remote backend.
- **Built:** `implementation` is `aws-kms`, `gcp-kms`, `yandex-cloud-kms`, `vault-transit`,
  `forze_kms.local` (both local backends) and `forze_mock`; §5.6 names none. AWS, Google Cloud and
  Yandex Cloud report `parameters={"key": dek_bytes}`; Vault Transit reports none, because Transit
  generates the data key and the adapter configures no size ("where configurable"). The lockable
  backend reports the same record locked or unlocked, from constants.
- **Evidence:** `test_kms_crypto_evidence.py` (each remote backend with a client double that fails
  on any attribute read; the local pair locked and unlocked); one break per backend failed its
  case.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-843 — `exemptable` takes only a bool, and the no-effect log names the target

- **Touches:** row 27 (`ASSUMED`): the new defaulted `WiringFinding` field; §5.7 ("logs that the
  exemption had no effect").
- **Built:** `WiringFinding.__attrs_post_init__` refuses a non-bool `exemptable` through
  `require_bool_flags`, as every security flag here is checked. `ProductionPosture.findings` logs
  one warning per exempted target whose finding it still refuses, naming the target and nothing
  else, each time it is asked; outside production nothing is refused or logged.
- **Evidence:** `test_production_posture.py::TestAFindingThatCannotBeExempted` (four tests: the
  flag refused for `0`, `"false"` and `None`; the warning for that target only; existing findings
  still exemptable; silent outside production).
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-844 — `COMPATIBLE` logs a deterministic finding when no root is wired

- **Touches:** row 36 (`ASSUMED`): a requirement nothing matches is `unknown`/`no_reporter` outside
  `REPORTED_PURPOSES`; row 2 (`LOCKED`): `unknown` is never `pass`; §5.5's `COMPATIBLE`.
- **Built:** no change. `COMPATIBLE` carries a `deterministic` requirement, and a deployment with
  no deterministic root has no record of that purpose, so the freeze logs
  `crypto:deterministic` `unknown`/`no_reporter` at every boot. A policy of the app's own with that
  requirement in enforce mode is refused at boot for the same reason. The adoption path on the
  posture page says to write the requirements the deployment needs into its own policy, which
  drops it. Flagged, not changed: `DETERMINISTIC` cannot join `REPORTED_PURPOSES` while a
  `DeterministicFieldCipher` in built `Deps` reports nothing (D-831's shape).
- **Evidence:** `TestReportVersusEnforce::test_report_mode_logs_each_finding_once_and_escalates_none`
  expects both warnings.
- **Class:** `discovery`.
- **Proposed row:** none; a question for P2's presets.

## D-845 — The mock deterministic cipher reports itself, not `MockDepsModule`

- **Touches:** §5.6's reporter table (`MockDepsModule`'s deterministic root: reporter
  `MockDepsModule`); §5.7's first row ("however they are registered").
- **Built:** `MockDeterministicFieldCipher.crypto_evidence()` reports `crypto.deterministic`,
  `synthetic`. `MockDepsModule` registers that cipher as a provider, which the freeze step polls,
  so the record arrives through `MockDepsModule` as the table has it, and also when the cipher is
  registered any other way. A record from the module itself would also report a mock that a real
  registration over the fallback has displaced.
- **Evidence:** `test_mock_crypto.py::test_the_mock_cipher_reports_synthetic_evidence_for_its_suite`;
  the break that gave `MockDepsModule` its own `crypto_evidence()` failed
  `TestTheFreezeCollectsEvidence::test_a_backend_displaced_by_another_registration_reports_nothing`
  and two cases in `test_mock_crypto.py`.
- **Class:** `spec-gap`. Found by the self-audit: built that way without an entry.
- **Proposed row:** none.

## D-846 — The posture page's adoption path stops before the strict presets

- **Touches:** §7 (`production-posture.md`: "the path `COMPATIBLE` → `PQ_STANDARD.reporting()` →
  `PQ_STANDARD`"); §12, which puts `PQ_STANDARD` and `reporting()` in P2.
- **Built:** the page's path is `COMPATIBLE`, then a `CryptoPolicy` of the app's own in `report`
  mode, then `mode="enforce"`. Neither `PQ_STANDARD` nor `reporting()` exists in P1, and a page
  naming them would point at names an import cannot find. P2 rewrites the path with its presets.
- **Evidence:** `pages/docs/running-in-prod/production-posture.md` § Crypto assurance;
  `grep -rn PQ_STANDARD src` finds nothing.
- **Class:** `spec-gap`. Found by the self-audit: written that way without an entry.
- **Proposed row:** none; §12 already puts the strict path in P2.

## D-847 — The ledger keeps the newest observation, not the last write

- **Touches:** row 20 (`ASSUMED`): the ledger caps at `observed_at + evidence_ttl`, recheck is the
  reporter observing again, and `invalidate` runs on a key, epoch or policy change; §5.8's
  `record` and `invalidate`.
- **Built:** `record` replaces the held record only with one observed at the same instant or
  later, a tie going to the later call; it drops an observation made before the component, or
  the whole ledger, was last invalidated, a tie again going to the observation; and it counts an
  `observed_at` ahead of the clock from now, storing that instant as the record's `observed_at`.
  Before, the last write won, so an observation that arrived late replaced a newer one, and one
  made before an invalidation repopulated the ledger after it. The clamp keeps the new ordering
  from letting one record dated ahead outrank every later observation, and outlive the TTL.
  Instants are compared in UTC.
- **Evidence:** `test_evidence_ledger.py::TestTheLedger::test_a_late_older_observation_does_not_replace_a_newer_one`,
  `::test_an_observation_from_before_an_invalidation_is_dropped` and
  `::test_an_observation_dated_ahead_counts_from_now` failed before the fix (the late record
  replaced the newer, the pre-invalidation one was kept, and the record dated ahead expired an
  hour late); `::test_a_newer_record_replaces_the_older` pins the tie. Breaks restoring the last
  write, keeping the held record on a tie, dropping either invalidation floor or the clamp each
  failed one of them. Raised by a review of the PR.
- **Class:** `spec-gap`: §5.8 says what the ledger caps and forgets, not which of two
  observations it keeps.
- **Proposed row:** 20 amendment `ASSUMED` — the ledger keeps the newest observation per
  component and purpose, ties to the later write, drops one observed before the last
  `invalidate`, and counts one dated ahead of the clock from now.

## D-848 — `ensure_evidence` judges only a record of the operation's scope

- **Touches:** §5.8's `ensure_evidence(..., scope)`; §5.4's matching ("a record of scope
  `deployment` serves every path").
- **Built:** after selecting the requirements by the call's scope, `ensure_evidence` judges the
  component's record only when its scope is the call's or `deployment`; a record of another scope
  reads `unknown`/`no_component`, refused in enforce mode with `core.crypto.evidence_unknown`.
  Before, the record was judged whatever its scope, so a record observed on one class of path
  could satisfy a requirement that covers only another.
- **Evidence:** `test_evidence_ledger.py::TestEnsureEvidence::test_a_record_serves_only_its_own_scope[messaging-False]`
  did not raise before the fix; the `[external_api-True]` and `[deployment-True]` cases pin the
  records that serve. Breaks dropping the check, refusing a deployment record, and logging the
  mismatch as `expired` each failed a case. Raised by a review of the PR.
- **Class:** `spec-gap`: the signature carries a scope, and neither §5.8 nor §5.4 says what a
  record of another scope means at a point of use.
- **Proposed row:** none.

## D-849 — Every data-key size a key backend reports is judged

- **Touches:** §5.6's reporter table (keyring records carry `parameters={"key": n}` "when the
  backend reports its DEK size"); row 17 (`ASSUMED`): duplicates by `(component, purpose)` are
  all judged.
- **Built:** `CryptoDepsModule.crypto_evidence()` writes one keyring record per distinct data-key
  size the backend's `key_wrap` records report, per format, instead of copying the first size
  onto both. A backend reporting several sizes now has each judged, and a size other than the
  suite's fails the stored-value requirement even beside a size that passes. Forze's own
  backends report one size each, set on the backend rather than per key reference, so their
  records are unchanged; the case is a backend of the application's own that reports several.
- **Evidence:** `test_crypto_assurance_wiring.py::TestTheFreezeCollectsEvidence::test_every_data_key_size_the_backend_reports_is_judged`
  failed before the fix (only the 32-byte records existed); a break keeping only the first size
  failed it again. `dek_bytes` is a field of each remote adapter and `_DEK_SIZE` a constant of the
  local ones. Raised by a review of the PR.
- **Class:** `spec-gap`: the table speaks of one size and the port allows several records.
- **Proposed row:** none.

## D-850 — Data-key sizes are collected without comparing them

- **Touches:** §5.4 (`CryptoEvidence.parameters` takes `int | str` values); D-849.
- **Built:** `CryptoDepsModule.crypto_evidence()` de-duplicates the sizes the backend reports in
  report order instead of sorting them. Sorting, added by D-849, raised `TypeError` for a backend
  reporting `32` and `"32"`, so every freeze failed before the assessment, with or without a
  policy. Each size keeps its own keyring record as reported: a size given as text fails the
  stored-value requirement as `parameter_mismatch`, since a descriptor's parameters are numbers.
- **Evidence:** `test_crypto_assurance_wiring.py::TestTheFreezeCollectsEvidence::test_a_size_reported_as_text_is_judged_beside_the_same_number`
  raised `TypeError` at `module.py:138` before the fix; breaks restoring the sort and converting
  each size to `int` each failed it. Raised by a review of the PR.
- **Class:** `discovery`: mixed value types only meet once several records' sizes are gathered,
  which D-849 introduced.
- **Proposed row:** none.

## D-851 — An AEAD outside the catalogue reads `unknown` under any storage requirement

- **Touches:** §5.2 ("reports no suite, which any requirement on `aead_storage` reads as
  `unknown`"); row 26 (`ASSUMED`); row 37 (`LOCKED`): a limitation caps a finding at `unknown`.
- **Built:** the keyring records for an AEAD whose label `v1_suite` does not know carry the
  `unobservable` limitation beside their empty suite. Before, a requirement naming no suite,
  property or parameter passed them, because `_judge` reaches no suite check; only requirements
  that named one read `unknown`.
- **Evidence:** `test_crypto_module.py::test_an_aead_outside_the_catalogue_is_unknown_under_any_storage_requirement[uncatalogued]`
  read `pass`/`satisfied` before the fix; the `[chacha]` case pins a catalogued AEAD passing. A
  break dropping the limitation failed the first, and one applying it always failed six tests.
  Raised by a review of the PR.
- **Class:** `drift`: §5.2 and row 26 cover the case, and it was built otherwise. Fixed.
- **Proposed row:** none; row 26 holds.

## D-852 — The deterministic cipher reports itself; the keyring's records still need the module

- **Touches:** §5.6's reporter table (the deterministic cipher's record from `CryptoDepsModule`,
  "when a root is set"); row 12 (`ASSUMED`): evidence from every module and provider; D-831.
- **Built:** `DeterministicFieldCipher.crypto_evidence()` reports `crypto.deterministic`, and the
  module no longer writes that record, so the registry polls it as a provider whether the module
  or the `Deps` it built is wired. The keyring's two records stay on the module: a `Keyring`
  does not report itself until it delegates `crypto_evidence()`, which is D-831's change in
  `keyring.py`, moved until after #1108. Until then, over built `Deps`, a requirement on
  `aead_storage` reads `unknown`/`no_reporter` and enforce mode refuses the boot, and the
  posture page says so and to give the runtime the module. A provider carrying the module's
  records into built `Deps` was rejected: it would describe the module's configuration, not the
  keyring the store actually holds once another registration replaces it.
- **Evidence:** `test_crypto_assurance_wiring.py::TestTheFreezeCollectsEvidence::test_the_deterministic_cipher_reports_itself[built-deps]`
  found no record before the fix; `::test_keyring_evidence_comes_from_the_module_until_the_keyring_reports`
  pins the module passing and built `Deps` refused; breaks emptying the cipher's report or its
  suite each failed both cases. Raised by a review of the PR.
- **Class:** `spec-gap`: §5.6 puts the keyring's and the deterministic cipher's records on the
  module, and §5.7 promises reporting "however they are registered" only for the mocks.
- **Proposed row:** 12 amendment `ASSUMED` — a component reports its own evidence where its own
  configuration suffices; the module reports only for the keyring, until the keyring delegates.

## D-853 — A folded duplicate finding is unexemptable if any copy is

- **Touches:** row 27 (`ASSUMED`): a suite awaiting review is a finding with `exemptable=False`;
  §5.7 ("The review finding takes no `Exempt`"); the registry's existing fold of findings by
  `(target, rule)`.
- **Built:** when copies of one `(target, rule)` disagree, the folded finding keeps the first
  copy's fields and is unexemptable. Before, the first copy won outright, so an exemptable copy
  that a provider reported before the crypto step's unexemptable one let an `Exempt` lift it.
- **Evidence:** `test_crypto_assurance_wiring.py::TestSuitesAwaitingReview::test_an_exemptable_duplicate_reported_first_does_not_lift_it`
  kept `exemptable=True` before the fix; breaks keeping the first copy and keeping the last each
  failed it. Raised by a review of the PR.
- **Class:** `drift`: the row makes the finding unexemptable, and the fold built around it did not
  keep that. Fixed.
- **Proposed row:** none.

## Close-out: `LOCKED` rows

- **Row 1, honored.** The freeze step stores `assess`'s result and escalates findings; no score
  or ordering is computed anywhere: `TestReportVersusEnforce::test_a_passing_policy_escalates_nothing`.
- **Row 2, honored.** A synthetic record fails `COMPATIBLE` and is refused in production whether a
  policy is set or not; `unknown` is escalated beside `fail` in enforce mode and is never counted as
  met: `TestRefusalsThatNeedNoRequirement::test_a_test_double_fails_compatible_too`,
  `TestReportVersusEnforce::test_enforce_mode_escalates_every_finding_that_does_not_pass`,
  `test_evidence_ledger.py::TestEnsureEvidence::test_a_limited_record_is_unknown`.
- **Row 3, honored.** Nothing here adds to the catalogue or dispatches on a suite read from data;
  reporters name catalogued suites by constant, and an uncatalogued AEAD reports none:
  `test_crypto_module.py::test_the_keyring_records_name_the_aead_s_suite[uncatalogued]`.
- **Row 4, honored.** Review status is read from `REVIEW_REQUIRED` at freeze, never from a
  descriptor: `TestSuitesAwaitingReview`.
- **Row 5, honored.** Every crypto refusal is a `WiringFinding` in `posture_findings`, judged by
  `ProductionPosture` through both gates and lifted by `Exempt` unless unexemptable; no second
  refusal model: `TestReportVersusEnforce::test_check_wiring_reports_an_enforced_finding`,
  `::test_the_runtime_refuses_it_in_production`, `::test_outside_production_or_exempted_it_boots`.
- **Row 6, honored.** `required_crypto` is a separate field; `required_reach`, the lattices and
  `required_encryption` are untouched (no diff in `wiring.py` or the route code), and a policy
  registers only its own two keys: `TestWithAPolicy::test_the_policy_and_a_ledger_with_its_ttl_are_registered`.
- **Row 7, honored.** No code is assigned or read here.
- **Row 37, honored.** The presence record carries `unobservable` and reads `unknown` under every
  requirement it matches, and a limited runtime record is `unknown` at a point of use:
  `TestTheFreezeCollectsEvidence::test_a_presence_record_reads_unknown_under_a_requirement_with_every_field_defaulted`,
  `test_evidence_ledger.py::TestEnsureEvidence::test_a_limited_record_is_unknown`.

---
