# Unit 84 · RFC 0100 P2 — the strict presets (#1143)

Branch `feature/rfc0100-p2`, from `main` at `902889855`. This is §12's P2, one PR:

- `PQ_STANDARD`, `PQ_HIGH` and `PQ_DIVERSE` (`assurance.py`), each the column of §5.5's table, in
  `enforce` mode, under `pq-standard/1`, `pq-high/1` and `pq-diverse/1`;
- `CryptoPolicy.reporting()`, the same policy in `report` mode;
- row 57's choice, `CryptoRequirement.required_parameters`, and the strict `mac` requirement built
  on it (D-1250);
- a snapshot per preset, and the preset behaviours through `assess`, `check_wiring` and
  `build_runtime`;
- the adoption docs: the posture page's path `COMPATIBLE` → `PQ_STANDARD.reporting()` →
  `PQ_STANDARD` and the preset table, which D-846 left for this phase; a paragraph each on the
  authn and KMS pages; the glossary's preset entry; one CHANGELOG `Added` line.

No default changes: `required_crypto` stays `None` and `COMPATIBLE` is unchanged, so this is not a
breaking change. `REPORTED_PURPOSES` stays `{kem}` (row 36, D-935). The `OPEN` rows 30, 34 and 35
are not settled: no preset is a default, none requires `transport.auth`, and `secp256r1mlkem768`
is in no preset. Nothing of RFC 0108 is imported or anticipated (D-1252). `ensure_evidence`
gains no caller and its counter stays unbuilt (row 59).

`assess` runs once per freeze, and `ensure_evidence`, the other caller of `_judge`, has no caller
yet, so no request path changes. The new check is one loop over an empty mapping for every
requirement but a strict `mac`. Measured anyway against `main` (`902889855`) on Python 3.14.8:
`assess(COMPATIBLE, …)` over the two keyring records and a local key backend's (nine judgements),
median of 15 rounds of 2,000 calls after 3 warm-up rounds, branch and `main` alternating, one
process each, on a machine other builds were using:

| Run | branch | `main` |
|---|---|---|
| 1 | 10.73 µs | 10.03 µs |
| 2 | 10.28 µs | 10.12 µs |
| 3 | 10.74 µs | 10.66 µs |
| 4 | 11.30 µs | 10.26 µs |

The branch is up to about 1 µs slower per freeze; the spread between runs of one tree is of the
same size.

Fourteen deliberate breaks were each applied to the committed source, checked to have applied, run
against the three test modules, and restored with `git checkout --`: the parameter loop removed;
an unreported parameter read as a mismatch; a number and its text compared as equal; the `kid`
value drifting; `shared_with` dropped from `mac`; `reporting()` returning the policy unchanged;
`reporting()` renaming the policy; the standard and the high `transport.kex` each accepting
configured evidence; `aead_storage.plaintext` dropped from `PQ_STANDARD`; `PQ_HIGH`'s `key_wrap`
accepting software custody; `signature.root` losing its scope; `PQ_HIGH` permitting
`secp256r1mlkem768`; `PQ_STANDARD` in report mode. Each failed a test. Run again with the four
snapshot tests deselected, thirteen still failed a behaviour test. The fourteenth, `signature.root`
without its scope, survived: every signature record in the tests was a root's. A signer on another
class of path now reads `no_reporter` under the root clause
(`TestStrictPresets::test_only_the_diverse_preset_asks_a_root_for_two_families`), and the break
fails it. The two `mac` breaks also fail the authn module's tests, which bind the preset's
parameter names to the reporter's.

**Drift count: 0.** Seven entries, D-1250 to D-1256: six `spec-gap` and one `discovery`. No
`LOCKED` row is departed from.

## D-1250 — Row 57: a requirement on parameters, not a property per fact

- **Touches:** row 57 (`ASSUMED`): a strict preset judges a reported fact that is not a property,
  "either through a property per fact … or through a requirement on parameters"; §5.4's step 7;
  row 47 (`ASSUMED`): every mapping field is a private read-only copy; RFC 0110 row 2 (`ASSUMED`),
  §5.8 and rows 26, 28 and 30; D-934.
- **Built:**
  - `CryptoRequirement.required_parameters: Mapping[str, int | str]`, empty by default and copied
    with `MappingConverter.frozen`. Step 7 checks it after each judged descriptor's parameters: a
    record that reports a named parameter with another value fails `parameter_mismatch`. A record
    that does not report it is not judged on it, as a descriptor's parameter judges only a record
    that reports the same key. Values compare exactly: `2` and `"2"` differ.
  - The strict `mac` requirement asks `active_pepper: named`, `shared_with: none` and `kid: set`
    beside `key_256`. One requirement covers the pepper rings and the HMAC token signers, which
    report different facts: a pepper has no `kid` and a signer no pepper. Their component names
    share no prefix that would split them into two requirements.
  - The field is left out of the generated hash and kept in equality, so a requirement and a
    policy stay hashable, as they were before the field.
  - A property per fact was not chosen. These are facts about one deployment's keys, not about a
    construction, which is what a `CryptoProperty` names; they would add members to a closed
    enum in `forze.base`; and the identity plane would have to report each again as a property.
    It reports them as parameters already (RFC 0110 rows 26, 28 and 30). A mismatch is a `fail`,
    which RFC 0110 §5.8 asks for ("Secrets shared across purposes become a strict-preset fail").
- **Evidence:** `test_assurance.py::TestAssessment::test_a_required_parameter_judges_only_the_records_that_report_it`,
  `::TestStrictPresets::test_a_mac_fact_that_is_not_a_property_fails` (three cases),
  `::test_a_named_single_purpose_mac_passes`, `::TestLimitations::test_a_limitation_never_lifts_a_fail`
  (the `kid` case), `::TestConstruction::test_requirements_and_presets_stay_hashable`;
  `test_crypto_evidence.py::test_the_strict_presets_fail_each_fact_reported_as_a_parameter` (an
  unnamed pepper, a secret in two rings, a kid-less HS256 issuer, each over a kernel that
  otherwise passes) and `::test_the_strict_presets_pass_named_single_purpose_secrets`.
- **Class:** `spec-gap`: row 57 left the shape to this phase.
- **Proposed row:** 57 amendment `ASSUMED`: "A strict preset judges such facts through
  `CryptoRequirement.required_parameters`, a mapping of parameter to the value a record must
  report. A record that reports a named parameter with another value fails `parameter_mismatch`,
  checked after the judged suites' parameters; a record that does not report it is not judged on
  it; values compare exactly. The field stays out of the hash. The strict `mac` requirement asks
  `active_pepper: named`, `shared_with: none` and `kid: set`. Amends §5.4's `CryptoRequirement`
  and step 7."

## D-1251 — An enforcing strict preset refuses a purpose nothing reports, `transport.kex` included

- **Touches:** row 36 (`ASSUMED`) and row 40: a requirement nothing matches is `unknown`/`no_reporter`
  outside `REPORTED_PURPOSES`; §5.5 ("until every framework component of that purpose reports, a
  requirement on it reads `unknown`/`no_reporter`"); §5.6 (enforce mode escalates each `fail` and
  `unknown`, `no_reporter` as `crypto:{requirement}`); §9 ("Honest, and an `Exempt` per target
  until the reporter ships"); RFC 0098 row 8 ("strict presets refuse `unknown`"); row 59; D-844,
  which left whether a strict preset refuses a deployment with no deterministic root to this
  phase.
- **Built:** no change to matching or escalation. Each strict preset carries every row of its
  §5.5 column, and `REPORTED_PURPOSES` stays `{kem}`. Under an enforcing strict preset a
  requirement no record matches reads `unknown`/`no_reporter` and is refused as
  `crypto:<requirement>` unless an `Exempt` names it; `kem` alone reads `not_applicable`. A keyring
  over local keys sees eight such targets under `PQ_STANDARD`: `aead_storage.plaintext`,
  `bearer_secret`, `commitment`, `deterministic` (no root), `mac`, `password_hash`, `signature`
  and `transport.kex`. `reporting()` logs them before enforcing, and the posture page lists them.
  - `signature` and `commitment` have no reporter in this release, and no component is named
    `plaintext:`.
  - **Found while building:** `transport.kex` cannot be met at boot in this release. A leg records
    its negotiated group into the ledger once it connects, after the registry froze, and the
    freeze polls only `crypto_evidence()`. `ensure_evidence`, which would judge the ledger's
    record at the point of use, has no caller until RFC 0112 P2 (row 59). An enforcing strict
    preset therefore needs `Exempt(target="crypto:transport.kex")` until then.
  - Not built: a strict preset that lets a purpose nothing reports pass, by escalating
    `no_reporter` only in report mode or by leaving such requirements out. The first lets a
    deployment that signs tokens classically pass `PQ_STANDARD`'s `signature` requirement, which
    row 36 was written to prevent. The second changes a preset when its reporter ships, which
    row 18 forbids.
- **Evidence:** `test_crypto_assurance_wiring.py::TestStrictPresets::test_the_canary_boots_and_logs_what_enforcing_refuses`
  (the eight targets, logged by `reporting()` and refused by `PQ_STANDARD` through
  `check_wiring`), `::test_enforcing_refuses_in_production_until_each_gap_is_exempted`;
  `test_assurance.py::TestStrictPresets::test_a_purpose_nothing_reports_reads_unknown_except_kem`;
  `contracts/transport/evidence.py` (the leg records into the ledger), `registry.py::_crypto_evidence`.
- **Class:** `discovery` for `transport.kex` at boot; the rest is §9 as written.
- **Proposed row:** new `ASSUMED`: "An enforcing strict preset refuses each requirement no record
  matches as `crypto:<requirement>` (`unknown`/`no_reporter`) unless an `Exempt` names it, for
  every purpose outside `REPORTED_PURPOSES`; `kem` alone reads `not_applicable`. At boot
  `transport.kex` has no record, since a leg records its group once it connects, so until RFC
  0112 P2 judges legs at the point of use an enforcing strict preset needs an `Exempt` for
  `crypto:transport.kex`. Answers D-844."

## D-1252 — No strict preset requires a security floor in this release

- **Touches:** RFC 0108 row 14 (`OPEN`): "Whether RFC 0100's strict presets require a configured
  floor with a persisted witness. Settled by RFC 0100"; RFC 0108 §5.6 (the floor module reports
  its floor as `CryptoEvidence`); RFC 0100 row 18 (`ASSUMED`): a shipped preset never changes.
- **Built:** no preset reads a floor, and nothing of RFC 0108 is imported. RFC 0108 P1, a declared
  floor, is built beside this phase; its persisted record is its P2, which does not exist, and no
  record shape for a floor (purpose, component, what passes) is defined yet. A requirement on a
  record nothing writes would read `unknown`/`no_reporter` in every deployment and refuse every
  enforcing one, whether or not it binds a store that can hold the record, which is the question
  RFC 0108 row 14 says decides it. Under row 18, a preset that requires a floor later is a new
  constant with a new name, such as `pq-standard/2`, not a change to these.
- **Evidence:** `test_assurance.py::TestStrictPresets::test_snapshot` (no floor requirement in any
  preset); `grep -n security_floor src/forze/application/contracts/crypto/assurance.py` finds
  nothing, the floor living in the crypto module alone (`execution/crypto/module.py`).
- **Class:** `spec-gap`: the row waits on a record that does not exist yet.
- **Proposed row:** settles RFC 0108 row 14 for now, `ASSUMED`: "`pq-standard/1`, `pq-high/1` and
  `pq-diverse/1` require no security floor and no persisted witness. RFC 0108's persisted record
  and the evidence a floor reports do not exist when they ship. A preset that requires a floor is
  a new constant with a new name (RFC 0100 row 18), proposed once RFC 0108 P2 ships the record
  and its evidence."

## D-1253 — Every preset carries `epoch=0`

- **Touches:** §5.5 (`epoch`: "the policy's own epoch, written in code; owned here, compared by
  0108"); RFC 0108 §5.1 ("A preset carries the epoch of its last tightening"); row 1 (`LOCKED`): no
  ordering of presets; row 18.
- **Built:** the three strict presets carry `epoch=0`, as `COMPATIBLE` does. None has been
  tightened, and none will be: a shipped preset never changes (row 18), so a tightening is a new
  constant. Distinct epochs across the presets would put them in an order, which row 1 forbids;
  an epoch compares one policy with its own earlier versions.
- **Evidence:** `test_assurance.py::TestStrictPresets::test_snapshot` pins `epoch=0` for each.
- **Class:** `spec-gap`.
- **Proposed row:** new `ASSUMED`: "Every shipped preset carries `epoch=0`. A preset is never
  tightened in place (row 18), and epochs across presets would order them (row 1). The epoch a
  successor preset carries is RFC 0108's to settle with it. Amends §5.5."

## D-1254 — `PQ_HIGH`'s `transport.kex` also takes only negotiated or verified evidence

- **Touches:** §5.5's table: `PQ_STANDARD`'s cell says "permits `x25519mlkem768`; negotiated or
  verified", `PQ_HIGH`'s says only what it permits; row 19 (`ASSUMED`); §9 ("the strict
  requirements that matter accept only `verified` or `negotiated`"); RFC 0112 row 8.
- **Built:** `PQ_HIGH`'s and `PQ_DIVERSE`'s `transport.kex` accept `negotiated` and `verified`
  evidence, as `PQ_STANDARD`'s does. Accepting `configured` there would let a leg's configuration
  stand in for what it negotiated, which the package's invariant 8 rules out and `PQ_STANDARD`
  already refuses. The presets differ in what they ask for, not in how they read evidence.
- **Evidence:** `test_assurance.py::TestStrictPresets::test_a_leg_passes_only_on_a_permitted_group_observed_live`
  (a configured `x25519mlkem768` reads `unknown`/`level_insufficient` under each preset).
- **Class:** `spec-gap`.
- **Proposed row:** new `ASSUMED`: "`PQ_HIGH` and `PQ_DIVERSE` accept the evidence levels
  `PQ_STANDARD` accepts for `transport.kex`, negotiated or verified. Amends §5.5's table."

## D-1255 — Password hashing: `memory_hard`, and no cost thresholds

- **Touches:** RFC 0110 §5.8 (`authn.password`: "the preset's own thresholds"); D-934 ("The
  password record's thresholds … move with it"); §5.5's table (`password_hash`: `memory_hard`).
- **Built:** each strict preset's `password_hash` requirement asks `memory_hard`, which the
  identity plane's Argon2id record carries, and nothing of the costs. §5.5's table names no
  threshold, and `required_parameters` compares values exactly, so a minimum would need a field
  that compares, with numbers nobody has chosen. `PasswordConfig` already refuses costs below
  its construction checks (RFC 0110 row 11).
- **Evidence:** `test_crypto_evidence.py::test_the_strict_presets_pass_named_single_purpose_secrets`
  (the default `PasswordConfig` passes); the snapshots.
- **Class:** `spec-gap`.
- **Proposed row:** new `ASSUMED`: "The strict presets judge password hashing by `memory_hard`
  alone. A minimum per cost needs a requirement field that compares, the numbers, and a new
  preset name. Amends RFC 0110 §5.8's 'the preset's own thresholds'."

## D-1256 — What the presets carry beyond the table

- **Touches:** §5.5 (`CryptoPolicy`, `reporting()`: "the same policy in report mode: the canary
  step"; "A requirement's id is its purpose, dotted when one purpose has two"); §5.4's matching;
  §5.6's log line.
- **Built:**
  - Requirements follow the table's row order, with the ids it gives. `suites` is `None`, so every
    catalogued suite outside `REVIEW_REQUIRED` may issue, read and verify, as under `COMPATIBLE`;
    `evidence_ttl` is the default 15 minutes.
  - `reporting()` is `attrs.evolve(self, mode="report")`: the name stays, so the canary's log
    lines name the policy that will enforce, with the mode beside it. On a policy already in
    report mode it returns an equal policy.
  - A requirement with no scope or prefix also judges scoped and prefixed records, as §5.4 matches.
    Under `PQ_HIGH`, `signature` judges a signing root's records too (category 5, remote,
    verified), and `aead_storage` judges a `plaintext:` decoder, which names the keyring's suite.
- **Evidence:** `test_assurance.py::TestStrictPresets::test_snapshot`,
  `::test_reporting_is_the_same_policy_in_report_mode`,
  `::test_only_the_diverse_preset_asks_a_root_for_two_families`.
- **Class:** `spec-gap`.
- **Proposed row:** new `ASSUMED`: "`reporting()` changes only `mode`; the name stays. The strict
  presets set no `suites` table and the default `evidence_ttl`. Amends §5.5."

## Close-out: `LOCKED` rows

- **Row 1, honored.** The presets are independent bundles and nothing orders them: no score,
  level or comparison exists, every preset has epoch 0 (D-1253), and `satisfied` stays the
  conjunction. The docs and docstrings say the names are not an order.
- **Row 2, honored.** `assess` is unchanged but for step 7's added loop, which only adds a `fail`.
  A synthetic key backend fails `key_wrap` under each preset
  (`TestStrictPresets::test_software_custody_wraps_under_the_standard_preset_only`), and a purpose
  nothing reports reads `unknown`, never `pass` (D-1251).
- **Row 3, honored.** No suite is added; every suite a preset names is catalogued and outside
  `REVIEW_REQUIRED` (`::test_they_permit_no_suite_awaiting_review_and_no_p256_hybrid`).
- **Row 4, honored.** No descriptor changes; lifecycle lives in the policies.
- **Row 5, honored.** Preset findings ride the freeze step P1 built: `check_wiring`,
  `build_runtime`, `production_posture_refused` and `Exempt`
  (`test_crypto_assurance_wiring.py::TestStrictPresets`).
- **Row 6, honored.** The presets are passed as `required_crypto`; `required_reach` and
  `required_encryption` are untouched.
- **Row 7, honored.** No code is allocated or changed.
- **Row 37, honored.** `Limitation` is unchanged. A parameter mismatch is a `fail` decided before
  limitations, so a limitation never lifts it (`TestLimitations::test_a_limitation_never_lifts_a_fail`,
  the `kid` case), and a limitation still caps a would-be pass, as for an unenforced hybrid leg
  under each preset (`TestStrictPresets::test_a_leg_passes_only_on_a_permitted_group_observed_live`).

**`OPEN` rows, not settled here:**

- row 30: no preset is a default; `required_crypto` defaults to `None`;
- row 31: no per-scope suite table;
- row 32: the names are §5.5's, `PQ_STANDARD`, `PQ_HIGH` and `PQ_DIVERSE`, unchanged;
- row 33: no startup describe call;
- row 34: no preset requires `transport.auth` (`::test_none_requires_post_quantum_peer_authentication`);
- row 35: `secp256r1mlkem768` is in no preset (`::test_they_permit_no_suite_awaiting_review_and_no_p256_hybrid`).

RFC 0108 row 14, which says RFC 0100 settles it, gets a proposed row in D-1252.

## Close-out: drift total

**Drift count: 0.** Seven entries, D-1250 to D-1256: six `spec-gap` and one `discovery`.

## Close-out: accepted rows

The maintainer accepted every row proposed by Unit 84 on 2026-12-10. They are RFC 0100 rows 60
to 65, for D-1250, D-1251 and D-1253 to D-1256, and RFC 0108 row 17 for D-1252, which settles
that RFC's row 14 for now. Row 60 amends row 57. Row 64, which amends RFC 0110 §5.8, sits with
the strict presets in RFC 0100.

---
