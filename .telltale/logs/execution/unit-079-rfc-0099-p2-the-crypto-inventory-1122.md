# Unit 79 · RFC 0099 P2 — the crypto inventory (#1122)

Branch `feat/crypto-inventory`, PR #1122. §9's P2: `forze crypto inventory --json`, `CRYPTO_METRIC_LABELS`
and its test, the secrecy and layering tests, and the CLI reference page. The inventory reads
what the deps registry's freeze kept, `crypto_assessment` and the crypto posture findings, and
calls no reporter itself (D-1001), so a composition wired as modules and as the `Deps` they build
prints the same document. What it cannot observe reads `unknown`, and nothing it lists reads as a
pass without a finding that says so. It reads and reports only: no default changes and nothing a
deployment stores is touched. Row 12, the only `OPEN` row, is decided as an operator file
(D-1010). No `LOCKED` row was departed from. `--cbom`, `doctor`, `Exempt`s and `dynamic` routes
are P3's or wait on a reporter (D-1007, D-1008, D-1015).

**Drift count: 1.** Sixteen entries, D-1000 to D-1015: fifteen `spec-gap`, one `drift`. The drift
is D-1014: the first pass gave a document or counter spec no record of its own unless it sealed
fields, though §6 asks for a record per document surface and SQLite seals every such row by
default. It was fixed on the branch (the `🐛 fix(cli)` commit). The spec gaps are the record's
shape and joins (D-1000 to D-1006), what the inventory cannot reach yet (D-1007, D-1008, D-1015),
and the details §5.6 leaves open (D-1009 to D-1013).

Thirty-two deliberate breaks, one per check. Each was applied to the committed code, checked to
have applied, run against the tests, and restored with `git checkout --`. Thirty-one failed a test
at once. One survived the first pass: dropping the filter that keeps `posture_findings` to crypto
ones, since no composition in the suite raised a finding of another source. The `✅ test(cli)`
commit adds a provider whose own finding names a route, and the break then failed it. One break
leaked provider state into the output to show the planted-value test sees a leak; it named the
KMS key id, the tenant id and the master key. Every case of the new test module fails against the
source before the branch, where the command does not exist, and the metric-label test fails there
on the missing constant.

## D-1000 — A record per reported component and purpose, and one per sealed spec surface

- **Touches:** row 11 (`ASSUMED`): the inventory reads every source from the loaded
  composition; §5.6's sources 1 and 2 and its JSON, whose example record is a surface
  (`document:orders`).
- **Built:**
  - Each evidence record the freeze collected becomes one inventory record whose `surface` is
    the record's `component`, such as `crypto.kms`, `crypto.keyring/fzev1` or
    `authn.api_key:partner`.
  - With `--specs`, each catalogued spec adds one record per sealed field set: `encrypted`
    under `aead_storage`, `searchable` under `deterministic`, with the spec's label
    (`document:orders`) as its `surface` (D-1004, D-1005).
  - Identical records collapse to one. `CryptoDepsModule` registers its key backend beside the
    keyring that holds it, so the freeze reports the backend twice (D-892), and a duplicate
    line would say nothing new. Records are sorted by surface and purpose, so two runs over one
    composition print the same bytes.
- **Evidence:** `test_crypto_inventory.py::test_a_composition_lists_each_component_and_sealed_surface`,
  `::test_a_backend_reported_twice_is_listed_once`.
- **Class:** `spec-gap`. §5.6's example has a surface for every record and does not say what a
  record is when evidence names components, not surfaces.
- **Proposed row:** new `ASSUMED`: a record is one reported `(component, purpose)` or one sealed
  field set of a catalogued spec; identical records collapse.

## D-1001 — The inventory reads what the freeze kept

- **Touches:** row 11 (`ASSUMED`); §5.6 (`--deps` "freezes it if needed and walks
  `store.providers()` ..., exactly as posture polling does").
- **Built:**
  - The command freezes a `DepsRegistry`, or takes a `FrozenDepsRegistry` as it is, and reads
    its `crypto_assessment`: the evidence and the findings the freeze judged. It reads the crypto
    entries of `posture_findings` too. It never calls a module's or a provider's
    `crypto_evidence()` itself.
  - A production posture reads the same frozen result, so this is how posture polling reads it.
    The freeze collected that evidence from `store.providers()`, and every shipped reporter is a
    provider, so the records read the same over modules and over the `Deps` they build.
  - Polling the providers again was rejected. Its findings could disagree with the ones the
    freeze judged, since the freeze also adds its entropy record.
  - A `FrozenDepsRegistry` built by hand carries no assessment. It exits 78 and says to freeze a
    `DepsRegistry`, rather than print an inventory with nothing in it.
- **Evidence:** `grep -rn "def crypto_evidence" src` lists providers only (key backends, keyring,
  envelope cipher, deterministic ciphers, archive sealer, mocks, the authn module's
  `_CryptoEvidence` provider, `ConfigurableLocalApiKeyVerifier`);
  `test_crypto_inventory.py::test_modules_and_built_deps_print_the_same_inventory`,
  `::test_a_frozen_registry_built_by_hand_is_a_configuration_error`.
- **Class:** `spec-gap`. §5.6 says to walk the providers and does not say whether the inventory
  walks them again or reads the frozen result.
- **Proposed row:** 11 amendment `ASSUMED`: the inventory reads `crypto_assessment` and the crypto
  `posture_findings` of the frozen registry, and calls no reporter itself.

## D-1002 — What each field reads when evidence says nothing

- **Touches:** §5.6's JSON (`suite` "or `unknown`", `provider_namespace` "never a key id",
  `key_count` "a count only", `evidence` "RFC 0100 level, or `unknown`"); RFC 0100 row 2
  (`LOCKED`): `unknown` is never `pass`.
- **Built:**
  - `suite`: the negotiated suite, else the configured one, else `unknown`.
  - `provider_namespace`: the record's `implementation`. For a key backend that is its namespace
    (`aws-kms`, `forze_kms.local`); for a keyring record it is the AEAD class (`AesGcmAead`). No
    evidence field holds a namespace apart from `implementation`.
  - `key_count`: `unknown` on every record. No evidence field carries a count of key versions, so
    no record can state one.
  - `evidence`: the record's level, or `unknown` when no record serves the surface.
- **Evidence:** `src/forze/application/contracts/crypto/assurance.py` (`CryptoEvidence` has no
  count field); `test_crypto_inventory.py::test_a_surface_nothing_reports_reads_unknown`.
- **Class:** `spec-gap`. The JSON names `provider_namespace` and `key_count`, and RFC 0100's
  evidence carries neither.
- **Proposed row:** none for `provider_namespace`. `key_count` takes a count when evidence
  carries one, and `unknown` until then.

## D-1003 — Five fields the RFC's record does not list

- **Touches:** unlisted. Nearest: row 2 (`LOCKED`): an allowlist schema with no free-text field;
  §5.6 (`--specs` "adds each route's encrypted, searchable and record-bound field sets"); RFC
  0100 §5.9 (`fzsiv1/aes-256-siv`'s leakage is "printed beside every searchable surface
  (0099 ...)"); the brief's rule that what cannot be observed shows as `unknown` or
  `unobservable`, never as passing.
- **Built:** every record also carries:
  - `limitations`: the record's closed limitation codes, so a presence record reads
    `unobservable` instead of a plain `configured`;
  - `synthetic`: whether a test double reported it, which no policy needs to ask about;
  - `leakage`: the catalogued suite's leakage, or `unknown` without a suite;
  - `fields` and `record_bound`: a spec record's sealed fields and `binds_record_id`, `null` on
    a component record.

  Each holds a closed code, a bool, or a field name. A field name is the application's own text,
  as a route name is, and §5.6 says `--specs` adds the field sets.
- **Evidence:** `test_crypto_inventory.py::test_a_presence_record_reads_unobservable`,
  `::test_a_test_double_is_flagged_without_a_policy`,
  `::test_a_composition_lists_each_component_and_sealed_surface` (leakage and field sets).
- **Class:** `spec-gap`. No row is departed from: row 2 holds, since no added field can carry a
  secret, key id, ciphertext or tenant id.
- **Proposed row:** §5.6 amendment `ASSUMED`: a record carries `limitations`, `synthetic`,
  `leakage`, `fields` and `record_bound` besides the JSON's ten fields.

## D-1004 — A sealed field set takes the evidence of the component that seals it

- **Touches:** §5.6's source 2 and its example (`document:orders` with a suite and a namespace).
- **Built:** an `encrypted` set is sealed by the keyring under `KeyringDepKey` in the whole-value
  format, so its record copies the `crypto.keyring/fzev1` record: suite, namespace, level,
  limitations and findings. A `searchable` set copies the `crypto.deterministic` record. With no
  such record the spec record reads `unknown`. A keyring reporting several data-key sizes gives
  one spec record per size, as it gives one keyring record per size.
- **Evidence:** `src/forze/application/integrations/crypto/keyring.py` (`crypto_evidence` names
  `crypto.keyring/fzev1`); `src/forze/application/integrations/crypto/deterministic.py`
  (`DeterministicCipherDepKey.name`);
  `test_crypto_inventory.py::test_a_composition_lists_each_component_and_sealed_surface`,
  `::test_a_surface_nothing_reports_reads_unknown`.
- **Class:** `spec-gap`. The example joins a surface to a suite and a namespace without saying
  how.
- **Proposed row:** new `ASSUMED`: an `encrypted` set reports through the keyring's whole-value
  record and a `searchable` set through the deterministic cipher's.

## D-1005 — A surface its backend seals by configuration reads `unknown`

- **Touches:** §6 ("A mock composition with document, search and object surfaces yields one record
  per surface, with the expected purpose and suite"); the brief's rule that what cannot be
  observed is never left out.
- **Built:** with `--specs`, each catalogued spec on the `storage`, `outbox`, `queue`, `stream`,
  `pubsub` or `idempotency` plane gets one `aead_storage` record that reads `unknown`. Whether
  such a surface is sealed is set in its backend's configuration (`encrypt=True`,
  `encrypt_result=True`, an outbox tier), which neither the spec nor any evidence carries, so the
  inventory cannot see it. §6's "expected suite" for an object surface cannot be built: no record
  states one.
- **Evidence:** `pages/docs/reference/encryption-matrix.md` § Whole-payload & object surfaces
  (coverage set by backend configuration);
  `test_crypto_inventory.py::test_a_composition_lists_each_component_and_sealed_surface` (the
  storage record).
- **Class:** `spec-gap`.
- **Proposed row:** new `ASSUMED`: a catalogued spec whose sealing is backend configuration
  reads `unknown` until its backend reports evidence.

## D-1006 — Where findings go, and the policy beside them

- **Touches:** §5.6's source 3 and the record's `findings`.
- **Built:**
  - A finding goes on each record whose component it names, when the purpose of the finding's
    requirement is the record's. `authn.api_key` reports `bearer_secret` and `mac`, so the
    component alone would put a `mac` finding on the bearer record. Purposes are compared by
    value (D-896).
  - A finding no record matched (`no_reporter`, `no_component`) has no component. It goes in a
    top-level `findings` list, so it is never left out.
  - A top-level `policy` gives the assessed policy's name and mode, or `null`, since a finding
    means nothing without the policy it was judged under.
- **Evidence:** `test_crypto_inventory.py::test_findings_land_on_the_record_of_their_purpose`,
  `::test_a_requirement_nothing_matched_is_listed_at_the_top`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-1007 — Declared exceptions: legacy allowances only

- **Touches:** §5.6's source 7 (legacy allowances, RFC 0103's `LegacyPlaintext` entries, and
  posture `Exempt`s whose target is a crypto finding); RFC 0100 §9 ("the inventory lists
  exemptions").
- **Built:**
  - Each requirement with `legacy_suites` appears in a top-level `exceptions` list as its kind
    (`legacy_suites`), its target (the requirement id) and its expiry. The suites and the owner
    stay in the declaration, as §5.6 says of free text.
  - The crypto posture findings the freeze escalated appear in a top-level `posture_findings`
    list, as target and `exemptable`.
  - `Exempt`s are not listed. They live on `ProductionPosture`, which the application gives the
    runtime or `check_wiring`, and `--deps` names a registry that does not hold it.
  - RFC 0103 has not shipped `LegacyPlaintext`, so there is nothing to read.
- **Evidence:** `src/forze/application/execution/posture.py` (`ProductionPosture.exempt`);
  `grep -rn LegacyPlaintext src` finds nothing;
  `test_crypto_inventory.py::test_legacy_allowances_and_crypto_posture_findings_are_listed`.
- **Class:** `spec-gap`. Where the exemptions live could have been read before code.
- **Proposed row:** new `ASSUMED`: the inventory lists `Exempt`s once it can read the posture,
  through a flag of its own or through `doctor` (P3).

## D-1008 — No record reads `dynamic`

- **Touches:** §5.6's JSON (`surface`: "dynamic tenant routes appear as `dynamic`, never
  resolved"); §6 ("A tenant-resolver route appears as `dynamic`").
- **Built:** nothing. A surface comes from a spec's name or an evidence record's component, and
  both are static. A tenant resolver is a backend configuration detail, such as a Postgres
  relation resolver, and neither the spec registry nor any evidence carries it. The inventory
  resolves no tenant, so no tenant id can reach the output this way. §6's case is not built.
- **Evidence:** `src/forze_postgres/execution/deps/owned.py` (`_is_dynamic` reads the Postgres
  config); `src/forze/application/contracts/inventory/value_objects.py` (a `SpecRef` is a plane
  and a name).
- **Class:** `spec-gap`.
- **Proposed row:** new `ASSUMED`: `dynamic` appears when a reporter states that a component's
  route is resolved per tenant.

## D-1009 — The ciphertext refusal also reads base64, and exits 78

- **Touches:** row 2 (`LOCKED`); §5.6 ("The serializer also refuses any string that matches the
  envelope prefixes (`FZEv`, `FZEc`, `__fz_enc__`)").
- **Built:** before printing, every string in the output, keys included, is checked for `FZEv`,
  `FZEc`, `__fz_enc__` and `ENVELOPE_B64_PREFIX`. A stored sealed field is the base64 of its
  envelope, which starts with `RlpF` and never contains `FZEv`. A match exits 78, naming the
  field's path and not its value; a key that matches is named by its position in its object.
  The strings come from the composition (component, route and field names), so the remedy is a
  configuration change.
- **Evidence:** `src/forze/base/crypto/envelope.py` (`ENVELOPE_B64_PREFIX`);
  `test_crypto_inventory.py::test_a_value_shaped_like_ciphertext_is_refused_unechoed`,
  `::test_a_ciphertext_shaped_key_is_named_by_position`.
- **Class:** `spec-gap`. The RFC names the raw prefixes and no exit code.
- **Proposed row:** none.

## D-1010 — Row 12: retention is an operator file

- **Touches:** row 12 (`OPEN`): where declared retention lives, "settled by RFC 0100"; §5.6's
  source 6.
- **Built:** the operator file, P2's default. RFC 0100 added no retention field to
  `CryptoRequirement`, so nothing else could hold it. `--retention FILE` takes a JSON object from
  a listed surface to a duration or `"indefinite"`. The duration is matched whole, so `"7y\n"` is
  refused. A key the inventory does not list is named by its 1-based position. A file that
  cannot be read or parsed, or is not an object, exits 2 without echoing its text. A surface with
  several records gives each of them its retention.
- **Evidence:** `grep -n -i retention rfcs/0100-*.md` finds nothing;
  `test_crypto_inventory.py::TestRetention`.
- **Class:** `spec-gap`, `decided`: the row is `OPEN`, and RFC 0100, which was to settle it,
  did not.
- **Proposed row:** 12, settled `ASSUMED`: retention is an operator file merged at export; a field
  on `CryptoRequirement` is not added.

## D-1011 — `--json` is required

- **Touches:** row 11 (`ASSUMED`); §5.6's synopsis, which writes `--json` unbracketed.
- **Built:** without `--json` the command exits 2 and says JSON is the only format. P3's
  `--cbom` would be the second format.
- **Evidence:** `test_crypto_inventory.py::test_without_json_it_is_a_usage_error`.
- **Class:** `spec-gap`. The synopsis marks the flag as required and says nothing about leaving it
  out.
- **Proposed row:** none.

## D-1012 — The metric-label test finds every crypto instrument by its constant

- **Touches:** row 13 (`ASSUMED`); §5.6 ("A unit test asserts that every instrument a crypto
  module registers stays within it").
- **Built:** `CRYPTO_METRIC_LABELS` holds the six keys bare, in `contracts/crypto/assurance.py`.
  The test runs `instrument_crypto` on a meter it reads back, strips `forze.crypto.` from each
  label, and allows only the set plus the grandfathered `forze.keyring` and `forze.crypto.path`.
  It also requires a data point from every `CRYPTO_*_COUNTER` constant in `observability.py`, so
  a crypto instrument added without its constant, or never observed, fails it.
- **Evidence:** `test_crypto_telemetry.py::test_every_crypto_instrument_stays_within_the_label_vocabulary`.
- **Class:** `spec-gap`. The RFC does not say how the test finds "every instrument".
- **Proposed row:** none.

## D-1013 — A graph's sealed kinds are surfaces of their own

- **Touches:** §5.6's source 2 (`--specs` "adds each route's encrypted, searchable and
  record-bound field sets").
- **Built:** a graph module spec declares field encryption per node and edge kind, not on the
  module. Each kind with a non-empty policy is a surface named `graph:<module>/<kind>`, so two
  kinds sealing different fields stay apart. A kind with no policy adds nothing.
- **Evidence:** `src/forze/application/contracts/graph/specs.py` (`encryption` on
  `GraphNodeSpec` and `GraphEdgeSpec`);
  `test_crypto_inventory.py::test_a_graph_reports_each_sealed_kind`.
- **Class:** `spec-gap`. §5.6 speaks of a route's field sets, and a graph route has one per kind.
- **Proposed row:** none.

## D-1014 — A document or counter spec gets a whole-payload record

- **Touches:** §6 ("A mock composition with document, search and object surfaces yields one record
  per surface"); the brief's rule that what cannot be observed is never left out; D-1005.
- **Built:** the first pass gave a document spec records only for its sealed field sets, and a
  counter spec none, so a document sealing no field had no record. SQLite seals every document
  and counter row by default, and that is the backend's choice, which no spec or evidence
  carries. Each spec on the `document` or `counter` plane now gets the whole-payload
  `aead_storage` record D-1005 gives object storage and messaging, with `fields` set to `null`,
  reading `unknown`. A document that seals fields keeps those records beside it. Records sort by
  `fields` after surface and purpose, so the two `aead_storage` records of one document keep
  their order.
- **Evidence:** `pages/docs/reference/encryption-matrix.md` § Sealed by default (SQLite documents
  and counters);
  `test_crypto_inventory.py::test_a_composition_lists_each_component_and_sealed_surface`
  (`document:notes` and `counter:visits` whole-payload records).
- **Class:** `drift`. §6 asks for a record per document surface, and the first pass built a
  document sealing no field without one. Found while writing the reference page, fixed on the
  branch.
- **Proposed row:** D-1005's row widened: a catalogued spec on the `document`, `counter`,
  `storage`, `outbox`, `queue`, `stream`, `pubsub` or `idempotency` plane gets a whole-payload
  record reading `unknown` until its backend reports evidence.

## D-1015 — §6's content cases, as far as a reporter exists

- **Touches:** §6's inventory content cases (a mock composition; a provider without evidence;
  RFC 0105's migration evidence as `observed_suites` counts and `evidence_expires_at`).
- **Built:**
  - The content test composes a keyring over `LocalKeyManagement` rather than the mock module,
    since `MockKeyManagement` reports itself synthetic and matches no requirement. The mock
    backend has its own case: it reads `synthetic` and raises its posture finding.
  - A provider without evidence: a key backend of the application's own reads `unobservable`
    and `unknown`, never a guessed suite; a sealed set nothing reports reads `unknown`.
  - RFC 0105 ships no reporter of observed suites yet, so the migration case uses a reporter of
    the application's own. Its suites print as counts and its expiry in UTC, and the key id it
    puts in `provider_version` and `parameters` stays out, since neither is on the allowlist.
- **Evidence:** `grep -rn "observed_suites=" src` finds no reporter outside the contract;
  `test_crypto_inventory.py::test_a_composition_lists_each_component_and_sealed_surface`,
  `::test_a_test_double_is_flagged_without_a_policy`,
  `::test_a_presence_record_reads_unobservable`,
  `::test_a_surface_nothing_reports_reads_unknown`,
  `::test_migration_evidence_prints_counts_and_expiry_only`.
- **Class:** `spec-gap`. RFC 0105's reporter not having shipped could be read before code.
- **Proposed row:** none. The migration case moves onto RFC 0105's reporter when it ships.

## Close-out: `LOCKED` rows

- **Row 1, honored.** The inventory is derived from the composed application alone. The command
  reads the frozen deps registry and the spec registry it is pointed at, and never the census:
  `grep -n "census" src/forze_cli/crypto.py` prints nothing, and nothing under `tools/` or
  `tests/` is imported by `src/forze_cli`.
- **Row 2, honored.** Each record is built field by field from an allowlist (`_record`); the
  evidence's `parameters`, `provider_version`, `scope`, `custody` and a requirement's `owner` are
  never read into it. Identifiers the application declares (component, spec, field, policy and
  requirement names) are exported as written, as row 2 says of route names. A string carrying an
  envelope marker refuses the export (D-1009), and a retention file's values and unlisted keys
  are never echoed (D-1010). The planted-value test searches the output for the KMS key id, tenant
  id, master key, deterministic root, pepper and a sealed value, raw, base64, URL-safe base64,
  unpadded base64 and hex, and the metric labels are closed by `CRYPTO_METRIC_LABELS`:
  `test_crypto_inventory.py::test_no_planted_secret_reaches_the_output`,
  `::test_only_crypto_posture_findings_are_listed`,
  `::test_migration_evidence_prints_counts_and_expiry_only`, `::TestRetention`,
  `test_crypto_telemetry.py::test_every_crypto_instrument_stays_within_the_label_vocabulary`.
- **RFC 0100 row 2, honored.** No record reads `pass` without a finding that says so. A field
  with no evidence reads `unknown` (D-1002), a surface nothing reports keeps its record (D-1004,
  D-1005, D-1014), and `key_count` is `unknown` on every record:
  `test_crypto_inventory.py::test_a_surface_nothing_reports_reads_unknown`,
  `::test_a_presence_record_reads_unobservable`.

**Drift count: 9.** Twenty-four entries, D-1000 to D-1023: fifteen `spec-gap`, nine `drift`.
D-1016 to D-1023 were raised by a review of the branch, and each is a defect fixed on it. Three
broke row 2's promise that the command prints no ciphertext or secret: a finding's log line
(D-1016), a load error (D-1018) and a retention error (D-1020). Two broke RFC 0100 row 2's
promise that nothing unobserved reads as passing: a sealed set copied a pass with nothing serving
its spec (D-1017), and a record with no evidence stated `synthetic: false` and no limitations
(D-1023). The rest are a crash on a nested retention file (D-1019), output that depended on
registration order (D-1021) and a parity claim the registry does not keep (D-1022). The fixes
added fifteen breaks, each applied to the committed code, checked to have applied, run, and
restored with `git checkout --`. Each failed a test at once. Every new test failed before its
fix, except D-1022's, which is a docs change with no test.

## D-1016 — The freeze's finding logs no longer reach the command's output

- **Raised by a review of the branch.**
- **Touches:** row 2 (`LOCKED`); D-1009.
- **Built:** the freeze logs each finding as `Crypto finding crypto:<requirement>:<component>`,
  before the ciphertext refusal runs, so a component shaped like ciphertext reached stderr while
  the command refused to print it. The deps registry's log records are now dropped while the
  composition loads and freezes, by a filter on its logger that is removed on exit. Loading is
  covered too, since a factory or a module may freeze the registry itself. Every finding is in
  the printed inventory, so nothing is lost.
- **Evidence:** `test_crypto_inventory.py::test_a_value_shaped_like_ciphertext_is_refused_unechoed`
  (now under a policy, frozen by the command and by a factory, reading the captured log and
  checking the filter is gone afterwards).
- **Class:** `drift`. Row 2 and D-1009 promise the value is never echoed, and the refusal path
  echoed it.
- **Proposed row:** none.

## D-1017 — A sealed field set takes the sealer's evidence only where its spec is served

- **Raised by a review of the branch.**
- **Touches:** RFC 0100 row 2 (`LOCKED`): `unknown` is never `pass`; D-1004.
- **Built:** D-1004 copied the keyring's or the deterministic cipher's record onto a sealed set
  whenever the sealer was wired, so a composition that shares the spec registry but serves no
  document printed its documents as sealed and passing. The record now copies the sealer's
  evidence only when the registry would resolve one of the ports of the spec's plane under the
  spec's name, through `FrozenDeps.resolvable` with the plane's keys from `PLANE_DEP_KEYS`: a
  provider registered for that route, or for every route. Otherwise it reads `unknown`.
- **Evidence:** `test_crypto_inventory.py::test_a_sealed_set_takes_the_sealer_s_evidence_only_where_its_spec_is_served`
  (no backend, a routed backend, one routed for other names, and a plain backend, each wired as
  modules, as built `Deps` and mixed).
- **Class:** `drift`.
- **Proposed row:** D-1004's row amended: a sealed set reports through its sealer only where the
  registry serves the spec.

## D-1018 — A load failure prints its type, not its message

- **Raised by a review of the branch.**
- **Touches:** row 2 (`LOCKED`); the brief's rule that no connection credential is printed.
- **Built:** the inventory reused `forze schema`'s loader, which printed an `ImportError`'s,
  `AttributeError`'s or `ValueError`'s message and let anything else out as a traceback. A
  pydantic validation error at import carries its input value, and a syntax error's traceback
  shows its source line, so either could print a DSN with its password. The shared loader now
  exits 78 on any failure while importing or building the target, with the error's type alone,
  and the module's name for `ModuleNotFoundError`. A configuration refusal keeps its summary. This
  changes `forze schema` too: a target that crashes while building exits 78 rather than 1 with a
  traceback, and the changelog says so under `Fixed`.
- **Evidence:** `test_schema_command.py::test_a_target_that_fails_to_load_prints_its_error_type_not_its_message`
  (`schema sql --deps`, `schema sql --specs` and `crypto inventory --deps`),
  `::test_a_missing_module_is_named`, `::TestSql::test_a_bug_in_a_factory_prints_its_type_only`,
  `::test_a_bug_in_the_deps_module_prints_its_type_only`.
- **Class:** `drift`. The loader could have been read before the command reused it.
- **Proposed row:** none.

## D-1019 — A retention file nested too deep is refused

- **Raised by a review of the branch.**
- **Touches:** D-1010 (a file that cannot be parsed exits 2).
- **Built:** a file nested deeper than the parser recurses raised an uncaught `RecursionError`.
  It is now refused with exit 2 like any other unreadable file.
- **Evidence:** `test_crypto_inventory.py::TestRetention::test_a_file_that_is_not_an_object_is_refused_unechoed`
  (`too-deep`).
- **Class:** `drift`. D-1010 refuses a file that does not parse, and this one crashed instead.
- **Proposed row:** none.

## D-1020 — A retention error names its entry by position

- **Raised by a review of the branch.**
- **Touches:** row 2 (`LOCKED`); §6 (a planted retention string "appears in neither the output
  nor the error"); D-1010.
- **Built:** a value that was not a retention named its surface, and the error ran before the
  ciphertext refusal, so a surface shaped like ciphertext was echoed. Every retention error now
  names the entry by its 1-based position and echoes neither key nor value.
- **Evidence:** `test_crypto_inventory.py::TestRetention::test_an_entry_for_a_ciphertext_shaped_surface_is_named_by_position`,
  `::test_a_value_that_is_not_a_retention_is_refused_unechoed`.
- **Class:** `drift`.
- **Proposed row:** none.

## D-1021 — Tied records keep one order

- **Raised by a review of the branch.**
- **Touches:** D-1000 ("two runs over one composition print the same bytes").
- **Built:** two records of one surface, purpose and field set, such as one purpose reported by
  two implementations, kept registration order, so swapping two registrations changed the
  output. The serialized record is now the last sort key. The stability test ran one composition
  twice and could not see it.
- **Evidence:** `test_crypto_inventory.py::test_records_tied_on_surface_and_purpose_print_in_one_order`.
- **Class:** `drift`. D-1000 claimed stable output, and the sort left ties to registration.
- **Proposed row:** none.

## D-1022 — The wiring parity claim covers what providers report

- **Raised by a review of the branch.**
- **Touches:** D-1001; the reference page.
- **Built:** the page said the inventory reads the same records however the application is
  wired. The freeze also reads a deps module that reports evidence or posture findings itself,
  and built `Deps` carry no module, so such a module's records appear only when it is passed as
  a module. That is the registry's behaviour, so the page now scopes the claim to what registered
  providers report, which every forze component does, and says what a module of the
  application's own loses. No code changed.
- **Evidence:** `pages/docs/reference/crypto-cli.md` § Commands;
  `src/forze/application/execution/deps/registry.py` (`_provider_findings`, and evidence read
  from modules only when they are passed as modules).
- **Class:** `drift`. The claim was written wider than D-1001's evidence.
- **Proposed row:** none.

## D-1023 — A record with no evidence states nothing about synthesis or limitations

- **Raised by a review of the branch.**
- **Touches:** RFC 0100 row 2 (`LOCKED`); D-1003; the brief's rule that what is not observed
  shows as `unknown` or `unobservable`.
- **Built:** a record nothing reports, such as a whole-payload record or a sealed set whose spec
  is not served, printed `synthetic: false` and `limitations: []`, two facts nothing observed.
  Both are now `null` without evidence, and the reference page's field table says so.
- **Evidence:** `test_crypto_inventory.py::test_a_surface_nothing_reports_reads_unknown`
  (the unserved searchable set and the `counter:visits` whole-payload record).
- **Class:** `drift`.
- **Proposed row:** D-1003 amended: `synthetic` and `limitations` are `null` on a record with no
  evidence.

## Close-out, revised: `LOCKED` rows

The close-out above claimed rows 2 and RFC 0100 row 2 honored, and the review found five ways
the first pass broke them (D-1016 to D-1018, D-1020, D-1023). With the fixes:

- **Row 1, honored,** unchanged.
- **Row 2, honored.** No path of the command prints ciphertext, a secret or a credential: not a
  finding's log line, a load error or a retention error. The planted-value and refusal tests
  now cover those paths:
  `test_crypto_inventory.py::test_a_value_shaped_like_ciphertext_is_refused_unechoed`,
  `::TestRetention`,
  `test_schema_command.py::test_a_target_that_fails_to_load_prints_its_error_type_not_its_message`.
- **RFC 0100 row 2, honored.** A sealed set copies a pass only where its spec is served, and a
  record with no evidence states no fact:
  `test_crypto_inventory.py::test_a_sealed_set_takes_the_sealer_s_evidence_only_where_its_spec_is_served`,
  `::test_a_surface_nothing_reports_reads_unknown`.

## D-1024 — Every command that loads an app target names a failed load by its type

- **Raised while fixing D-1018:** the same loading code stood in four other commands.
- **Touches:** row 2 (`LOCKED`); D-1018; the brief's rule that no connection credential is
  printed.
- **Built:** `forze ops` printed a failed import's traceback without locals, but with its
  message. `forze load run` printed the message of an `ImportError`, `AttributeError` or
  `ValueError` and a traceback for anything else. `forze mock serve` and every `forze dst`
  command let the error out as a traceback, and `forze dst replay` printed its message. Each can
  carry a DSN, as D-1018 found. One helper in the loader, `describe_load_failure`, now words
  every failed load: a configuration refusal by its summary, the loader's own refusal of a
  reference by its guidance, anything else by its type alone, with the missing name for a
  `ModuleNotFoundError` or an `AttributeError`. `forze schema`'s loader uses it too. Eleven load
  sites in four commands route through it: `ops` (one), `load run` (one), `mock serve` (import
  and factory), and `dst` (`run`, `coverage`, `topology`, `derive`, the corpus and the controls
  of `campaign`, and `replay`). Each keeps the code it gives any target it refuses: 78 for
  `ops` and `dst`, 2 for `load run`, which keeps 1 for a crossed gate, and 1 for `mock serve`.
  `dst replay` names the type and skips the target's seeds, as before. The changelog's `Fixed`
  bullet now names every command. The load matrix moved to `test_load_failures.py`, so D-1018's
  and the revised close-out's `test_schema_command.py` citations of it and of
  `test_a_missing_module_is_named` now live there.
- **Evidence:** `test_load_failures.py::test_a_target_that_fails_to_load_prints_its_error_type_not_its_message`
  (four failing sources across `schema sql --deps`, `--specs`, `crypto inventory`, `ops list`,
  `load run`, `mock serve`, `dst run` and `dst campaign`: 31 cases, a corpus never being
  called), `::test_a_replayed_target_that_fails_to_load_is_named_by_its_error_type`,
  `::test_a_missing_module_or_attribute_is_named`, `::test_the_loader_s_own_refusal_keeps_its_guidance`;
  `test_ops_commands.py::TestFindingTheDeclaration::test_a_failing_import_prints_its_error_type_and_exits_78`,
  `test_mock_command.py::TestMockServe::test_a_factory_that_fails_on_the_inside_is_named_by_its_type`.
  Twenty-six new cases failed before the fix, and seven updated ones. Sixteen breaks, one per
  path, each applied to the committed code, checked to have applied, run, and restored with
  `git checkout --`. Each failed a test.
- **Class:** `drift`. D-1018's fix covered the loader the inventory reuses, and the class
  covered every command that loads a target.
- **Proposed row:** none.

**Drift count: 10.** Twenty-five entries, D-1000 to D-1024: fifteen `spec-gap`, ten `drift`.
D-1024 extends D-1018 to the other four commands that load an app target.

## D-1025 — An exit or a freeze failure while loading is named by its type

- **Raised by a review of the PR.**
- **Touches:** row 2 (`LOCKED`); D-1018; D-1024.
- **Built:** D-1024's catch was `Exception`, and `SystemExit` is not one, so an app module or
  factory calling `sys.exit("…")` reached Python, which printed the string, in every command
  but `forze load run`. That one caught it and printed the status. `forze crypto inventory`
  re-raised any failure but a configuration refusal from the freeze, which builds the modules
  and asks each provider for its evidence, so a reporter's error printed its message and
  traceback. Every place a command runs the app's code while it loads, builds or freezes the
  target now goes through one context manager in the loader, `loading(what, code)`, over
  `APP_FAILURES`: `Exception` and `SystemExit`, never `KeyboardInterrupt`. A `SystemExit` is
  named by its type and its status is never printed. Thirteen sites: D-1024's eleven, the
  freeze, and `dst campaign` reading its corpus whole, since iterating it runs app code too.
  `dst replay` and `load run`, which word their own lines, catch `APP_FAILURES`. Two more
  places run app code and were found by the same sweep. Reading a factory's signature runs its
  `__signature__`, so any failure there now reads as a signature that cannot be read, without
  its message. A scenario that exits during `load run` no longer prints its status either. A
  configuration refusal still keeps its summary, which an app can raise too: that was M3's
  decision and is unchanged.
- **Evidence:** `test_load_failures.py::test_a_target_that_fails_to_load_prints_its_error_type_not_its_message`
  (two exit sources, at import and in a factory: 48 cases, two skipped as a corpus is never
  called),
  `::test_a_replayed_target_that_fails_to_load_is_named_by_its_error_type`,
  `::test_a_composition_that_fails_to_freeze_is_named_by_its_error_type` (a reporter raising
  and exiting), `::test_a_misuse_corpus_that_fails_to_iterate_is_named_by_its_error_type`,
  `::test_a_factory_whose_signature_fails_to_read_is_not_echoed`;
  `test_load_command.py::TestRun::test_a_scenario_that_exits_exits_2_not_1`
  (`message_exiting_plan`). Twenty-three new cases failed before the fix. Ten breaks, each
  applied to the committed code, checked to have applied, run, and restored with
  `git checkout --`. Each failed a test.
- **Class:** `drift`. D-1024 named the class as every failure while loading, and caught only
  `Exception` from loading alone.
- **Proposed row:** none.

**Drift count: 11.** Twenty-six entries, D-1000 to D-1025: fifteen `spec-gap`, eleven `drift`.
D-1025 closes what D-1024 left: an exit, and the freeze.

## D-1026 — A graph's node and edge kinds are separate surfaces

- **Touches:** §5's surface naming for a graph's sealed kinds.
- **Built:**
  - A graph module may name a node kind and an edge kind alike. Both were listed as
    `graph:<module>/<kind>`, so two sealed kinds of one name shared a surface. Their records
    collapsed when their policies matched, and a retention file could not tell them apart.
  - They are now `graph:<module>/node/<kind>` and `graph:<module>/edge/<kind>`
    (`src/forze_cli/crypto.py::_sealed_sets`). The reference page says so.
  - Fixed in `5035b51cf`, raised in PR review.
- **Evidence:** `test_crypto_inventory.py::test_a_node_kind_and_an_edge_kind_of_one_name_are_two_surfaces`
  and `::test_a_graph_reports_each_sealed_kind` fail on the previous naming.
- **Class:** `drift`: §5 asks for one identifiable record per sealed surface.
- **Proposed row:** none.

## D-1027 — A sealed search spec is served only by a port that takes its type

- **Touches:** D-1023's rule that a sealed set takes its sealer's evidence only where its spec is
  served.
- **Built:**
  - `_served` asked whether any port of the spec's plane resolved under its name. The search
    plane includes the result-snapshot store, which keeps a search's ordered ids and serves no
    field set. So a snapshot registration alone lent a sealed `SearchSpec` the keyring's
    evidence.
  - `_serving_keys` narrows the search plane to the ports of the spec's own type:
    - query, command and management for a `SearchSpec`;
    - the hub query port for a `HubSearchSpec`;
    - the federated query port for a `FederatedSearchSpec`.
  - Every other plane keeps its ports as they are.
  - Fixed in `5035b51cf`, raised in PR review.
- **Evidence:** `test_crypto_inventory.py::test_a_sealed_set_takes_the_sealer_s_evidence_only_where_its_spec_is_served[snapshot-only-*]`
  (three wirings). Each failed before the fix.
- **Class:** `drift`.
- **Proposed row:** none.

**Drift count: 13.** Twenty-eight entries, D-1000 to D-1027: fifteen `spec-gap`, thirteen `drift`.

## D-1028 — Correction: a load error could print a name the application's code supplied

- **Corrects:** the revised close-out's Row 2, which says "No path of the command prints
  ciphertext, a secret or a credential: not a finding's log line, a load error or a retention
  error". It also corrects D-1024's wording, "with the missing name for a `ModuleNotFoundError` or
  an `AttributeError`".
  - Both held only for names the user's reference spells.
  - `describe_load_failure` printed the name of any `AttributeError` or `ModuleNotFoundError`.
    Python sets that name for a lookup the application's own code makes, such as
    `getattr(settings, value)` or `importlib.import_module(value)`. So a credential-like value
    used as a name could reach stderr through every command that loads a target.
  - Do not rely on the original claim for those names.
- **Built:**
  - `describe_load_failure(error, ref)` names a missing module or attribute only when `ref`, the
    reference the command was given, spells it: a leading run of its module path, or a part of
    its attribute path.
  - Any other missing name is printed as the error's type alone.
  - `loading(..., ref=...)` passes the reference from every command. So do `forze load run` and
    `forze dst replay`, which word their own lines.
  - Fixed in `638d87500`, raised in PR review.
- **Evidence:**
  - Two new failing sources run in every command case and in the replay case:
    `test_load_failures.py::test_a_target_that_fails_to_load_prints_its_error_type_not_its_message[*-attribute-looked-up]`
    and `[*-module-looked-up]`. All 18 failed on the previous source.
  - `::test_a_missing_module_or_attribute_is_named` still passes for a name the reference spells.
  - Two breaks each failed 9 cases: printing an `AttributeError`'s name whatever the reference,
    and the same for a `ModuleNotFoundError`.
- **Class:** `drift`: Row 2 promises no secret in a load error, and this path broke it.
- **Proposed row:** none.

**Drift count: 14.** Twenty-nine entries, D-1000 to D-1028: fifteen `spec-gap`, fourteen `drift`.

---
