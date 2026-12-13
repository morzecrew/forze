# Unit 77 · RFC 0110 P3 — the token-entropy floor and its evidence (#1117)

Branch `feat/token-entropy-evidence`, PR #1117. §12's P3, as far as it can ship before RFC 0100's
P2: §5.8's evidence from `AuthnDepsModule`, carried in the `Deps` it builds (D-941): token
lengths, pepper rings, the HMAC access-token issuer and verifiers, password costs. Presence records
for the verifiers and signers the module cannot see, the local preset's own record, and §5.1's
floor as the `key_256` property a bearer record carries from 32 bytes. Report mode only: nothing is judged without a policy that asks for
`bearer_secret`, `mac` or `password_hash`, so no boot that passes today is refused (D-939). The
strict presets are RFC 0100 P2's and are not built here; their hookup moves there (D-934). Row 1,
the only `OPEN` row, stays open. No `LOCKED` row was departed from. §5.1 and §5.8 ask for
limitation text that RFC 0100's `LOCKED` row 37 refuses, and the records keep to row 37 (D-931,
D-932).

**Drift count: 1.** Ten entries, D-930 to D-939: nine `spec-gap`, one `drift`. The drift is §5.1's
`fail`. A short configured length reads `unknown` (`no_suite`) under a `key_256` requirement,
which enforce mode refuses exactly as it refuses a `fail`. A `fail` needs a catalogue entry or a
way to state a property absent, and both are RFC 0100's (D-930). D-931 and D-932 keep to RFC
0100's closed limitations where §5.1 asks for free text. D-933 keeps pepper ids out of evidence.
D-935 adds no purpose to `REPORTED_PURPOSES`, and D-936 makes what the module cannot see read
`unknown`.

Twenty-five deliberate breaks, one per check. Each was applied to the committed code, checked to
have applied, run against the new tests, and restored with `git checkout --`. Twenty-three failed a
test at once. Two survived the first pass: presence records left unsorted by route, and a verifier
registered as a class taken for one that reports. The override test now registers its routes out
of order and adds a class factory (the `✅ test(authn)` commit), and both breaks then failed it. All sixteen cases
of the new test module failed against the source before the branch.

**Drift count: 5.** Seventeen entries, D-930 to D-946: nine `spec-gap`, three `discovery`, five
`drift`. D-940 to D-946 came from a review of the branch. The four new drifts were defects, all
fixed on the branch, and each left a wired component the module cannot see without a record, so
a requirement it should have held at `unknown` could pass:
- an override whose `crypto_evidence` the freeze never polls (D-940);
- an override in built `Deps`, which carried no record at all (D-941);
- an HMAC signer in `access_token_verifiers` (D-942);
- a `token_verifiers` override (D-943).

D-944 makes a finding's log line readable through the scrubber, and D-945 names what it still
masks. D-946 ties the reported length to minted bytes. The fixes added thirteen breaks, each
applied to the committed code, checked to have applied, and restored with `git checkout --`. Each
failed a test. Every new test failed before its fix, except two cases that pin what already held:
the proxy case of D-940 and the module-only shape of D-941. D-946's test pins a claim that held.

## D-930 — Under a 256-bit requirement, a short token reads `unknown`, not `fail`

- **Touches:** §5.1 ("The refusal is a `fail` finding naming the config, never a value"); row 2
  (`ASSUMED`): strict presets refuse a configured `length` under 32; RFC 0100 §5.4's order and its
  row 17 (`ASSUMED`): with no suite, `observed_properties` alone carry the properties.
- **Built:** each bearer record carries `key_256` in `observed_properties` when its configured
  `length` is at least 32 bytes, and none when it is shorter. RFC 0100's `assess` reads a record
  with no suite and no property as `unknown` (`no_suite`), so under a `bearer_secret` requirement
  asking `key_256` a short length reads `unknown`. In enforce mode that is refused exactly as a
  `fail` would be; in report mode it is logged. The finding names the requirement and the
  component, never the length. A `fail` needs either a catalogued bearer-secret suite whose
  properties lack `key_256`, or a way for a record to state that it measured a property absent.
  Both are RFC 0100's vocabulary. A catalogue entry is permanent (RFC 0100 row 3), and none of
  the catalogue's key roles fits a bearer token, so none is invented here.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_crypto_evidence.py::test_a_length_under_32_bytes_never_passes_a_256_bit_requirement`
  (16 and 31 read `unknown`, 32 and 48 pass); `src/forze/application/contracts/crypto/assurance.py`
  `_judge`, the `no_suite` branch.
- **Class:** `drift`: §5.1 states the outcome, `fail`, and a path to it (a catalogue entry) was
  declined.
- **Proposed row:** 2 amendment `ASSUMED`: until RFC 0100 lets a record state a property absent,
  a short configured length reads `unknown` (`no_suite`) under a `key_256` requirement, which
  enforce mode refuses as it refuses a `fail`.

## D-931 — Recovery codes report their pepper and no `bearer_secret` record

- **Touches:** §5.1 ("Their evidence is `not_applicable` to the floor, with the limitation …");
  §5.8's third row; row 4 (`ASSUMED`); RFC 0100 row 37 (`LOCKED`): `Limitation` is closed to
  `not_enforced`, `not_verified` and `unobservable`.
- **Built:** `authn.recovery_codes` reports one `mac` record, for its pepper, and no
  `bearer_secret` record. `assess` gives `not_applicable` only to a requirement that no record
  matches; a matched record is `pass`, `fail` or `unknown`. A 50-bit record has no `key_256`, so
  it would read `unknown` under a strict `bearer_secret` requirement and refuse every enforcing
  deployment that offers recovery codes, which row 4 says must not happen. The limitation text
  cannot be carried: a free-text limitation is refused at construction, and row 37 is `LOCKED`.
  Not reporting is how "not applicable to the floor" reads under `assess`: the bearer requirement
  never judges recovery codes. The authn page carries the limitation's text.
- **Evidence:** `test_crypto_evidence.py::test_recovery_codes_report_their_pepper_and_no_bearer_secret`;
  `assurance.py` `CryptoEvidence.__attrs_post_init__` (refuses a limitation outside `Limitation`).
- **Class:** `spec-gap`: as written, §5.8 needs a record and row 4 needs `not_applicable`, and
  under RFC 0100's `assess` the two cannot both hold. Building either side departs from the
  other, and the free text would flip a `LOCKED` row. No lock is flipped.
- **Proposed row:** 4 amendment `ASSUMED`: recovery codes report no `bearer_secret` record, so a
  bearer requirement never judges them; their limitation is documented, not carried.

## D-932 — "Lengths already issued are unknown" is the record's level, not a limitation

- **Touches:** §5.1 ("It records 'the lengths of tokens already issued are unknown' in
  `CryptoEvidence.limitations`"); row 3 (`ASSUMED`); RFC 0100 row 37 (`LOCKED`).
- **Built:** no limitation on the bearer records. Any limitation caps every finding at `unknown`
  (row 37), so the floor could never pass and an enforcing policy would refuse every deployment.
  The records are `configured`, the level whose meaning is "forze set it and can read it back;
  nothing was observed": they speak for what is minted from now on. The authn page says a token
  minted before a length change keeps the length it was minted with, until it expires or is
  revoked.
- **Evidence:** `test_crypto_evidence.py::test_the_default_kernel_reports_every_secret_it_holds`
  (every record `configured`, no limitation); `assurance.py` `EvidenceLevel.CONFIGURED`.
- **Class:** `spec-gap`: §5.1 names a mechanism whose only codes cap a pass, which RFC 0100's
  text shows before any code.
- **Proposed row:** 3 amendment `ASSUMED`: a bearer record is `configured` evidence, which covers
  tokens minted under the current configuration; no limitation is recorded for issued tokens.

## D-933 — A pepper record says whether its pepper is named, never its id

- **Touches:** §5.8's second row ("active pepper id or 'unnamed', previous ids"); RFC 0100 row 23
  (`ASSUMED`): evidence carries no key material, key id, ciphertext, tenant id or credential.
- **Built:** each pepper record's `parameters` hold `algorithm` (`hmac-sha256`), `active_pepper`
  (`named` or `unnamed`) and `previous_peppers` (a count). A pepper id is a key id, and RFC 0100
  keeps key ids out of evidence so that its export carries none.
- **Evidence:** `test_crypto_evidence.py::test_a_named_ring_reports_its_shape_and_no_id`.
- **Class:** `spec-gap`: the two RFCs disagree on what a record may carry, and the evidence
  vocabulary is RFC 0100's.
- **Proposed row:** new `ASSUMED`: a pepper record carries whether the active pepper is named and
  how many previous peppers the ring keeps, never an id.

## D-934 — The strict-preset hookup moves to RFC 0100 P2

- **Touches:** row 2 (`ASSUMED`); §5.8's strict-preset column; §6 "Floor and evidence (P3)" (the
  preset tests); RFC 0100 §12 P2 (the strict presets) and its preset table (`bearer_secret`,
  `mac`: `key_256`; `password_hash`: `memory_hard`).
- **Built:** the floor's check and the evidence, not the presets. The check is the `key_256`
  property on a bearer record, which RFC 0100's proposed `bearer_secret` row already asks for, so
  a preset can name it without new evidence. The other three refusals of row 2 (an unnamed active
  pepper, a secret shared across purposes, an HMAC issuer without a `kid`) are reported as
  parameters (`active_pepper`, `shared_with`, `kid`). No `CryptoRequirement` field reads a
  parameter, and no `CryptoProperty` says a key is named or serves one purpose, so a preset
  cannot judge them yet; the requirement shape is RFC 0100 P2's to choose. The password record's
  thresholds ("the preset's own") and RFC 0058's session id, which does not exist yet, move with
  it. The preset tests of §6 are replaced by tests against a policy written in the test
  (`test_a_length_under_32_bytes_never_passes_a_256_bit_requirement`), and by the check that the
  defaults refuse none of the four
  (`test_the_freeze_keeps_the_records_and_refuses_nothing_by_default`).
- **Evidence:** `src/forze/application/contracts/crypto/assurance.py` (`CryptoRequirement` has no
  parameter field; `_judge` reads parameters only against a judged suite's); RFC 0100 §12 P2.
- **Class:** `spec-gap`: §12 puts P3 "after RFC 0100", and the presets are RFC 0100's P2, not
  its P1. As with D-870 for RFC 0109.
- **Proposed row:** new `ASSUMED` (for RFC 0100 P2): a strict preset judges a reported fact that
  is not a property, either through a property per fact (a key named, a key serving one purpose)
  or through a requirement on parameters.

## D-935 — No purpose joins `REPORTED_PURPOSES`

- **Touches:** RFC 0100 row 36 (`ASSUMED`): a purpose joins with its last reporter.
- **Built:** `REPORTED_PURPOSES` stays `{kem}`. Each of the three purposes reported here has
  framework users outside the authn module that report nothing:
  - `bearer_secret`: OAuth `state`, the secrets rotator, `secure_token_urlsafe`;
  - `mac`: cursor tokens, revocation-state MAC keys, TOTP, the passkey handle key, the Telegram
    widget, SQLite's sealed `token_ref`;
  - `password_hash`: the Postgres tenant provisioner's SCRAM verifier.

  Listing one would read a requirement on it as `not_applicable` wherever the authn module is
  not wired, while those users go unjudged.
- **Evidence:** `tests/unit/crypto_census.toml` (the `bearer_secret`, `mac` and `password_hash`
  rows); `tests/unit/test_forze/application/contracts/crypto/test_assurance.py`, the pin of `{kem}`,
  unchanged.
- **Class:** `spec-gap`: §5.8 does not say whether the purposes join.
- **Proposed row:** none.

## D-936 — A verifier the module cannot see reads `unknown`

- **Touches:** unlisted. Nearest: RFC 0100 row 13 (`ASSUMED`): a wired component that cannot
  describe itself gets a presence record carrying `unobservable`; the brief's rule that a
  component that cannot observe token entropy reports `unknown`.
- **Built:**
  - For each route whose `api_key_verifiers` or `password_verifiers` entry does not report its
    own evidence, the module writes a presence record, `authn.api_key:<route>`
    (`bearer_secret`) or `authn.password:<route>` (`password_hash`), with `unobservable` and no
    property. It reads `unknown` under every requirement it matches.
  - A signer that signs with an HMAC but is not an `Hs256Signer` hides its key, so its issuer
    record carries `unobservable` too.
  - `ConfigurableLocalApiKeyVerifier`, whose keys an operator writes, reports `authn.api_key.local`
    itself the same way. The local preset passes built `Deps`, which polls providers and not
    modules, so this is the record that reaches its freeze.
- **Evidence:** `test_crypto_evidence.py::test_an_overriding_verifier_reads_unknown_never_pass`,
  `::test_an_hmac_signer_that_hides_its_key_reads_unknown`,
  `::test_the_local_preset_s_keys_read_unknown`.
- **Class:** `spec-gap`.
- **Proposed row:** new `ASSUMED`: a route whose API-key or password verifier is overridden, and an
  HMAC issuer that is not `Hs256Signer`, report their purpose as `unobservable` unless they report
  their own evidence.

## D-937 — What counts as a secret shared across purposes

- **Touches:** §5.8 ("any two peppers, or a pepper and an HS256 secret"); row 1 (`OPEN`): default
  refusal of shared secrets.
- **Built:** every pepper of every ring is compared with every pepper of the other rings and with
  each HS256 secret the access-token service holds, the issuing one and those in
  `access_token_verifiers`. A record's `shared_with` lists the other components holding one of
  its secrets, or `none`, and never a value. Not compared:
  - a ring's own peppers with each other, since the unnamed pepper may share its secret with one
    named pepper by design;
  - `webauthn_handle_key`, since the docs tell a deployment rotating the challenge pepper to set
    it to that pepper's secret;
  - the revocation-state MAC keys, which `AuthnKernelConfig` already refuses to share.

  Nothing is refused by default, so row 1 stays open.
- **Evidence:** `test_crypto_evidence.py::test_a_secret_shared_across_purposes_names_the_components_and_no_value`,
  `::test_the_handle_key_and_a_ring_s_own_peppers_are_not_shared_secrets`.
- **Class:** `spec-gap`.
- **Proposed row:** new `ASSUMED`: secrets are compared across purposes only, HS256 verifiers
  included and the passkey handle key excluded.

## D-938 — The records, their names, and when the module reports

- **Touches:** §5.8's component column; RFC 0100 `CryptoEvidence.component` ("`<dep key
  name>[:<route>]` or a surface name").
- **Built:**
  - Component names are §5.8's surface names: `authn.refresh_token`, `authn.invite_token`,
    `authn.reset_token`, `authn.challenge_token`, `authn.api_key` and `authn.recovery_codes`
    (the last `mac` only), `authn.access_token.issue` and `authn.password`, plus the
    `authn.<kind>:<route>` presence records of D-936. Every name starts with `authn.`, so a
    requirement can take them all by `component_prefix`.
  - `implementation` is the class that does the work: the service, or the signer.
  - Each record is `configured` and of scope `deployment`. The password record carries `argon2id`
    and its three costs, with `memory_hard`. A pepper or HS256 record carries `key_256`, because
    every pepper and HS256 secret is at least 32 bytes by construction.
  - Lengths are read from the services `build_authn_shared_services` builds, so the challenge
    token, which takes no kernel setting, reports the length it is minted with.
  - The module reports only when it registers a route, as it builds services only then.
  - An asymmetric issuer reports nothing here: token signatures are RFC 0109's evidence.
- **Evidence:** `test_crypto_evidence.py::test_the_default_kernel_reports_every_secret_it_holds`,
  `::test_a_module_with_no_route_reports_nothing`,
  `::test_the_hs256_issuer_reports_its_kid_and_an_asymmetric_one_nothing`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-939 — Row 1 is not decided here: no default moves

- **Touches:** row 1 (`OPEN`): whether `MIN_TOKEN_BYTES` moves to 32 by default, and whether
  shared secrets are refused by default; §12 ("Either can ride any release after P1").
- **Built:** `MIN_TOKEN_BYTES` stays 16, and nothing is refused by default. This release changes
  no default, and the row is a maintainers' release decision that the evidence now informs: a
  deployment can see its lengths and shared secrets in `crypto_assessment` before any default
  moves. `test_token_length_floor.py` still asserts 16.
- **Evidence:** `test_crypto_evidence.py::test_the_freeze_keeps_the_records_and_refuses_nothing_by_default`
  (16-byte lengths, one secret in two peppers, unnamed peppers and a kid-less HS256 issuer boot
  under a production posture, with no policy and with `COMPATIBLE`);
  `tests/unit/test_forze_identity/authn/test_token_length_floor.py`.
- **Class:** `spec-gap`. The row is `OPEN` and stays open: this records that P3 does not settle
  it.
- **Proposed row:** none.

## D-940 — An override gets a presence record unless the freeze polls it

- **Touches:** D-936; RFC 0100 row 13 (`ASSUMED`): a wired component that cannot describe itself
  gets a presence record.
- **Built:** the presence record was skipped for any override that passed the
  `CryptoEvidenceSource` protocol check. The freeze polls only a provider whose
  `crypto_evidence` is a method bound to it. A `staticmethod`, a `classmethod` or an instance
  attribute passes the protocol check and is never polled, so its route reported nothing. The
  skip now calls the registry's own predicate, `_declares`, imported rather than copied, so the
  two cannot disagree.
- **Evidence:** `test_crypto_evidence.py::test_an_override_the_freeze_does_not_poll_gets_a_presence_record`:
  the `staticmethod`, `classmethod` and attribute cases failed before the fix. The proxy case,
  whose forwarded method is bound to the inner factory, already held and stays as a pin. The
  review's probe2 P2 read `satisfied` for all three before, and `unknown`/`no_suite` for
  `authn.api_key:partner` after. Break: restoring the protocol check failed the test.
- Raised by a review of the branch.
- **Class:** `drift`: D-936 promised the record to every override that does not report itself.
- **Proposed row:** D-936's row, amended: "unless the freeze polls their own evidence".

## D-941 — The records travel in the built `Deps`, not on the module

- **Touches:** §5.8 ("The authn deps module reports RFC 0100 `CryptoEvidence` for its secrets");
  RFC 0100 §5.6's collection from "every module and provider"; row 13 (`ASSUMED`); Unit 75's
  D-890, which moved `CryptoDepsModule`'s records onto the keyring for the same reason.
- **Built:**
  - The module reported its kernel and presence records from its own `crypto_evidence()`, so
    built `Deps` carried none. Alone they read `no_reporter`. Mixed, as
    `from_modules(a).with_deps(b())`, the presence record of `b`'s non-reporting override was
    lost and a `bearer_secret` requirement read `satisfied`.
  - The records are now built with the services in `__call__` and registered in the built
    `Deps` as one provider with a bound `crypto_evidence()`, as the keyring reports its own. The
    module's method is removed, so nothing is reported twice.
  - No provider the module already registers can carry them. The eligibility gate may be the
    application's, and each verifier or lifecycle holds a subset of the secrets on a subset of
    the routes and can be replaced. So the provider is the module's own, under a private dep key
    (`authn_crypto_evidence`, not a contract key), registered once under the first route by
    name. Registered on every route, the freeze would poll it once per route.
  - The authn page drops its advice to give the runtime the module, as Unit 75 did for the
    keyring.
- **Evidence:** `test_crypto_evidence.py::test_a_requirement_reads_the_same_however_the_module_is_wired`,
  over `from_modules`, `from_deps` and both mixed orders. The three shapes with built `Deps`
  failed before the fix, and the module-only shape pins that each record appears once. The
  review's probe P4 read 6 records from modules and 0 from `Deps` before, 6 and 6 after. Probe2
  P5's mixed wiring read `satisfied` before and `unknown`/`no_suite` after. Breaks: an empty
  provider, the provider on every route, and the module reporting beside its `Deps` each failed
  a test.
- Raised by a review of the branch.
- **Class:** `drift`: §5.8 has the module report for its secrets, and over built `Deps` it
  reported nothing.
- **Proposed row:** new `ASSUMED`: the module's records are carried by a provider in the `Deps`
  it builds, so a requirement reads the same over the module and its `Deps`.

## D-942 — Each HMAC verifier is reported beside the issuer

- **Touches:** §5.8's `authn.access_token.issue` row; D-937 (verifier secrets were compared, but
  verifiers had no record); row 13 (`ASSUMED`).
- **Built:**
  - Only the issuer had a record, so a signer in `access_token_verifiers` was never judged. An
    HMAC signer of the application's own with a one-byte key went unseen, and a `mac`
    requirement read `satisfied`.
  - Each HMAC verifier now gets an `authn.access_token.verify` record under `mac`. An
    `Hs256Signer` gets the issuer's facts (`jws/hs256`, `kid`, `shared_with`, `key_256`). Any
    other HMAC signer carries `unobservable`. An asymmetric one reports nothing, as an
    asymmetric issuer does.
  - A secret held by both the issuer and a verifier is not reuse: `shared_with` leaves out the
    access token's own signers on both records. The issuer and a verifier cannot be one object:
    `AccessTokenService` refuses two signers sharing a `kid`, and two without one.
- **Evidence:** `test_crypto_evidence.py::test_each_hmac_verifier_reports_and_one_that_hides_its_key_reads_unknown`
  failed before the fix. `::test_the_handle_key_and_a_ring_s_own_peppers_are_not_shared_secrets`
  pins the shared issuer secret, and `::test_a_secret_shared_across_purposes_names_the_components_and_no_value`
  now names the verifier's record. The review's probe P1 and P1b read `satisfied` before, and
  `unknown`/`no_suite` for `authn.access_token.verify` after. Breaks: no verifier records, an
  `Hs256Signer` verifier read as unobservable, a hidden-key verifier left out, and the issuer's
  secret counted as reuse each failed a test.
- Raised by a review of the branch.
- **Class:** `drift`: row 13 promises a record to a wired component that cannot describe itself.
- **Proposed row:** §5.8 amendment `ASSUMED`: `authn.access_token.verify`, one `mac` record per
  HMAC signer in `access_token_verifiers`, with the issuer's facts.

## D-943 — A token verifier override reads `unknown`, under `mac`

- **Touches:** D-936; row 13 (`ASSUMED`). The RFC does not put token verifier overrides out of
  scope.
- **Built:**
  - A route whose `token_verifiers` entry replaced the default verifier had no record, so the
    kernel's HS256 issuer alone satisfied a `mac` requirement.
  - Each such route now gets `authn.access_token.verify:<route>` under `mac`, carrying
    `unobservable`, unless the override reports itself (D-940).
  - The purpose is `mac` because the module cannot tell what the override checks. An external
    verifier checking an asymmetric signature also reads `unknown` under a `mac` requirement,
    and nothing under a `signature` one, until it reports its own evidence.
- **Evidence:** `test_crypto_evidence.py::test_a_token_verifier_override_reads_unknown_never_pass`
  failed before the fix. The review's probe P3 read `satisfied` before, and `unknown`/`no_suite`
  for `authn.access_token.verify:main` after. Breaks: no record, and the record under
  `signature`, each failed the test.
- Raised by a review of the branch.
- **Class:** `drift`: D-936 covered the API-key and password overrides and left this one out.
- **Proposed row:** D-936's row, amended to name token verifier overrides, under `mac`.

## D-944 — A finding's log line no longer puts a colon after the target

- **Touches:** RFC 0100 §5.6 (report mode logs each finding); `forze.base.scrubbing`'s rule that
  masks a value after `<word>:` when the word is sensitive (`api_key`, `token`, …).
- **Built:** the freeze logged `Crypto finding <target>: <status> (<reason>)`. Component names
  carry `api_key` and `token`, so the scrubber masked the status: two findings both logged as
  `crypto:bearer:authn.********** (no_suite)`. The line is now
  `Crypto finding <target> is <status> (<reason>)`, which the rule cannot match after the
  target. No component is renamed. The arguments keep their order, so the tests spying on them
  are unchanged.
- **Evidence:** `test_crypto_assurance_wiring.py::TestReportVersusEnforce::test_the_scrubbed_log_line_keeps_the_component_and_the_status`
  formats each logged call, scrubs it, and failed before the fix. The review's probe3 logged
  `crypto:bearer:authn.**********` with no status before; after, `authn.api_key` and
  `authn.refresh_token` read in full with `is unknown (no_suite)`. Break: restoring the colon
  failed the test.
- Raised by a review of the branch.
- **Class:** `discovery`: two shipped mechanisms interact. No text promised the line's shape.
- **Proposed row:** none.

## D-945 — What the scrubber still masks in a finding's target

- **Touches:** D-944; the brief's "do not rename components".
- **Built:** nothing. A target is `crypto:<requirement>:<component>`, and a colon inside it
  still follows a sensitive word in three cases, which the scrubber masks:
  - a presence record's route, as in `authn.api_key:<route>` and
    `authn.access_token.verify:<route>`. The status stays readable, the route does not;
  - a requirement id such as `token_floor`, which masks the whole target;
  - the enforce-mode refusal, whose rendered finding reads `<target>: <status>: <reason>`,
    wherever that text is logged.

  The follow-up is the core's: either the scrubber stops at these targets, or targets use a
  separator the rule does not read. Renaming components was ruled out.
- **Evidence:** the review's probe3 after D-944 still logs `crypto:bearer:authn.********** is
  unknown (no_suite)` for `authn.api_key:main`. `scrub_log_string` masks
  `crypto:token_floor:authn.refresh_token is …` and `crypto:bearer:authn.api_key: fail: …` the
  same way.
- Raised by a review of the branch.
- **Class:** `discovery`.
- **Proposed row:** none. The follow-up belongs to RFC 0100's logging and to the scrubber.

## D-946 — The reported length is the minted token's random bytes

- **Touches:** D-938 (lengths are read from the services the module builds); §5.8's "configured
  `length`".
- **Built:** a test only. It mints one token of each kind from the kernel the module builds from,
  decodes it, and compares its byte count with the reported `length`. It uses a different length
  per kind, so a record carrying another kind's length fails it too. The claim held: no source
  changed.
- **Evidence:** `test_crypto_evidence.py::test_the_reported_length_is_the_random_bytes_each_token_carries`.
  Breaks: one fixed length for every token, and the API key reporting the refresh token's length,
  each failed it. The review's probe P8 matched for all five kinds before and after.
- Raised by a review of the branch.
- **Class:** `discovery`: the claim was untested.
- **Proposed row:** none.

## Close-out: `LOCKED` rows

- **Row 5, honored.** No digest is computed, stored or changed here. The evidence reads a ring's
  shape and compares its secrets in memory, and it reports neither:
  `git diff 9384b7f9b -- src/forze_identity/authn/services` is empty, and
  `test_pepper_rings.py` passes unchanged.
- **Row 6, honored.** No tag is written or parsed, and no pepper id is reported:
  `test_crypto_evidence.py::test_a_named_ring_reports_its_shape_and_no_id`.
- **RFC 0100 row 2, honored.** No record reads `pass` while `unknown`, and no record is
  synthetic. The first pass claimed here that everything the module cannot see reads `unknown`.
  The review found four wirings where such a component had no record at all, so a requirement
  passed on the others' records (D-940 to D-943). All four are fixed: the claim now holds over
  modules and built `Deps` alike:
  `test_crypto_evidence.py::test_an_overriding_verifier_reads_unknown_never_pass`,
  `::test_an_hmac_signer_that_hides_its_key_reads_unknown`,
  `::test_the_local_preset_s_keys_read_unknown`,
  `::test_an_override_the_freeze_does_not_poll_gets_a_presence_record`,
  `::test_a_requirement_reads_the_same_however_the_module_is_wired`,
  `::test_each_hmac_verifier_reports_and_one_that_hides_its_key_reads_unknown`,
  `::test_a_token_verifier_override_reads_unknown_never_pass`.
- **RFC 0100 row 3, honored.** Nothing is added to the catalogue, and no record names a suite:
  `test_crypto_evidence.py::test_the_default_kernel_reports_every_secret_it_holds`
  (`configured_suite` is `None` on every record).
- **RFC 0100 row 5, honored.** No refusal channel is added. A finding on these records comes from
  `assess` at the freeze and reaches the posture only under an enforcing policy:
  `test_crypto_evidence.py::test_the_freeze_keeps_the_records_and_refuses_nothing_by_default`.
- **RFC 0100 row 37, honored.** Only `unobservable` is used, and no free-text limitation is
  written (D-931, D-932).

---
