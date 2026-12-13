# Unit 85 · RFC 0103 P1 — one plaintext declaration, a gate at every decoder but Temporal's and Inngest's (#1147)

Branch `feature/rfc0103-p1`, from `main` at `902889855`. This is §12's P1, one PR:

- the declaration (§5.1): `LegacyPlaintext`, `PlaintextAcceptance`, `PlaintextGate`,
  `TOLERATE`, `PlaintextAcceptanceDepKey` and `plaintext_gate()` in
  `forze/application/contracts/crypto/plaintext.py`, and `CryptoDepsModule(plaintext=...)`,
  which registers the declaration as in force at boot;
- the gate at every decoder except Temporal's and Inngest's (§5.3, D-1301): `decrypt_payload`,
  `decrypt_consumed_payload` and `decrypt_outbox_payload` take `accept=` (row 9), and every
  caller in `src/` passes its source's gate: the field codec and every resolver over it, object
  storage, the outbox relay, the queue and stream consumers, the document cache, search
  snapshots, idempotency results, the durable run store and step journal (Postgres, Mongo) and
  the rotating credential stores (Postgres, Mongo, mock);
- the startup findings (§5.1 "Validation", row 5) through `LifecycleContributor`;
- the telemetry (§5.6): `forze.crypto.legacy_reads` and `forze.crypto.plaintext_rejected`,
  labelled `forze.crypto.plane` alone, and one warning per source;
- the evidence (§5.6, to RFC 0100) and the inventory's allowances (to RFC 0099);
- §6's battery (`tests/support/plaintext_acceptance_conformance.py`), census, wiring,
  downgrade, no-values, mock and DST legs, except Temporal's;
- §7's docs, without `temporal.md`, and the draining table of §5.5.

Not built: Temporal (P2, P3), a gate on Inngest events (D-1301), the default flip (row 4),
envelope v2 (RFC 0104), and RFC 0100 P2's `aead_storage.plaintext` requirement and strict
presets, which are being built in parallel (D-1304).

Decode runs on every read of a sealed surface. Measured against `main` (`902889855`) on Python
3.14.8: `main`, the branch with the inert `TOLERATE`, and the branch with a source's gate as the
framework wires it, one process each, interleaved for 11 rounds; each round reports the best of
15 repeats, and the table is the median of the rounds:

| Case | `main` | branch, `TOLERATE` | branch, source gate |
|---|---|---|---|
| fields, 500 sealed rows (2 fields each), `decode_mapping_many` | 4,653.6 µs | 4,649.6 µs | 4,589.0 µs |
| fields, 500 plaintext rows (2 fields each), `decode_mapping_many` | 386.2 µs | 390.9 µs | 471.9 µs |
| object storage, sealed 1 KiB, `_decrypt_full` | 4.17 µs | 4.16 µs | 4.10 µs |
| object storage, plaintext 1 KiB, `_decrypt_full` | 0.57 µs | 0.59 µs | 0.65 µs |

A sealed read costs nothing measurable: the gate is never consulted on it. A tolerated plaintext
value costs about 85 ns more under a source's gate, the one dict update that counts it (§5.6),
and nothing measurable under `TOLERATE`. The first cut cost 265 ns per value (plane parsed and a
set checked on every read) and 43 ns under `TOLERATE` (two calls per field); tallying by source
and inlining the codec's branch brought it here.

Deliberate breaks were each applied and reverted: `decrypt_payload` not consulting its gate (the
payload and rotating-credential legs of the battery fail), object storage's full read not
consulting it (the `download` leg fails), the relay dropping `accept=` (the census fails), the
searchable-field branches and the snapshot page read ignoring a refusal (their tests fail), and
the startup findings judging `fields:` names against the catalogue (the sound-declaration test
fails).

The self-audit found two defects, both fixed here. An Inngest gate refused, under `reject`,
events whose spec never sealed (D-1301). And a sound allowance for a procedure's fields was
reported as naming nothing, because procedure specs are not catalogued (D-1309). Patch coverage
then named untested branches: the searchable-field refusals and counts, the snapshot page's
refusal, and two declaration checks. Each now has a test.

**Drift count: 0.** There are eleven entries, D-1300 to D-1310: six `spec-gap`, four
`discovery` and one `irreducible`. No `LOCKED` row is departed from.

## D-1300 — The names of the sources without a spec (row 18)

- **Touches:** row 18 (`OPEN`); §5.1 "Sources", which lists `durable:<route>` and
  `rotating_credential:<spec>`; §10's second question.
- **Built:**
  - `durable:run` and `durable:step`. A deps module has one run store and one step journal,
    each a single config field (`PostgresDurableRunConfig`, `PostgresDurableStepConfig` and the
    Mongo pair), with no route or spec name to borrow. The two are separate sources because
    they drain apart: step results go with their run's purge, and a run store can be sealed
    without its journal.
  - `rotating_credential:store`, for the same reason: one store per process, no spec.
  - The startup findings know these names: an allowance for `durable:<other>` or
    `rotating_credential:<other>` names no encrypting source.
- **Evidence:** `test_plaintext_acceptance_wiring.py::TestStartupFindings`.
- **Class:** `spec-gap`: an `OPEN` row decided.
- **Proposed row:** "The spec-less sources are `durable:run`, `durable:step` and
  `rotating_credential:store`: one run store, one step journal and one credential store per
  process, none with a route. An allowance naming another `durable:` or `rotating_credential:`
  name is a finding. Settles row 18 for every source but Temporal's, and amends §5.1
  'Sources'."

## D-1301 — Inngest events are not gated: the receive side cannot tell which seal

- **Touches:** §12 P1 ("the gate at every decoder except Temporal"); §5.3 "Messaging"; §10's
  third question ("Who calls the gate on Inngest events. The registration path or the adapter
  helper").
- **Found:** an event spec seals by `DurableFunctionEventSpec.encrypt`, which only the sender
  reads. The receiving function knows its trigger by name alone
  (`DurableFunctionEventTrigger.event`), and neither the binding nor the execution context
  carries the event spec. So `register_functions` cannot tell an event that should have been
  sealed from one whose spec never seals.
- **Built:**
  - Nothing gates the unsealed branch of `register_functions`; it reads as on `main`.
    `open_event_payload` passes `TOLERATE` explicitly, so the census sees every caller pass a
    gate, and the census lists `registration.py` as not gated yet, with the reason.
  - A first cut judged every unsealed event by `durable:inngest/<function>` in a process with a
    keyring. Found in the self-audit and removed: under `reject` it refused every event whose
    spec never sealed, and an allowance cannot express "never sealed", since it must lapse;
    under `tolerate` it counted those events as legacy reads, so the `durable` plane would never
    drain to zero.
  - The docs and the encryption matrix say Inngest events are not governed, beside Temporal.
- **Evidence:** `test_ig_plaintext_acceptance.py::test_an_unsealed_event_runs_and_counts_nothing`,
  under `tolerate` and `reject`; `test_plaintext_acceptance_census.py`, which fails with
  `registration.py` off its list.
- **Belongs:** a receive side that knows its sealing events: a trigger naming its
  `DurableFunctionEventSpec`, or the event specs handed to `register_functions`. Either changes
  a contract outside this RFC's sketch.
- **Class:** `spec-gap`: §5.3 assumed the decoder could tell a sealing source, as every other
  decoder can.
- **Proposed row:** "Inngest events are not governed until the receiving function can tell
  which of its event specs seal; then the registration path judges an unsealed one by
  `durable:inngest/<function>`, and a refusal stops the run without retrying. Amends §12 P1 and
  answers §10's third question."

## D-1302 — A gate is consulted only where the source seals

- **Touches:** §5.3, §5.6 "Counters"; row 9.
- **Built:** each decoder resolves its gate where it resolves its keyring, and a source that
  does not seal gets `TOLERATE`: an outbox or consumer route whose spec does not encrypt, a
  durable store or credential store with `encrypt=False`, a document cache with no cipher. So an
  unsealed route never counts its ordinary values as legacy plaintext, and `reject` never
  refuses a route that was never encrypted. `TOLERATE` names no source, counts nothing and logs
  nothing; it is the default for callers outside the repository.
- **Evidence:** `test_plaintext_acceptance.py::TestCountingAndLogging`; the census test.
- **Class:** `spec-gap`: §5.3 says each "encrypting decoder" resolves a gate, and leaves an
  unsealed route of an encrypting decoder unsaid.
- **Proposed row:** "Only a source that seals consults its gate. An unsealed route, store or
  cache gets the inert `TOLERATE`, which counts and logs nothing, so `reject` never refuses data
  a route never sealed. Amends §5.3."

## D-1303 — The evidence: `plaintext:*` and one record per allowance

- **Touches:** §5.6 "Evidence" ("each source reports `CryptoEvidence` as component
  `plaintext:<source>`"); RFC 0099's inventory ("each source's mode and each allowance with its
  `until`").
- **Built:**
  - The registered declaration reports, through `crypto_evidence()`, one `plaintext:*` record
    for every source no allowance names and one `plaintext:<source>` record per allowance in
    force. Each is the keyring's `aead_storage` record for the whole-value suite
    (`aead_storage_evidence`), so it meets a key-size requirement where the keyring does.
    `plaintext:*` observes `plaintext_refused` exactly under `reject`; an allowance never does.
    None carries a limitation.
  - The freeze cannot list each source: sources are named by factories when a decoder is
    built, after the freeze, from specs the registry does not hold. `*` stands for them.
  - The records ride the registered value, so a module and the `Deps` it builds report alike
    (`_ReportedPlaintextAcceptance` in `execution/crypto/module.py`).
  - `forze crypto inventory` lists the `plaintext:*` record, the declaration's default as
    `"plaintext": {"default": "tolerate" | "reject"}` (each source's mode, since the freeze cannot
    name the sources), and each allowance in force under `exceptions` as
    `{"kind": "legacy_plaintext", "target": <source>, "expires_at": ...}`. A lapsed allowance is
    not in force, so it is not listed there; it is a posture finding, listed under
    `posture_findings`.
- **Evidence:** `test_plaintext_acceptance_wiring.py::TestEvidence`;
  `test_crypto_inventory.py::test_a_composition_lists_each_component_and_sealed_surface`,
  `::test_the_plaintext_default_is_listed_beside_its_allowances`.
- **Class:** `spec-gap`.
- **Proposed row:** "The declaration reports `plaintext:*` for every source no allowance names,
  observing `plaintext_refused` exactly under `reject`, and one `plaintext:<source>` per
  allowance in force, without it. The inventory lists the declaration's default and each
  allowance in force as a `legacy_plaintext` exception. Amends §5.6 'Evidence'."

## D-1304 — The plaintext records are judged by every `aead_storage` requirement

- **Touches:** §5.6 "Evidence" (RFC 0100's `aead_storage.plaintext` "judges only `plaintext:`
  components"); RFC 0100 P2, built in parallel.
- **Found:** a requirement on `aead_storage` with no component prefix judges every
  `aead_storage` record, so the `plaintext:` records are judged with the keyring's. A keyring
  reporting a 16-byte data key fails, and so does `plaintext:*`, with the same reason. Two
  existing tests counted every `aead_storage` finding and now count the keyring's
  (`test_crypto_assurance_wiring.py`).
- **Built:** nothing more. `aead_storage.plaintext` and the strict presets that require
  `plaintext_refused` are RFC 0100 P2's; under the baseline nothing requires the property, so
  `tolerate` passes, as §5.6 says.
- **Class:** `discovery`.
- **Proposed row:** "A `plaintext:` record is judged by every `aead_storage` requirement that
  names no other component, so it fails where the keyring's key size fails, with the same
  reason. RFC 0100's `aead_storage.plaintext` adds the `plaintext_refused` judgment. Amends
  §5.6."

## D-1305 — A refused weaker binding raises `aead_auth_failed`, not `legacy_binding_rejected`

- **Touches:** row 6 (`ASSUMED`): "A refused weaker binding (R4) raises a proposed
  `core.crypto.legacy_binding_rejected`"; row 7; R4.
- **Built:** under the deployment's `reject`, a field codec is strict as `reject_plaintext`
  makes it, so the id-less AAD is never tried (row 7) and an id-bound field that does not open
  raises `core.crypto.aead_auth_failed`, as it does under `reject_plaintext` today.
- **Why not the code:** a decoder that does not try the weaker binding cannot tell a value
  sealed under it from a tampered one; trying it to find out is the fallback row 7 forbids.
  Naming the failure `legacy_binding_rejected` would guess. The Temporal v1 constant AAD, the
  other R4 binding, is P3's, and whether its decoder can tell the binding apart is settled
  there.
- **Evidence:** `test_plaintext_acceptance.py::TestStricterWins::test_the_id_less_binding_is_tried_only_where_plaintext_is_tolerated`.
- **Class:** `irreducible`.
- **Proposed row:** "A field codec under `reject` never tries the id-less AAD and raises
  `core.crypto.aead_auth_failed` for a value that does not open: without trying the fallback,
  it cannot tell a legacy binding from tampering. `core.crypto.legacy_binding_rejected` is left to a decoder that can tell the binding apart,
  if P3 finds Temporal's v1 can. Amends row 6."

## D-1306 — Temporal stays ungated, and its allowances are not judged

- **Touches:** §12 P1 ("the gate at every decoder except Temporal"); row 12; §5.1 "Validation".
- **Built:**
  - Temporal payloads always tolerate. `plaintext:*` describes the gated decoders; the docs and
    the encryption matrix say Temporal is not governed.
  - A `temporal:` allowance is accepted with no finding: its namespace and prefixes are not
    catalogued anywhere the module can read, and P3 is where they are matched.
  - The counter emits a `temporal` series, at 0 until P2.
- **Evidence:** `test_plaintext_acceptance_wiring.py::TestStartupFindings::test_a_sound_declaration_reports_nothing`.
- **Class:** `spec-gap`.
- **Proposed row:** "Until P3, Temporal payloads tolerate whatever the declaration says, and a
  `temporal:` allowance is accepted unchecked. Amends §5.1 'Validation' for P1 and P2."

## D-1307 — No framework subscriber decrypts pub-sub

- **Touches:** §5.1 "Sources" (`pubsub:<spec>` among the consumers); §5.3 "Messaging".
- **Found:** pub-sub publishing seals (`EncryptingPubSubCommand`), but nothing in `src/`
  decrypts a pub-sub message: the realtime gateways refuse an encrypted route, and an
  application's subscriber calls `decrypt_consumed_payload` itself.
- **Built:** `pubsub` is a plane, catalogued against pub-sub specs for findings. The docs tell a
  subscriber to pass `accept=plaintext_gate(ctx.deps, "pubsub:<spec>")`.
- **Class:** `discovery`.
- **Proposed row:** "Forze has no pub-sub subscriber that decrypts; `pubsub:<spec>` is the
  source an application's subscriber passes to `decrypt_consumed_payload`. Amends §5.1."

## D-1308 — The census: recognizers shared with RFC 0105, and one markerless format

- **Touches:** §6 "Census"; row 16 (R3: "P1's census classifies every source"); the brief's
  "reuse `observe_envelopes()`'s classification where it fits".
- **Built:**
  - `test_plaintext_acceptance_census.py` reads `src/` rather than a list: every call to a
    callable with an `accept: PlaintextGate` (subclasses included) passes `accept=`; every
    module calling `is_envelope`, `is_chunked_envelope`, `is_encrypted_payload` or
    `looks_encrypted_body` names a gate (`accept`, `plaintext_gate` or `PlaintextGate`) or is
    listed with its reason (the recognizers' own module, the census, sealed series, and three
    transport codecs that pass a wrapper through to the consumer). It reads names, not values:
    a call passing `accept=TOLERATE` satisfies it. It catches a decoder added without a gate,
    and does not show that a decoder applies its source's gate.
  - RFC 0105's hooks count beside the decoders; the gate sits on their plaintext branch. Both
    read the same recognizers, which is the classification shared; `classify()` itself was not
    reused, since it labels a read for counting, not a branch. Its counts are unchanged.
  - Every source's format carries a marker (`FZEv`/`FZEc`, the wrapper key, the snapshot
    sentinel) except searchable fields, whose SIV output has none. Under `tolerate` they keep
    today's shape test, which R2 cannot meet; under `reject` they are strict. `plaintext:*`
    never shows `plaintext_refused` under `tolerate`, which is how R3 is reported.
- **Evidence:** the census test, red with `accept=` removed from the relay.
- **Class:** `discovery`.
- **Proposed row:** "Every source's format carries a marker except searchable fields; they meet
  the invariant only under `reject`. The census reads `src/` for gate-taking callables and
  recognizer calls, with an allowlist of non-decoders. Amends row 16."

## D-1309 — Declaration errors, findings and counters: the details §5.1 leaves open

- **Touches:** §5.1 "Validation", row 5, row 15, §5.6 "Counters".
- **Built:**
  - A malformed declaration raises `configuration` `core.crypto.plaintext_declaration`: a
    source not reading `<plane>:<name>`, a naive `until`, a blank owner or reason, a source
    named twice, a mode other than `tolerate` or `reject`.
  - Findings, target `crypto:plaintext:<source>`, carry no owner, reason or value. An unknown
    plane, an unknown store name, or a spec name the registry does not catalogue on the source's
    plane is "names no encrypting source" (spec names only when a registry is given, and never
    for `fields:`: a procedure's spec is not catalogued, so a sound allowance would read as
    naming nothing);
    `series:` and `sqlite:` are "names a reject-only source"; a lapsed one is
    `legacy plaintext allowance lapsed`, with `exemptable=False`, so no `Exempt` lifts it and the
    allowance is where its date moves. The registered declaration reports the lapse as a posture
    finding as well, so wiring passed as built `Deps`, which carries no module to the freeze, is
    refused alike; the posture lists the two copies once. It reads the date when the registry
    freezes, so an allowance that lapsed after the `Deps` were built is refused too; the gate
    keeps it, as a running process does. "Names no encrypting source" and "names a
    reject-only source" stay the module's startup expectations, which built `Deps` do not
    carry, as no module's are.
  - The counters report every plane of the closed set, zeros included: an instrument that
    observes nothing would escape the label-vocabulary test. Tallies are kept by source and
    summed by plane when read.
  - `crypto.plaintext` is a config value in the conformance manifest and the mock-coverage
    guard, as `crypto.policy` is.
- **Evidence:** `test_plaintext_acceptance_wiring.py`; `test_conformance_manifest.py`;
  `test_mock_coverage_guard.py`.
- **Class:** `spec-gap`.
- **Proposed row:** "A malformed declaration raises `core.crypto.plaintext_declaration`. A
  lapsed allowance is a finding no `Exempt` lifts. The counters report every plane, zeros
  included. Amends §5.1 'Validation' and §5.6."

## D-1310 — A searchable value that fails to authenticate is not plaintext

- **Touches:** §5.6 "Counters" (`plaintext_rejected`: "such values a source refused"); row 6;
  D-1305.
- **Found:** in review. Under `reject_plaintext`, a searchable value of the ciphertext's shape
  that failed to authenticate raised `core.crypto.plaintext_rejected`, and the gate counted it as
  a plaintext refusal. Without strict mode the same value raised
  `core.crypto.deterministic_auth_failed`. A tampered row would read on the dashboard as legacy
  plaintext still to drain.
- **Built:** the codec raises the authentication failure itself for such a value in either mode,
  and counts nothing. A value without the ciphertext's shape is still plaintext, refused under
  strict mode and passed otherwise. Same `validation` kind; only the code changes, so this is
  recorded as breaking for a caller matching `plaintext_rejected` on a forged searchable value.
- **Evidence:** `test_document_wiring.py::test_spec_reject_plaintext_reaches_searchable_path`, red
  before the change; `test_search_encryption.py::test_spec_reject_plaintext_reaches_search_codec`
  now proves strict mode with a plaintext value.
- **Class:** `discovery`: the code predates this unit; the counter made it visible.
- **Proposed row:** "A searchable value of the ciphertext's shape that fails to authenticate
  raises `core.crypto.deterministic_auth_failed` in either mode and is never counted as
  plaintext; only a value without that shape is refused as plaintext. Amends §5.6, as D-1305
  does for sealed fields."

## Close-out: `LOCKED` rows

- **Row 1, honored.** Recognition precedes decryption: each gate sits on its decoder's
  plaintext branch, after the recognizer. Only searchable fields, which carry no marker, still
  judge by a decryption attempt under `tolerate`, as on `main` (D-1308). The battery reads tampered
  and malformed recognized ciphertext, and ciphertext whose key backend raises `unavailable` or
  `timeout`, through every gated decoder in every mode, and asserts it never returns a value;
  the field codec's id-less fallback is not tried under `reject` (D-1305).
- **Row 2, honored.** `LegacyPlaintext` requires a `<plane>:<name>` source, an aware `until`,
  a non-blank `owner` and `reason`; nothing reads a date from a stored record.
- **Row 13, not touched.** Temporal is P2 and P3 (D-1306).

**Rows followed as written:** 3 (one declaration on `CryptoDepsModule`, stricter wins, tested
both ways), 5 (a lapsed allowance refused under a production posture, a warning otherwise,
honored by a running process), 7, 8 (the cache's miss path catches the gate's refusal and only
that; a refused snapshot is answered with `None`), 9, 15 (counters labelled by plane alone,
tested with a source name), 17. Row 6 is followed for `plaintext_rejected` and departed from for
`legacy_binding_rejected` (D-1305).

**Rows not reached by P1:** 4 stays `OPEN` and the default stays `tolerate`; 10, 11, 12, 14 and
19 are Temporal's and messaging AAD's, P2 and P3.

## Close-out: drift total

**Drift count: 0.** Eleven entries, D-1300 to D-1310: six `spec-gap` (D-1300, D-1301, D-1302,
D-1303, D-1306, D-1309), four `discovery` (D-1304, D-1307, D-1308, D-1310) and one `irreducible`
(D-1305).

## Close-out: accepted rows

The maintainer accepted every row proposed by Unit 85 on 2026-12-10. They are RFC 0103 rows 21
to 31, for D-1300 to D-1310. Row 21 settles row 18 for every source but Temporal's; row 26
amends row 6, and row 29 row 16. Row 30 is D-1309's proposed row. It leaves out the last
sentence of D-1309's "Built", that the two source findings stay the module's startup
expectations: D-1551 (Unit 90, RFC 0103 row 20) supersedes it, and it stays as written.

---
