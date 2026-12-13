# RFC 0103 — Strict ciphertext acceptance across every decoder

- **Status:** 🚧 In progress — P1 shipped (#1147): one plaintext declaration, and a gate at every
  decoder but Temporal's and Inngest's (rows 22 and 27). The Temporal bound mode (P2–P3) needs its
  replay census first (§10).
- **Scope:** What a decoder does with a stored or received value that is not ciphertext, or
  that is ciphertext and does not open, on every surface that decrypts. Today document fields
  have a strict switch (`FieldEncryption.reject_plaintext`). Every other surface tolerates
  legacy plaintext, with no switch and no record that it did. This RFC adds five things.
  - **A declaration.** One deployment-wide `PlaintextAcceptance` on `CryptoDepsModule`:
    `tolerate` or `reject`, with named allowances, each a source, a cutoff, an owner and a reason. Every
    encrypting decoder resolves its own source's mode where it already resolves the keyring.
    It combines with `reject_plaintext`, and the stricter wins.
  - **An invariant.** A value recognized as ciphertext is opened or refused, never read as
    plaintext. It is stated as rules every decoder meets.
  - **The check at every decoder:** the payload choke point `decrypt_payload` (outbox relay,
    consumers, document cache, durable runs and steps, rotating credentials, Inngest), object
    storage, idempotency results and search snapshots.
  - **A bound mode for the Temporal payload codec.** Namespace, tenant and, outside three
    declared carve-outs, the workflow id go into the AAD through the SDK's serialization
    context. Old histories stay readable through an explicit allowlist, and replay is
    untouched.
  - **Telemetry.** Legacy-read counters and wiring findings.

  The default stays `tolerate`: flipping it is a release decision (row 4). Not covered:
  envelope format and suite dispatch (RFC 0104), key authorization (RFC 0102), migration
  tooling (RFC 0105), producer signatures (RFC 0107).
- **Related:** [`payload.py`](../src/forze/application/integrations/crypto/payload.py)
  (`decrypt_payload` :199, `decrypt_consumed_payload` :239);
  [`field_encryption.py`](../src/forze/application/contracts/crypto/field_encryption.py)
  (`binds_record_id` :73, `reject_plaintext` :84);
  [`codec.py`](../src/forze/application/integrations/crypto/codec.py) (`_reject_plaintext` :436);
  [`adapter.py`](../src/forze/application/integrations/storage/adapter.py) (`_decrypt_ranges`
  :932, `_decrypt_full` :984, ranged reads :1168);
  [`idempotency/encryption.py`](../src/forze/application/integrations/idempotency/encryption.py)
  (`_open` :114); [`snapshot.py`](../src/forze/application/integrations/search/snapshot.py)
  (`_open_ids` :275); [`document/cache.py`](../src/forze/application/integrations/document/cache.py)
  (`_open_doc` :411, `_decode_cached` :473);
  [`_relay_core.py`](../src/forze_kits/integrations/outbox/_relay_core.py) (:379-395);
  [`runner.py`](../src/forze_kits/integrations/consumer/runner.py) (`_decrypt_message` :177);
  [`forze_temporal/kernel/crypto.py`](../src/forze_temporal/kernel/crypto.py)
  (`EncryptingPayloadCodec` :49, `_ChainedPayloadCodec` :96);
  [`posture.py`](../src/forze/application/execution/posture.py) (`WiringFinding` :47,
  `LifecycleContributor` :87); [`encryption-matrix.md`](../pages/docs/reference/encryption-matrix.md);
  [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
  (`CryptoRequirement` "legacy allowed until", `CryptoEvidence`, error family);
  [RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md) (scope
  rules S1–S4); [RFC 0104](0104-envelope-v2-an-authenticated-header-and-dispatch-by-suite.md);
  [RFC 0105](0105-crypto-migration-plan-execute-verify.md);
  [RFC 0061](0061-production-posture.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), shared
  model §2 invariant 5; document F2 §"Current implementation", §"Registry and migration
  behavior" (first bullet) and §"Integration-specific decisions" (outbox/inbox/queues,
  Temporal, idempotency and snapshots rows); document F4 §F-05 and the "Downgrade" gate.
  Adopted with RFCs 0098–0116.

---

## 1. Summary

Each encrypting surface becomes a named **source**: `outbox:orders`, `storage:avatars`,
`fields:customers`, `temporal:prod`. Each source runs in one of two modes, and one declaration
on the crypto module says which:

```python
CryptoDepsModule(
    kms=kms,
    directory=directory,
    plaintext=PlaintextAcceptance(
        default="reject",
        allow=(
            LegacyPlaintext(
                source="outbox:orders",
                until=datetime(2027, 3, 1, tzinfo=UTC),
                owner="payments",
                reason="pre-encryption backlog; drains by February",
            ),
        ),
    ),
)
```

- **Under `reject`.** A value that is not ciphertext raises `core.crypto.plaintext_rejected`,
  the code fields already use, unless an allowance names the source. Each allowance lapses at
  the first boot after its cutoff.
- **Under either mode.** A value recognized as ciphertext is opened or refused, and its failure
  never turns into plaintext.
- **Visibility.** Every tolerated read is counted per plane and named once per source in a
  warning, and RFC 0105's verify counts what is left per surface, so a deployment learns when its
  legacy data is gone instead of guessing.
- **Temporal.** The codec gains a bound mode that puts the payload's namespace, tenant and
  workflow id into the AAD, through the SDK's serialization context. Namespace and tenant alone
  bind a payload to the tenant it was sealed for, not to the workflow decoding it; the workflow
  id does that. Contexts with no usable workflow id are declared carve-outs that carry the
  weaker binding (§5.4). Old histories stay readable through allowances, and what a payload
  decodes to never changes, so replay is untouched.

## 2. Motivation

The shared model's invariant 5 has three parts:

- policy applies at acceptance as well as issuance;
- read-old/write-new is a migration mode, not a permanent fallback;
- "unknown format is not plaintext".

Forze tolerates legacy plaintext on every surface so that encryption can be switched on
without downtime, which is the right default for a rollout. Two things make it the wrong
permanent state.

- **Tolerance has no end.** Outside document fields nothing can switch it off, and nothing
  records that it happened. The matrix states it outright: "Legacy plaintext rows still relay"
  (`encryption-matrix.md:74`).
- **The cost is already written down.** The one strict switch documents why it exists: the
  read path's tolerance "is also a fail-open hole once the backfill is done — an attacker with
  write access could replace a ciphertext with chosen plaintext and have it accepted"
  (`field_encryption.py:87-90`). Every tolerating surface has the same property once its
  migration is done.

The Temporal codec carries a trade-off of its own, recorded in its module docstring
(`crypto.py:8-18`). The AAD is the constant `b"forze.durable"`, so that the context-free worker
decode never needs ambient context. Tenant isolation rests on the per-tenant key named in the
envelope. The package asks that payload AAD bind its context. The SDK now provides the context
needed to do that without ambient state (§3).

## 3. Current state

Every decoder of a forze ciphertext, verified against the code:

| Surface | Decoder | Recognizes ciphertext by | A non-ciphertext value today | Switch |
| --- | --- | --- | --- | --- |
| Document fields, and search, analytics, graph and procedures through the same policy | `codec.py` (`_parse_envelope` :100-110) | format-specific; classified by the P1 census | tolerated | `FieldEncryption.reject_plaintext` (`field_encryption.py:84-97`, 0.5.0) |
| Object storage | `adapter.py` `_decrypt_ranges` :932-982, `_decrypt_full` :984-1014, ranged reads :1168-1190 | `FZEc` / `FZEv` magic | passed through | none |
| Payload choke point | `payload.py` `decrypt_payload` :199-233, `decrypt_consumed_payload` :239-280 | one-key wrapper `{"__fz_enc__": str}` (`payload_envelope.py`) | returned unchanged (:213-214, :255-256) | none |
| Idempotency results | `idempotency/encryption.py` `_open` :114-119 | `FZEv` magic | replayed as-is | none |
| Search snapshots | `snapshot.py` `_open_ids` :275-327 | sealed-key prefix | replayed as-is (:325) | none |
| Temporal payloads | `forze_temporal/kernel/crypto.py` `decode` :74-88 | `encoding` metadata `binary/forze-encrypted` (:35) | passed through (:78-81) | none |
| Sealed series | `series/codec.py` `open` :85-101 | a sealing spec opens every row | refused: "a store keeps the encryption it was created with" (`series/engine.py:231-237`) | strict by construction |
| Sealed SQLite | `forze_sqlite/kernel/sealed.py` | every row is opened | refused, `sqlite_row_unreadable` (:44) | strict by construction |

- **Callers of the payload choke point.**
  - Outbox: the relay (`_relay_core.py:379-395`) and the outbox helpers in `integrations/outbox/payload_crypto.py` (`decrypt_outbox_payload`
    :56-71, `decrypt_consumed_payload` :74-89).
  - Consumers: `runner.py:177-200` and `commit_stream_runner.py:106`.
  - Transport codecs pass the wrapper through to them unopened: `queue/codec.py:89-108`,
    `forze_redis/adapters/codecs.py:124-160`, `forze_kafka/adapters/codecs.py:51-64`.
  - Inngest: `forze_inngest/execution/registration.py:287`, `adapters/crypto.py:39-53`.
  - The document cache (`cache.py:411-420`, :473-498).
  - Durable runs and steps: `forze_postgres/adapters/durable/run_store.py:1311`,
    `function_step.py:156`, and the Mongo twins (:1309, :186).
  - Rotating credentials: Postgres :287, Mongo :395, mock :168.
- **What `reject_plaintext` already covers.** It refuses a non-ciphertext value in a sealed
  field slot with `core.crypto.plaintext_rejected` (`codec.py:436-450`). It also ends
  `binds_record_id`'s read under the legacy id-less AAD. The policy docstring documents both
  (:73-82, :97-98), and the matrix states the field tolerance (:50-53).
- **Recognition comes first on every row.** Each decoder decides by format before it decrypts.
  A matching magic with an unknown version fails closed: `unpack_envelope` raises
  `core.crypto.envelope_unsupported_scheme` (`base/crypto/envelope.py:178-205`). RFC 0104 keeps the `FZEv`
  magic, so the rule holds for v2.
- **The Temporal codec.**
  - It is opted into through `TemporalConfig.encrypt_payloads` (`value_objects.py:72`) and
    composed by the startup hook (`execution/lifecycle/pool.py:78`).
  - The dependency is pinned `temporalio>=1.23.0` (`pyproject.toml:122`); the lock has 1.36.1.
  - `WithSerializationContext` exists in both 1.23.0 and 1.36.1, checked against the cached
    wheels. A `PayloadCodec` that implements it receives `with_context(context)` carrying one
    of two shapes:
    - `WorkflowSerializationContext(namespace, workflow_id)`, where `workflow_id` is `str | None`
      in 1.23.0 and `str` in 1.36.1;
    - `ActivitySerializationContext(namespace, …, workflow_id, …)`, where `workflow_id` is
      `None` for an activity no workflow started.

    1.36.1 adds a third, `NexusSerializationContext(endpoint, service, operation)`, marked
    experimental, with no namespace and no workflow id. 1.23.0 does not have it.
  - The SDK documents two limits. For schedules, the workflow id "may be the workflow ID prefix
    as configured". For Nexus, "decoders must continue to accept payloads encoded without
    context".
- **Nothing reports a legacy read.** No counter, log line or finding exists for one, on any
  surface.

### The package's claims, checked

| Claim | Verdict |
| --- | --- |
| "`payload.py` deliberately permits legacy plaintext" (F2) | Correct (`payload.py:207-214`). |
| "The encryption matrix documents analogous field migration and cache gap" (F2) | Field migration, yes (:50-53). The cache row is out of date, because the document cache has sealed field-encrypted bodies since 0.4.0 (#208). [RFC 0116](0116-encrypted-values-in-external-caches.md) corrects it. |
| "Confirm every actual decoder before enforcing policy" (F2) | Done: the table above. Series and sealed SQLite are already strict. |
| Temporal: "old histories readable through explicit allowlist" (F2) | No allowlist exists. Unmarked payloads pass through (`crypto.py:78-81`). |
| Idempotency and snapshots: "include op/key/tenant AAD" (F2) | **Already shipped** (`idempotency/encryption.py:92-104`; snapshot keys sealed under `("search.snapshot", tenant, run_id)`). |
| Idempotency and snapshots: "stale legacy reads reported" (F2) | Absent, here and on every other surface. |
| Outbox and queues: "strict consumer after cutover, no plaintext fallback" (F2) | No strict mode exists. The relay and the consumers pass plaintext through on `end_to_end` routes (`_relay_core.py:383-386`; `runner.py:199-200`). |

## 4. Goals / Non-goals

**Goals**

- Every encrypting decoder can refuse non-ciphertext. One declaration covers the deployment,
  and an allowance per source covers the datasets that are still legacy.
- An allowance is named, owned and dated. A stored record can never declare itself old.
- Ciphertext that fails to open is refused in every mode. A KMS outage is never plaintext.
- Tolerance becomes visible: counted per plane, named per source, and listed as evidence for
  [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
  and the inventory of [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md).
- The Temporal codec binds new payloads to their context, and old histories replay unchanged
  under an allowance.
- No default changes in the first release.

**Non-goals**

- **Not the envelope format.** Suite ids, the authenticated header and the rule against trying
  algorithms until one succeeds are [RFC 0104](0104-envelope-v2-an-authenticated-header-and-dispatch-by-suite.md)'s.
  This RFC relies only on recognition coming before decryption.
- **Not key authorization.** Which key may open a recognized value is
  [RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md)'s. The
  Temporal bound mode uses its rules S1 and S4.
- **Not migration.** Rewriting legacy rows is the existing `reencrypt_*` helpers and
  [RFC 0105](0105-crypto-migration-plan-execute-verify.md). This RFC says when tolerance may
  stop, and counts what is still tolerated.
- **Not producer authentication.** "Sign producer identity separately if needed" is
  [RFC 0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md)'s,
  and it is demand-gated there.

## 5. Design

### 5.1 The declaration

```python
@attrs.define(frozen=True, slots=True, kw_only=True)
class LegacyPlaintext:                       # proposed, forze.application.contracts.crypto
    source: str                              # "<plane>:<name>", e.g. "outbox:orders"
    until: datetime                          # aware; the allowance lapses at the first boot after it
    owner: str                               # required, non-blank: who removes it
    reason: str                              # required, non-blank: why it exists (cf. Exempt)

@attrs.define(frozen=True, slots=True, kw_only=True)
class PlaintextAcceptance:                   # proposed
    default: Literal["tolerate", "reject"] = "tolerate"
    allow: tuple[LegacyPlaintext, ...] = ()
```

- **Registration.** `CryptoDepsModule(plaintext=...)` registers the policy under a
  `PlaintextAcceptanceDepKey`. Each encrypting decoder resolves a `PlaintextGate`, a small
  resolved object holding the source and its mode. It does so at construction, where it
  already resolves `KeyringDepKey`.
- **Modes.**
  - `reject` with no matching allowance: a non-ciphertext value raises `validation`
    `core.crypto.plaintext_rejected`.
  - `tolerate`, or an allowance in force: the value passes and is counted (§5.6).
- **Sources.** Names come from what the surface already declares:
  - `fields:<document spec>`
  - `storage:<storage spec>`
  - `outbox:<outbox spec>`
  - `queue:<spec>`, `stream:<spec>`, `pubsub:<spec>` (consumers)
  - `cache:<document spec>`
  - `idempotency:<spec>`
  - `snapshot:<search spec>`
  - `durable:<route>`
  - `rotating_credential:<spec>`
  - `temporal:<namespace>[/<workflow-id prefix>]` (§5.4)
- **Stricter wins.** `FieldEncryption.reject_plaintext=True` keeps its spec strict even under
  a tolerant deployment. A deployment-wide `reject` makes every field strict unless an
  allowance names `fields:<spec>`. An allowance only ever loosens the deployment default,
  never a spec's own `reject_plaintext`.
- **Validation.** At the wiring pass, the crypto module implements `LifecycleContributor`,
  whose `startup_expectations` receives the spec registry. It reports `WiringFinding`s, never
  values:
  - an allowance naming no encrypting source;
  - an allowance naming a reject-only source (series, sealed SQLite);
  - an allowance whose `until` has passed: `rule="legacy plaintext allowance lapsed"`.

  A duplicate source or a naive `until` refuses with `configuration` at construction. Under a
  production posture a finding refuses the boot ([RFC 0061](0061-production-posture.md)).
  Otherwise it is logged as a warning.
- **No provenance in the record.** The record never proves its own age. A test such as
  "created before the cutoff" would read a timestamp stored beside the value and exactly as
  writable. The allowance is configuration the deployment owns.
  - *Provenance for removing an allowance:* RFC 0105's verify report showing zero legacy rows
    for the source.
  - *Where legacy and new cannot be told apart,* strict acceptance waits until the source is
    migrated. The allowance records the gap, and the evidence reports it.
  - *A trusted storage schema or version* (a new table, bucket or spec that only encrypting
    writers have written) is the same move as a separate topic (§5.3): the new source is
    `reject` from its first row and needs no allowance. Forze adds no per-row version for it,
    since a stored version is as writable as the value beside it.

### 5.2 The invariant

| Rule | Statement |
| --- | --- |
| **R1** | A value the decoder recognizes as ciphertext (magic, wrapper, Temporal marker) is opened or refused. Any failure after recognition raises, in every mode, including authentication, parsing, key authorization and KMS unavailability or timeout. No failure ever falls back to returning the stored value. |
| **R2** | Recognition precedes decryption. Tolerance applies only to a value recognized as *not* ciphertext, and never depends on how a decryption attempt turned out. |
| **R3** | A format whose ciphertext carries no marker cannot meet R2 under `tolerate`. Such a source meets the invariant only under `reject`, and its `tolerate` mode is reported as not meeting it (§5.6). P1's census classifies every source's format. |
| **R4** | Falling back to a weaker binding after an authentication failure is a legacy allowance, like plaintext. That covers `binds_record_id`'s id-less AAD and the Temporal v1 constant AAD. It is permitted under `tolerate` or a matching allowance and refused under `reject`, with the proposed code `core.crypto.legacy_binding_rejected` (family in RFC 0100). |
| **R5** | Malformed recognized ciphertext raises, in every decoder. |

### 5.3 The check at each decoder

- **The payload choke point.** `decrypt_payload(cipher, payload, *, domain, tenant_id,
  record_id, accept: PlaintextGate = TOLERATE)` consults the gate on its plaintext branch.
  `decrypt_consumed_payload` forwards it.
  - The keyword defaults to `TOLERATE`, so callers outside the repository keep today's
    behaviour.
  - Every caller in `src/` passes its source's gate. The census test fails the build on one
    that does not (§6).
- **Object storage.** The three plaintext branches (:978-980, :1014, and the ranged path) take
  the `storage:<spec>` gate.
- **Idempotency results** (`_open`) take `idempotency:<spec>`.
- **Cache-like surfaces turn a refusal into a miss.** For the document cache and search
  snapshots, a refused entry is not data: the source of truth re-seals it.
  - The document cache: `_decode_cached_or_miss` (`cache.py:500-522`) catches only
    `ValueError` and `TypeError` and lets crypto errors propagate. It is widened to catch the
    gate's refusal, and only that, as a miss.
  - Snapshots: `_open_ids` replays a plaintext id as-is (`snapshot.py:325`). It changes to
    signal a refusal, and the page read answers it with `None`, as it answers an expired run
    (`snapshot.py:983-996`).

  Stores of record raise.
- **Messaging.**
  - *Relay.* On an `end_to_end` route, a plaintext row under `reject` is poison through the
    relay's existing decode-failure path. The row does not publish. On `at_rest`, the gate
    runs inside `decrypt_outbox_payload`.
  - *Consumers.* A refused message takes the consumer's existing poison disposition, the same
    as a message that does not decrypt. The handler never sees it.
  - *Interchangeability.* The package asks to "bind immutable routing context and replay
    policy". This RFC declines the routing half: routes and topics stay out of the AAD. The
    messaging plane deliberately shares one domain, so a message decrypts identically
    whichever path produced it (`payload.py:10-15`). Binding the route would break that, and
    the AAD already binds tenant and event id. The replay half is the inbox's dedup on the
    event id, unchanged.
  - *What stays visible.* Metadata, headers and dedup ids, as today.
  - *A separate topic.* The docs recommend moving encrypted traffic to a new queue or topic
    when a backlog cannot drain. The strict consumer then never meets legacy, and no allowance
    is needed. This is the package's "prefer … a separate topic".

### 5.4 Temporal: a bound mode

```python
@attrs.define(slots=True, kw_only=True, frozen=True)
class EncryptingPayloadCodec(PayloadCodec, WithSerializationContext):
    cipher: BytesCipherPort
    tenant_provider: Callable[[], TenantIdentity | None] | None = None
    bind_context: bool = False                    # proposed: True writes v2
    unbound_workflow_prefixes: tuple[str, ...] = ()  # proposed: schedule carve-outs (row 11)
    _context: SerializationContext | None = None  # workflow, activity or, from 1.36.1, Nexus

    def with_context(self, context: SerializationContext) -> Self:
        return attrs.evolve(self, context=context)   # the SDK swaps in the copy per operation
```

- **Writing v2.** With `bind_context=True`, `encode` writes the following:
  - metadata `encoding = binary/forze-encrypted-v2`;
  - metadata `forze-tenant = <tenant id or "">`, carried like the message plane's tenant
    header;
  - the AAD, length-prefixed per field like the idempotency AAD, so field boundaries cannot
    collide:

    ```
    forze.durable.v2 | ns=<namespace> | tenant=<tenant id or ""> | wf=<workflow id>
    ```

  The tenant is also the keyring scope (RFC 0102 S1), or the deployment scope (S2) when it is
  empty.
- **What binds what.** The tenant rides the payload's own metadata, so namespace and tenant
  bind a payload to the tenant it was sealed for, not to the workflow decoding it. Only the
  workflow id ties a payload to its workflow, so bound mode binds it everywhere except three
  declared carve-outs. A carve-out drops `wf=` and binds namespace (where the context has one)
  and tenant only:
  - *Schedule-started workflows,* by the workflow-id prefixes the deployment lists in
    `unbound_workflow_prefixes`. At schedule creation the SDK may hand the codec the configured
    prefix instead of the final id (§3).
    - The list is part of the binding, so it may only grow while histories sealed under it are
      retained. Removing or narrowing an entry changes the binding expected for payloads already
      sealed, so it waits for a drained retention window; the docs say so.
    - A prefix matches with `startswith`, so a broad one unbinds workflows it was never meant
      for. Construction refuses an empty prefix, and the docs ask for each schedule's own
      configured id prefix, never a shared stem.
  - *Activities with no workflow id,* which no workflow started.
  - *Nexus contexts* (1.36.1), which carry no namespace or workflow id. The SDK requires their
    decoders to accept payloads encoded without context, so this carve-out binds the tenant
    only.

  The decoder picks the binding from its own context and configuration, never from the
  payload: a payload sealed without `wf=` opens only where the decoding context is itself a
  carve-out. The docs name the carve-outs and their weaker binding.
- **Tenant payloads in a carve-out.** The codec has no source for the receiving side's tenant
  apart from the payload, so in a carve-out the payload's own `forze-tenant` picks the AAD and
  the key scope. A tenant payload moved into another tenant's operation there would open as the
  sender's. So a carve-out with no workflow id at decode (an activity no workflow started, a
  Nexus context) opens only deployment-scoped payloads (empty `forze-tenant`) by default. A
  deployment that passes tenant payloads through one lists it in `tenant_payload_carve_outs`,
  and accepts that weaker binding by doing so. A refused payload raises `configuration`,
  naming the carve-out and the setting. Listing a schedule prefix is already that opt-in for
  the workflows it covers, and the docs say so.
- **Missing context.** In bound mode, `encode` refuses with `configuration`, naming the
  operation, when no context reached it, or when its context has no workflow id and is not a
  carve-out. It never seals under a weaker binding than its context allows.
- **Decoding v2.** `decode` rebuilds the AAD from its context plus the metadata tenant. Any
  failure raises (R1).
- **Decoding legacy.** A v1-marked or unmarked payload is a legacy binding (R4) or plaintext,
  judged by the `temporal:<namespace>[/<workflow-id prefix>]` source against the context.
  - Under `tolerate`, or an allowance matching the namespace and workflow-id prefix, it is
    accepted. A v1 payload opens through `decrypt_unscoped`, RFC 0102 S4: the honest, counted
    form of the context-free decode. A cipher without it keeps its port `decrypt` (RFC 0102
    §5.2).
  - Under `reject` with no match, it raises `legacy_binding_rejected` or
    `plaintext_rejected`.
- **Chained codecs.** `_ChainedPayloadCodec` implements `WithSerializationContext` and forwards
  the context to the inner and outer codecs that implement it. Without this, a chain would hide
  the context from the encrypting codec.
- **Replay.** Decoding is a pure function of payload bytes, context and keys. The bound mode
  changes what `encode` writes and what `decode` accepts. It never changes what an accepted
  payload decodes to.
  - A replay therefore either decodes the same inputs, or fails the workflow task visibly,
    and the worker retries it. It never decodes a different value.
  - No workflow code, command sequence or history shape changes.
- **Rollout, three steps:**
  1. `bind_context=True` with a tolerant source. New payloads are v2, and every old one still
     reads.
  2. Every workflow started before step 1 closes. Long-runners that do not get allowances by
     workflow-id prefix.
  3. `reject` for the namespace's source.

  `TemporalConfig` gains `bind_payload_context: bool` and `unbound_workflow_prefixes`,
  forwarded by the startup hook.
- **Sizes.** The codec adds one short metadata entry per payload. History size limits remain
  the Temporal server's configuration (§8).

### 5.5 Draining legacy, surface by surface

| Surface | How legacy goes away | A fitting `until` |
| --- | --- | --- |
| Fields, object storage | `reencrypt_documents` / `reencrypt_objects` (`maintenance.py:104, :158`) or RFC 0105, run while the source still tolerates | after RFC 0105's verify shows zero |
| Outbox, queues, streams | rows and messages written before encryption are consumed or expire; or traffic moves to a new topic | the oldest pre-encryption message's retention |
| Document cache, snapshots | TTL (`CacheSpec.ttl`, default 300 s; snapshot TTL) | enable time plus the longest TTL |
| Idempotency results | TTL (`IdempotencySpec.ttl`, default 24 h) | enable time plus the TTL |
| Durable runs and steps | runs finish, or are purged past retention (`purge_finished`) | the retention window |
| Rotating credentials | the next write reseals a grant: a rotation on use, or a `put`. An idle grant is never rewritten | once the admin scan (`due_for_refresh`, idle since encryption reached every writer) lists no live grant in any tenant; `CredentialSweeper` refreshes what it lists. Never a rotation period alone |
| Temporal | workflows started before bound mode close (§5.4) | per long-runner prefix |

A sweep reads through the tolerant decoder. It must therefore finish **before** its source
moves to `reject`, or it refuses the rows it came to rewrite. The docs state that ordering.

### 5.6 Telemetry and evidence

- **Counters.**
  - `forze.crypto.legacy_reads`, labelled `forze.crypto.plane`.
  - `forze.crypto.plaintext_rejected`, labelled `forze.crypto.plane`.

  The plane is the source's kind (`fields`, `storage`, `durable`, `temporal`, …), a closed set
  forze defines, so the label set is bounded and holds no application text. The rest of a source
  names a spec, a route or a workflow-id prefix, which are the application's text, so it never
  becomes a label, as RFC 0099 §5.6 rules for route names. Labels never carry tenant, record or
  key ids.
- **Logs.** The first tolerated read of a source in a process logs one warning naming the
  source, never the value. Later reads are counted, not logged.
  - A source is built from declared names only: spec names, the durable store's route as
    declared, the Temporal namespace and the configured workflow-id prefixes. It never holds a
    tenant that forze resolves, and a tenant-resolved route is never resolved into it.
  - Forze cannot tell a tenant id that the application wrote into one of those names. The docs
    say sources are logged as written, as RFC 0099 says of route names, and a composition that
    names a route or prefix after a tenant renames it.
- **Evidence.**
  - *To RFC 0100:* each source reports `CryptoEvidence` as component `plaintext:<source>`,
    purpose `aead_storage`, with the keyring's `v1_suite(...)` as `configured_suite` (so the
    record meets the key-size requirement of every preset). Its observed properties include
    RFC 0100's `plaintext_refused` exactly when the source runs under `reject` with no
    allowance in force. It carries no limitation. RFC 0100's `aead_storage.plaintext`
    requirement judges only `plaintext:` components. Strict presets require `plaintext_refused`, so
    `tolerate` fails under them and passes under the baseline. A markerless source under
    `tolerate` therefore never shows the property, which is how R3 is reported.
  - *To RFC 0099:* its inventory lists each source's mode and each allowance with its `until`.

### Alternatives considered

- **A `reject_plaintext` flag on every spec type.** It copies the field precedent. That means a
  dozen flags on outbox, queue, storage, idempotency, Temporal and the rest, each reviewed
  alone, with no single place showing whether the deployment is strict. One declaration
  scales; the field flag stays for per-spec strictness.
- **Cutoff by record timestamp.** Lets old rows pass and new ones fail without an operator
  date. It trusts a field that sits beside the value and is exactly as writable as it, so a
  forged "old" row passes. The package rules it out: "an arbitrary unwrapped object cannot
  decide it is old".
- **Lapse at runtime.** Enforces the date to the minute. It also turns a calendar date into a
  production outage at midnight, in a process nobody restarted. A lapse at boot fails at
  deploy time, where it can be fixed.
- **Trying the bound AAD, then the legacy one.** Keeps old Temporal payloads readable with no
  allowlist. That is the fallback after an authentication failure that the shared model's
  invariant 5 forbids: it reads every payload under the weaker binding. A v2 marker makes it
  unnecessary for Temporal. R4 keeps one trial fallback, `binds_record_id`'s id-less AAD, only
  because it already ships and P1 changes no default: a source under `tolerate` never shows
  `plaintext_refused` (§5.6), and `reject` ends the fallback.

## 6. Tests

- **Acceptance battery.** A new `tests/support/plaintext_acceptance_conformance.py`, run for
  every source in §3:
  - modes: `tolerate`, `reject`, allowance in force, allowance lapsed;
  - values: plaintext, valid ciphertext, tampered ciphertext, malformed recognized ciphertext,
    plaintext shaped like the wrapper, and recognized ciphertext under a KMS double that raises
    `unavailable` or times out.

  The expected matrix:
  - tampered, malformed and unavailable never return a value in any mode;
  - plaintext passes exactly when tolerated or allowed;
  - cache-like sources answer a refusal with a miss.
- **Downgrade** (F4 gate):
  - **Stripped envelope.** Ciphertext replaced by plaintext is refused under `reject` on every
    source.
  - **Old writer against a strict reader.** Pre-encryption rows and v1 Temporal payloads are
    refused under `reject` and read under a matching allowance.
  - **Provider timeout.** A provider timeout during decrypt never yields the stored value.
  - **Not here.** Algorithm-header substitution belongs to RFC 0104. Stripped recipients and
    signatures belong to RFCs 0106, 0107 and 0113.
- **Census.** An AST test over `src/`:
  - every `decrypt_payload` and `decrypt_consumed_payload` call passes `accept=`;
  - every branch that returns a stored value after an `is_envelope`, `is_chunked_envelope` or
    `is_encrypted_payload` miss sits in a module that consults a gate.

  The allowlist covers the reject-only stores.
- **Wiring.** Each of these is reported:
  - an allowance naming an unknown source, or a reject-only source;
  - a lapsed allowance: refused under `ProductionPosture`, a warning otherwise;
  - a naive `until`;
  - the stricter-wins combination with `reject_plaintext`.
- **No values in output.** A secret planted as legacy plaintext appears in no log line, counter
  label or raised error. This is the posture battery's no-values leg, reused. A planted route
  name appears in no counter label: the two counters carry `forze.crypto.plane` alone.
- **Temporal.** Unit tests in `tests/unit/test_forze_temporal/test_payload_encryption.py`;
  replay tests under `tests/integration/test_forze_temporal_integration/`.
  - v2 round trips with workflow and activity contexts.
  - Context forwarding through `_ChainedPayloadCodec`.
  - Missing context in bound mode refuses to encode.
  - A recorded v1 history replays under an allowance and fails its workflow task without one,
    never with different data.
  - A v2 history replays to identical inputs.
  - Child workflows and continue-as-new.
  - A schedule-started workflow under a listed prefix opens its input; the same payload in a
    workflow outside the prefixes refuses.
  - A payload moved into another workflow of the namespace refuses.
  - A Nexus operation's payloads on 1.36.1.
- **Mock conformance.** Mock storage (the shared adapter), the mock outbox and mock rotating
  credentials honor the same gates.
- **DST.** A consumer under `reject` that meets a plaintext message takes the poison
  disposition and never calls the handler.

## 7. Docs

- [`encryption-matrix.md`](../pages/docs/reference/encryption-matrix.md):
  - an "Acceptance" column on both tables;
  - the "Migration tolerance" bullet (:50-53) generalized from fields to every source;
  - the outbox bullet's "Legacy plaintext rows still relay" (:74) qualified by the mode.
- [`encryption.md`](../pages/docs/identity-tenancy-enc/encryption.md): a "Turning tolerance
  off" section covering the declaration, allowances, the §5.5 table and the sweep-first
  ordering. It says a source is logged as written, so a route or prefix named after a tenant is
  renamed first.
- [`temporal.md`](../pages/docs/integrations/temporal.md): bound mode, the three-step rollout,
  and the replay guarantee worded as in §5.4: refusals possible, different data never.
- [`durable-execution.md`](../pages/docs/data-events/durable-execution.md): durable payload
  sources.
- [`metrics.md`](../pages/docs/reference/metrics.md): the two counters, labelled by plane only.
- Wording rules:
  - *"Allowance", never "exception".* It is a dated, owned window.
  - *No claim of strictness for a markerless source under `tolerate`.*

## 8. Out of scope

- **Suite and version dispatch.** The registry, read allowlists by version and the prohibition
  on trying algorithms until one succeeds are [RFC 0104](0104-envelope-v2-an-authenticated-header-and-dispatch-by-suite.md)'s.
  This RFC holds only to R2.
- **Inbox records.** They are dedup ids, not a decoder, and they stay plaintext
  (`encryption-matrix.md:82`).
- **Producer signatures on messages.** Demand-gated in [RFC 0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md).
- **Temporal history and header size limits.** They are Temporal server configuration. The
  codec adds a few bytes of metadata and no new payloads.
- **The default flip.** A release decision (row 4), sequenced in [RFC 0098](0098-cryptographic-resilience-program.md)'s
  release plan.

## 9. Risks

- **A deployment flips to `reject` before its sweep finishes.** Reads of unmigrated rows then
  fail. Mitigation: the legacy-read counter shows the remainder, the docs put the sweep first,
  and RFC 0105's verify report is the gate.
- **An allowance becomes the new permanent tolerance.** A dated allowance can be re-dated
  forever. Mitigation: each one is a reviewed line with an owner, and RFC 0100's evidence
  reports its cutoff. Accepted: forze cannot stop an operator moving a date.
- **Strict Temporal decode strands a long-running workflow.** Its old payloads refuse, and
  its task fails until an allowance is added. Mitigation: rollout step 2, and prefix
  allowances. The failure is visible and retried, never silent.
- **Misreading "reject" as "everything is encrypted".** `reject` governs acceptance only.
  Coverage stays `required_encryption`'s and reach stays `required_reach`'s. The docs keep the
  three apart.
- **A carve-out widens a tenant's reach.** In a listed carve-out the payload's own tenant picks
  its key scope, so a tenant payload replayed into another tenant's operation opens as the
  sender's. Mitigation: tenant payloads are refused in workflow-less carve-outs unless listed,
  and the docs name what listing gives up.
- **The census test misses a decoder added later.** Mitigation: the test fails on any
  unclassified recognition branch, so a new decoder must pick a gate or join the allowlist.

## 10. Unresolved questions

- **Which Temporal payload kinds reach the codec without a usable context** (row 19), beyond
  row 11's three carve-outs: memos, failures, schedule actions, queries, and Nexus paths with
  no context at all. Settled by replay tests on 1.23.0 and the locked 1.36.1, before P2 ships.
  Any kind that cannot be bound is declared, not guessed.
- **Names for spec-less sources.** The durable store route and the Temporal namespace (row 18).
- **Who calls the gate on Inngest events.** The registration path or the adapter helper.
  Implementation's choice, logged.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | R1–R2: recognition precedes decryption. A value recognized as ciphertext is opened or refused in every mode, and no failure, whether authentication, parsing, key authorization or KMS unavailability, returns the stored value. RFC 0104's reader rules and RFC 0105's verify counts assume it. |
| 2 | `LOCKED` | Legacy plaintext is accepted only by declaration: a source, an aware `until`, a non-blank owner and a non-blank reason. The fields mirror RFC 0100's `legacy_allowed_until` and `owner` (shared model invariant 9); plaintext is not a suite, so it cannot ride `legacy_suites`. A stored record can never establish its own age, because a stored timestamp is exactly as writable as the value beside it. |
| 3 | `ASSUMED` | One deployment-wide `PlaintextAcceptance` on `CryptoDepsModule`, with sources named `<plane>:<name>`. It combines with `FieldEncryption.reject_plaintext` so the stricter wins, and an allowance only loosens the deployment default. A flag per spec type would scatter the decision over a dozen types with no single view. |
| 4 | `OPEN` | Whether and when the default flips from `tolerate` to `reject` for new deployments. The package names it a deliberate release decision: compatible readers first, secure defaults for new deployments next, strict enforcement opt-in for migrated ones. Settled in RFC 0098's release plan, not by execution. |
| 5 | `ASSUMED` | A lapsed allowance is a `WiringFinding` at boot: refused under a production posture, a warning otherwise. A running process keeps honoring it until restart. A lapse at runtime would turn a date into an unplanned outage. **Amended by row 20.** |
| 6 | `ASSUMED` | Refused plaintext raises the existing `core.crypto.plaintext_rejected`. A refused weaker binding (R4) raises a proposed `core.crypto.legacy_binding_rejected`, named within RFC 0100's family. **Amended by row 26.** |
| 7 | `ASSUMED` | R4: `binds_record_id`'s id-less AAD and the Temporal v1 constant AAD are legacy bindings under the same declaration as plaintext. They are never tried as a fallback once a source is strict. |
| 8 | `ASSUMED` | The document cache and search snapshots answer a refusal with a miss. Both paths change: the cache's miss path is widened to catch the gate's refusal, and the snapshot's `_open_ids` signals a refusal that the page read answers with `None`. Stores of record raise. A refused cache entry is not data, and its source re-seals it. |
| 9 | `ASSUMED` | `decrypt_payload` gains `accept: PlaintextGate = TOLERATE`, so callers outside the repository keep their behaviour. The census test requires every caller in `src/` to pass its source's gate. |
| 10 | `ASSUMED` | The Temporal bound mode uses the SDK's `WithSerializationContext`, present from the pinned 1.23.0 floor to the locked 1.36.1. Its AAD binds namespace, tenant and, outside row 11's carve-outs, the workflow id. The tenant rides payload metadata and is the keyring scope (RFC 0102 S1). `_ChainedPayloadCodec` forwards the context. |
| 11 | `ASSUMED` | In bound mode the workflow id is in the Temporal AAD by default. The tenant rides the payload's metadata, so namespace and tenant bind a payload only to the tenant it was sealed for; the workflow id ties it to its workflow. Three declared carve-outs bind namespace (where present) and tenant only: schedule-started workflows, by deployment-listed workflow-id prefixes, since the SDK may encode with the configured prefix; activities no workflow started; and Nexus contexts, which carry neither namespace nor workflow id. The decoder picks the binding from its own context, never from the payload. A carve-out with no workflow id at decode opens only deployment-scoped payloads unless listed in `tenant_payload_carve_outs`, since there the payload's own tenant picks the AAD and key scope. Replay tests against schedules, child workflows, continue-as-new and activities on 1.23.0 and 1.36.1 confirm it before P2 ships. |
| 12 | `ASSUMED` | Temporal legacy acceptance uses the same `LegacyPlaintext` with sources `temporal:<namespace>[/<workflow-id prefix>]`, matched against the decode context. A v1 payload opens through RFC 0102's counted `decrypt_unscoped`. |
| 13 | `LOCKED` | The codec never changes what an accepted payload decodes to. Strictness only adds refusals, so a replay decodes identical inputs or fails its task visibly. Deterministic replay depends on this, and any design that re-derives or rewrites a historical payload is out. |
| 14 | `ASSUMED` | Messaging routes and topics stay out of the AAD, declining the package's "bind immutable routing context": it would break the documented interchangeability of the message plane, and the AAD already binds tenant and event id. Replay protection remains the inbox's dedup on the event id. |
| 15 | `ASSUMED` | Counters carry the plane only, a closed set forze defines. A source name, built from declared spec, route and prefix names, never becomes a label (RFC 0099 §5.6); in text (its one warning per process, wiring findings, RFC 0099's inventory) it is written as declared. Forze never puts a tenant it resolves into a source, and cannot tell a tenant id the application wrote into a name, which the docs say. |
| 16 | `ASSUMED` | R3: a source whose ciphertext carries no marker meets the invariant only under `reject`, and reports `tolerate` as not meeting it. P1's census classifies every source. **Amended by row 29.** |
| 17 | `ASSUMED` | Sealed series and sealed SQLite are reject-only sources, already strict by construction. An allowance naming one is a finding. |
| 18 | `OPEN` | Names for sources without a spec (the durable store route, the Temporal namespace). Settled when P1 wires the census, and logged. **Settled by row 21 for every source but Temporal's.** |
| 19 | `OPEN` | Which Temporal payload kinds reach the codec with no usable context beyond row 11's carve-outs (memos, failures, schedule actions, queries, Nexus paths with no context). Settled by the replay census on 1.23.0 and 1.36.1 before P2 ships. A kind found is declared as a carve-out or refused; the workflow-id default is never dropped to fit one. |
| 20 | `ASSUMED` | **At the wiring pass, the declaration the crypto module registers implements `LifecycleContributor`, so wiring passed as built `Deps` reports the same findings.** Amends row 5's carrier in §5.1. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1551 (Unit 90). |
| 21 | `ASSUMED` | **The spec-less sources are `durable:run`, `durable:step` and `rotating_credential:store`: one run store, one step journal and one credential store per process, none with a route.** An allowance naming another `durable:` or `rotating_credential:` name is a finding. Settles row 18 for every source but Temporal's, and amends §5.1 "Sources". Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1300 (Unit 85). |
| 22 | `ASSUMED` | **Inngest events are not governed until the receiving function can tell which of its event specs seal; then the registration path judges an unsealed one by `durable:inngest/<function>`, and a refusal stops the run without retrying.** Amends §12 P1 and answers §10's third question. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1301 (Unit 85). |
| 23 | `ASSUMED` | **Only a source that seals consults its gate.** An unsealed route, store or cache gets the inert `TOLERATE`, which counts and logs nothing, so `reject` never refuses data a route never sealed. Amends §5.3. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1302 (Unit 85). |
| 24 | `ASSUMED` | **The declaration reports `plaintext:*` for every source no allowance names, observing `plaintext_refused` exactly under `reject`, and one `plaintext:<source>` per allowance in force, without it.** The inventory lists the declaration's default and each allowance in force as a `legacy_plaintext` exception. Amends §5.6 "Evidence". Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1303 (Unit 85). |
| 25 | `ASSUMED` | **A `plaintext:` record is judged by every `aead_storage` requirement that names no other component, so it fails where the keyring's key size fails, with the same reason.** RFC 0100's `aead_storage.plaintext` adds the `plaintext_refused` judgment. Amends §5.6. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1304 (Unit 85). |
| 26 | `ASSUMED` | **A field codec under `reject` never tries the id-less AAD and raises `core.crypto.aead_auth_failed` for a value that does not open: without trying the fallback, it cannot tell a legacy binding from tampering.** `core.crypto.legacy_binding_rejected` is left to a decoder that can tell the binding apart, if P3 finds Temporal's v1 can. Amends row 6. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1305 (Unit 85). |
| 27 | `ASSUMED` | **Until P3, Temporal payloads tolerate whatever the declaration says, and a `temporal:` allowance is accepted unchecked.** Amends §5.1 "Validation" for P1 and P2. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1306 (Unit 85). |
| 28 | `ASSUMED` | **Forze has no pub-sub subscriber that decrypts; `pubsub:<spec>` is the source an application's subscriber passes to `decrypt_consumed_payload`.** Amends §5.1. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1307 (Unit 85). |
| 29 | `ASSUMED` | **Every source's format carries a marker except searchable fields; they meet the invariant only under `reject`.** The census reads `src/` for gate-taking callables and recognizer calls, with an allowlist of non-decoders. Amends row 16. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1308 (Unit 85). |
| 30 | `ASSUMED` | **A malformed declaration raises `core.crypto.plaintext_declaration`.** A lapsed allowance is a finding no `Exempt` lifts. The counters report every plane, zeros included. Amends §5.1 "Validation" and §5.6. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1309 (Unit 85). |
| 31 | `ASSUMED` | **A searchable value of the ciphertext's shape that fails to authenticate raises `core.crypto.deterministic_auth_failed` in either mode and is never counted as plaintext; only a value without that shape is refused as plaintext.** Amends §5.6, as D-1305 does for sealed fields. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1310 (Unit 85). |

## 12. Phasing

- **P1, execution-ready.**
  - the declaration (§5.1);
  - the invariant rules as tests (§5.2);
  - the gate at every decoder except Temporal (§5.3);
  - the draining docs (§5.5);
  - telemetry and wiring findings (§5.6).

  The default stays `tolerate`. It needs nothing from the other RFCs: findings travel through
  `WiringFinding` before RFC 0100 lands, and the `plaintext_refused` evidence joins when RFC
  0100 P1 does.
- **P2.** Temporal writes v2 behind `bind_context`, with tolerant decode. Gated on the replay
  census (rows 11 and 19) and on RFC 0102 S1/S4.
- **P3.** Temporal strict decode under `reject`, with allowances.
- **P4, a release decision (row 4).** `reject` as the default for new deployments.

RFC 0104 keeps the `FZEv` magic, so recognition, and with it R2, holds for v2 envelopes.
RFC 0105's verify report is the evidence for removing an allowance.
