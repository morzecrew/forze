# RFC 0108 — Security epoch: an anti-rollback floor for crypto policy

- **Status:** 🚧 In progress — P1 shipped (#1142): a declared floor, checked with no I/O when the
  crypto module is built (row 18). P2 adds a persisted floor record, the `forze crypto epoch`
  commands, recovery grants and runtime propagation. P3 (signed floor records) needs
  [RFC 0107](0107-digital-signing-and-verification-ports-with-keysets-and-policy-epochs.md) P1,
  which has shipped, and is demand-gated.
- **Scope:** A monotonic integer, the security epoch, kept in trusted deployment state and
  independent of the application version. Startup refuses a crypto policy whose epoch is below it.
  The RFC covers:
  - **Where the floor lives:** a declared value from deployment configuration, a record in a
    framework-owned document spec, and later a signed record. The effective floor is the maximum
    of the witnesses present.
  - **Changing the floor:** an explicit, audited operator command raises it. Nothing lowers it
    automatically, and nothing raises it automatically either. Recovery is a narrowly scoped,
    expiring, audited grant, never a lower floor.
  - **What a raise does to a running process,** where a refresh is configured:
    - keyring revocation ([RFC 0102](0102-keyring-cache-scoping-separate-budgets-and-revocation-fencing.md));
    - token-cache misses ([RFC 0109](0109-post-quantum-tokens-in-the-identity-plane.md));
    - routed-pool drains ([RFC 0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md));
    - closing realtime connections.
  - **Storage for other named monotonic values:** RFC 0107's keyset epochs, and RFC 0105's
    migration rollback floor as its own `migration:<scope>` records (§5.2).

  New names are proposals: a `security_floor_spec()` and fields on `CryptoDepsModule`.
  `CryptoPolicy.epoch` is RFC 0100's, and this RFC only compares it. No existing contract
  changes. The floor's integration with posture goes through the existing `LifecycleContributor`
  seam.
- **Related:**
  - [`posture.py`](../src/forze/application/execution/posture.py) (`WiringFinding` :47,
    `PostureAware` :72, `LifecycleContributor` :87-122, `ProductionPosture` :267);
  - [`module.py`](../src/forze_postgres/execution/deps/module.py) (:1117-1210), the
    `lifecycle_steps`/`startup_expectations` precedent;
  - [`ports.py`](../src/forze/application/contracts/document/ports.py)
    (`DocumentCommandPort.update(…, rev=…)` :564);
  - [`revocation.py`](../src/forze/application/contracts/authn/ports/revocation.py)
    (`PrincipalEpochPort` :186), a precedent deliberately not reused;
  - [`audit/ports.py`](../src/forze/application/contracts/audit/ports.py) (`AuditPort` :12);
  - [`declaration.py`](../src/forze_cli/ops/declaration.py) (`OpsApp` :105, `ApiKeyIdentity` :28);
  - [RFC 0098](0098-cryptographic-resilience-program.md) (row 7, §5.9);
  - [RFC 0080](0080-shipped-schema-migrations-for-forze-owned-tables.md) (framework-owned tables;
    forze never runs DDL);
  - [RFC 0091](0091-startup-schema-checks-by-default.md);
  - [RFC 0060](0060-audit-spec.md);
  - RFC 0107 §5.6 (keyset epochs).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document
  shared model §2 invariant 7 and §6 (the signed monotonic emergency policy), document F1
  §"Inventory and incident support" (its sentence on persisting a security epoch), and document F4
  §"Operator runbook" step 6 and §F-14 (the security policy recovery drill), adopted with RFCs
  0098–0116.

---

## 1. Summary

RFC 0100's `CryptoPolicy` carries an `epoch`. Whoever tightens a policy, by withdrawing a suite or
raising a requirement, raises its epoch. A deployment then raises its **security floor** to that
epoch once the tightened release is everywhere. From then on:

- **A rollback is refused.** A process whose policy epoch is below the floor refuses to start
  (`core.crypto.policy_below_floor`). This holds in every environment, and an `Exempt` cannot
  waive it.
- **The floor only rises.** No code path writes a lower value, and no process raises the floor
  on its own at boot, so a canary can never strand its own rollback.
- **Recovery is a grant.** To run a lower epoch on purpose, an operator issues a recovery grant.
  It names what it admits, expires, needs a verified identity, and writes an audit entry before
  it takes effect. Unless the record is signed (P3), no grant reaches below the declared floor.

The floor is the maximum of up to three witnesses:

- a value declared in deployment configuration (P1);
- a record in a framework-owned document spec, which works on every document backend (P2);
- a signed record verified against a root that only deployment configuration supplies (P3).

The record can also withdraw named suites from named operations. That restricts the effective
policy without refusing startup, which is how an incident freezes new writes under a suite. With
an opt-in refresh, a running process sees a raise within the refresh interval. It revokes its
keyrings, misses its token cache, drains affected routed pools and closes realtime connections
admitted under the old floor.

## 2. Motivation

- **Rollback re-admits what an incident withdrew.** A policy is code and travels with the image.
  Suppose release 7 withdraws a suite from issue and release 8 has a bug. Rolling back to release
  6 silently re-enables the withdrawn suite. Invariant 7 ([RFC 0098](0098-cryptographic-resilience-program.md)
  row 7) requires that emergency rollback never lowers the security floor automatically.
- **Signatures do not prove freshness.** A valid signature on an old policy proves only that it
  was once authorized. Monotonicity has to come from state the old artifact cannot carry.
- **The package asks for exactly this.** "Persist security epoch in trusted deployment policy,
  prevent reverting to vulnerable configuration in application rollback; require explicit
  narrowly scoped recovery workflow with signed/operator authorization and audit. No
  self-authorizing policy shipped in ciphertext." (F1). Runbook step 6 ends the move to strict
  mode with "persist security floor separately from business version".
- **Three RFCs in this set wait on it.**
  - RFC 0107 keeps its keyset `min_epoch` in configuration "until RFC 0108's trusted store
    exists", and names that a weak anti-rollback (0107 §5.6, §9).
  - RFC 0111 fixes the transport policy at boot and leaves the effective-policy digest in the
    routed fingerprint demand-gated on this RFC (0111 §5.5, row 15).
  - RFC 0109 keys its verify cache by this RFC's floor revision, and leaves closing live
    connections on a raise to this RFC (0109 §5.9).

## 3. Current state

Verified on 2026-12-05.

- **Nothing exists.** `src/` has no security epoch, floor or anti-rollback check. A search for
  `security_epoch`, `security floor`, `anti-rollback` and `policy_epoch` finds nothing. There is
  no `CryptoPolicy` yet; RFC 0100 proposes it.
- **The posture seams fit.**
  - `LifecycleContributor.lifecycle_steps(specs, plan)` lets a deps module add startup steps.
  - `startup_expectations(specs, plan)` reports a finding for any expectation that no step
    `covers`.
  - `ProductionPosture` turns findings into refusals under a posture and into warnings without
    one, and treats an unset environment as production (`posture.py` :87-122, :267).

  The Postgres module adds a framework schema step and reports uncovered routes as
  `postgres_document:<route>` (`module.py` :1117-1210). `LifecycleStep.covers` is a
  `frozenset[str]` ([`value_objects.py`](../src/forze/application/contracts/execution/value_objects.py)
  :206, :243).
- **The document port already does compare-and-set.** `DocumentCommandPort.update` takes the
  expected `rev` (`ports.py` :564) on every backend. A framework-owned spec is catalogued as
  `SpecSource.FRAMEWORK`. `forze schema sql --specs` prints its Postgres table, and forze never
  runs DDL itself (RFC 0080 P2c). RFC 0091 checks the table at startup.
- **A per-principal epoch exists, and is the wrong shape here.** `PrincipalEpochPort` (`current`,
  `hold`, `advance`) keeps one monotonic epoch per principal, and its Postgres store reads a
  missing row as 0 ([`principal_epoch.py`](../src/forze_postgres/adapters/principal_epoch.py)
  :34). A deployment-wide floor must never read absence as 0 once it has been set, and it needs a
  reason, an actor and grants, not just a number.
- **Audit and operator identity exist.** `AuditPort.record(entry)` is the RFC 0060 sink
  (`audit/ports.py` :12-21). `OpsApp` carries a runtime factory and an identity (`declaration.py`
  :105-130). An `ApiKeyIdentity` is verified, while a `StaticIdentity` (:59) is declared by
  whoever runs the command.
- **Realtime connections already have a periodic check.**
  - The WebSocket route checks `expires_at` at least every 30 s
    (`_EXPIRY_CHECK_CEILING_SECONDS`, [`ws.py`](../src/forze_fastapi/realtime/ws.py) :133). It has
    close codes for policy (1008, :113) and reconnect (1012, :119).
  - Socket.IO sweeps expired connections only through the opt-in
    `realtime_identity_expiry_lifecycle_step`
    ([`connection_lifecycle.py`](../src/forze_socketio/connection_lifecycle.py) :48).
- **The keyring purges, and RFC 0102 adds revocation.** `Keyring.purge()` shipped in 0.26.0.
  RFC 0102 proposes `revoke()` as the emergency path and names this RFC as a planned caller.

## 4. Goals / Non-goals

**Goals**

- A rollback to a binary whose crypto policy is older than the floor refuses to start.
- The floor cannot be lowered by redeploying, by a process, or by a single store being rolled
  back while another witness holds it.
- Recovery that is possible, narrow, expiring, attributable and audited.
- A raise that reaches running processes within a bound the operator chooses, with every cache,
  pool and connection that holds old policy dropped.
- One store for RFC 0107's keyset epochs, so they stop living in configuration.

**Non-goals**

- **Protecting binaries that predate this RFC.** They never read the floor. The first release
  with P1 is the oldest rollback target that can be refused.
- **Stopping an attacker who controls the process or every witness.** An application-process
  compromise or a database administrator plus a configuration owner can do anything the
  deployment can (§5.8, [RFC 0098](0098-cryptographic-resilience-program.md) §5.1).
- **Release-version anti-rollback.** The epoch tracks crypto policy, not the application version.
  A bug-fix rollback that keeps the same policy epoch is not refused, by design.
- **Defining `CryptoPolicy`, its `epoch` or the presets.** RFC 0100 owns them; this RFC adds no field.
- **An incident orchestrator.** This RFC supplies the floor and the withdrawal; people run the
  playbook ([RFC 0098](0098-cryptographic-resilience-program.md) §5.9).

## 5. Design

### 5.1 The epoch and the check

```python
# RFC 0100's CryptoPolicy.epoch, which RFC 0100 owns and ships in its P1:
epoch: int = 0          # raised by whoever tightens the policy; never reused for a looser one
```

A policy's epoch claims "at least as strict as every policy before epoch N". A preset carries
the epoch of its last tightening, and an application's own policy raises it on every withdrawal.

The **effective floor** is `SecurityFloor(epoch, withdrawn, grants)`. It is computed as follows:

- `epoch` is the maximum of the witnesses present (§5.2);
- `withdrawn` maps each operation (issue, read, verify, recovery) to the suite ids withdrawn from
  it, and is the union across witnesses;
- `grants` lists the unexpired recovery grants (§5.4).

The check runs at wiring (P1), in the startup step (P2) and on each refresh (§5.5):

1. If `policy.epoch < floor.epoch` and no unexpired grant admits `policy.epoch`, it raises
   `core.crypto.policy_below_floor`. This is a direct refusal, not a posture finding, so no
   `Exempt` can waive it. The message names both epochs and never a key.
2. Otherwise, the effective policy is the configured policy minus `withdrawn`, plus any suites a
   grant re-admits. If an operation is left with no permitted suite for a purpose, that operation
   fails closed with RFC 0100's `core.crypto.policy_denied`, and reads under other suites go on.

Withdrawal therefore never refuses startup. It narrows what a running release may do. The epoch
is what refuses rollback. Keeping the two apart lets an incident freeze issuance under one suite
without taking the fleet down.

**Grants and the declared witness.** The wiring check reads only W1, with no I/O, and sees no
grant. Without a floor root, no grant admits an epoch below W1. Under P2 a grant is record data
that a database writer could insert, so W1 is the bound such a writer cannot cross; recovering
below W1 takes a change to deployment configuration as well as a grant. With `floor_root`
configured (P3), a grant signed under the root may cross W1, so the W1 comparison moves from wiring
to the startup step, where grants are read.

### 5.2 Witnesses

**W1, declared (P1).** The value comes from `CryptoDepsModule(security_floor=N)`, set from
deployment settings, and is compared at wiring with no I/O (at the startup step when a floor root
is configured, §5.1). The docs require it to come from
configuration that an image rollback does not revert: an environment variable or a config object
versioned apart from the image tag. A deployment whose rollback also reverts that configuration
has no protection from W1 alone, and the docs say so. That is the reason for W2.

**W2, persisted (P2).** A record in a framework-owned document spec, proposed as
`security_floor_spec()` in `forze.application.contracts.crypto`:

```text
SecurityFloorRecord
  name         "security_epoch" | "keyset:<trust_domain>" | "migration:<scope>"   # id = UUIDv5 of the name
  epoch        int, >= 0
  withdrawn    {operation: [suite_id, ...]}                  # security_epoch only
  grants       [RecoveryGrant, ...]                          # security_epoch only (§5.4)
  raised_at, raised_by                                       # actor principal id, never a key or tenant
  reason       short text, bounded length
  signatures   [...]                                         # P3 only
  rev                                                        # the document port's revision
```

- The application binds the spec to a route like any other, on whatever document backend it
  runs. It is catalogued `SpecSource.FRAMEWORK`, so `forze schema sql --specs` prints the Postgres
  table and RFC 0091's startup check verifies it.
- The route is not tenant-aware: one floor per deployment (row 16). A tenant-scoped binding is
  refused at wiring, as `refuse_tenant_scoped_revocation_states` refuses one for revocation states
  ([`specs.py`](../src/forze/application/contracts/authn/specs.py) :192).
- `CryptoDepsModule(floor_record=True)`, or a `floor_file=` (below), makes the module a
  `LifecycleContributor`.
  - `lifecycle_steps` adds a `crypto.security_floor` startup step, with
    `covers={"security_floor"}`, that reads the record through `ctx.doc.query(spec)`, or the
    file when one is set, and runs the check of §5.1, grants included.
  - `startup_expectations` reports `WiringFinding(source="crypto", target="security_floor", …)`
    when no route binds the spec, so the posture refuses it unless it is exempted with a reason.
- **Absence is not zero.**
  - With a declared floor above 0, a missing record refuses: `core.crypto.floor_record_missing`.
  - With a declared floor of 0 and no record, the deployment has never raised a floor. The startup
    step lets it boot, logs a warning, and reports the floor as `uninitialized` in its evidence
    (§5.6) until an operator runs `forze crypto epoch init`. This state never refuses startup,
    under a production posture or not. The step learns it only from the read, after the posture
    has run, and `init` runs on an `OpsApp` runtime whose startup runs this same step.
  - `init` writes the `security_epoch` record at the declared floor's value (0 when none), with no
    withdrawals or grants, the actor and the reason, and refuses when a record exists. It comes
    before `security_floor` is set above 0, since that refuses while no record exists.

  Unlike `PrincipalEpochPort`, deleting the record never resets the floor while W1 is set.
- **Keyset epochs (RFC 0107 §5.6)** are records named `keyset:<trust_domain>`. Their
  `TrustRoot.min_epoch` becomes the maximum of the configured value and the record. The
  monotonic rules are the same. Grants and withdrawals do not apply to them: a compromised keyset
  recovers through a new root in configuration, as RFC 0107 requires. The keyset epoch is per
  trust domain and distinct from the security epoch, and it stays `min_epoch` in configuration
  until P2 lands.
- **RFC 0105's migration rollback floor is its own record, `migration:<scope>`.** This bullet
  settles where it lives (RFC 0105 row 17). The record holds the highest reader generation written
  in that scope, under the rules above: never lowered, `rev`-checked writes, absence not read as
  zero once set. It is not the security epoch, and row 4's operator-only rule does not bind it:
  RFC 0105's `crypto.reader_floor` startup step writes it automatically, before the first issue
  under a new reader generation, as `migration:deployment`. That is safe because RFC 0105 issues a generation only once the operator's
  `min_reader_generation` admits it, so the record never strands a build the operator has not
  already ruled out. Grants and withdrawals do not apply to it.

**W3, signed (P3).** The record carries detached signatures by a policy-root keyset, under RFC
0107's `SignaturePolicy`, over `signed_message("forze.security_floor/v1", record bytes)`, where
the record bytes are stored as signed and never re-serialized (RFC 0107 row 17).

- The root comes only from `CryptoDepsModule(floor_root=Keyset(...))`, which is deployment
  configuration. It is never taken from the record, from storage, or from anything carried inside
  an envelope. That is the package's "no self-authorizing policy shipped in ciphertext".
- With a root configured, an unsigned record, a record with an invalid signature, or a record
  whose signature does not meet the policy refuses: `core.crypto.floor_signature_invalid`.
- A signed record can also travel as a file (`floor_file=`), for fleets that share no database.
  It is verified the same way, by the same startup step, so the W1 comparison and the file's
  grants are read there.
- Replacing a compromised floor root is a change to deployment configuration, verified out of
  band, never a record write: the record cannot name its own root (shared model §6).
- What signing adds is authorship. A writer with database access alone can no longer raise,
  lower or grant. It cannot stop deletion or the replay of an older signed record. Both are
  bounded by the maximum over witnesses and by the per-process ratchet (§5.5), never by the
  signature.

### 5.3 Raising the floor

Raising `security_epoch` is explicit, and only an operator does it (`migration:` records are
RFC 0105's, §5.2):

```text
forze crypto epoch show  --app MODULE:ATTR
forze crypto epoch init  --app MODULE:ATTR --reason TEXT
forze crypto epoch raise --app MODULE:ATTR [--to N] --reason TEXT [--withdraw OPERATION:SUITE ...]
```

- **`--app`** names an `OpsApp` (RFC 0077). Its runtime factory reaches the bound document route,
  and its identity becomes `raised_by`. The commands live in RFC 0099's `forze crypto` group.
- **`raise` refuses:**
  - a target at or below the current floor (`core.crypto.floor_regression`);
  - a target above the epoch of the policy in the loaded composition
    (`core.crypto.floor_ahead_of_policy`). The operator runs the command with the release that
    is meant to stay, so a raise can never strand that release.
- **`--withdraw`** only adds suites. It may run with or without an epoch change: without `--to`,
  the epoch stays where it is and the two checks above do not apply, so a withdrawal never needs
  a raise. `raise` with neither `--to` nor `--withdraw` is refused. Removing a withdrawal is a
  grant (§5.4).
- **The write** is `update(…, rev=current_rev)`. Two concurrent raises cannot interleave; the
  loser re-reads and re-validates.
- **Audit.** When an `AuditPort` is bound, an `AuditEntry` with action
  `crypto.security_floor.raise` is recorded. Without one, the raise proceeds and logs a warning,
  because raising only ever tightens.
- **The declared witness.** The command prints the value to set in deployment configuration. It
  never writes configuration itself.
- **Nothing raises automatically.** No process raises the floor to its own policy epoch at boot.
  A canary that did so would make its own rollback impossible.

### 5.4 Recovery grants

The floor's `epoch` never decreases, and `withdrawn` never shrinks: no code path writes either
downward. Recovery admits exceptions beside the floor:

```text
RecoveryGrant
  admit_epoch   int | None                    # one lower policy epoch to admit, or none
  readmit       [(operation, suite_id), ...]  # withdrawn pairs to re-permit, or none
  expires_at    <= granted_at + max_grant (CryptoDepsModule(max_grant=…), 72 h by default)
  reason, granted_by (a verified principal), granted_at
  signatures    [...]                         # required when floor_root is configured (P3)
```

```text
forze crypto epoch grant --app MODULE:ATTR (--admit-epoch N | --readmit OP:SUITE ...) \
                         --expires 24h --reason TEXT [--signature-file PATH]
```

- **A grant is narrow.** It admits exactly one epoch, or exactly the listed pairs, and nothing
  else. An expired grant is ignored on read and pruned by the next write.
- **Expiry holds in a running process, with refresh on or off.** The process keeps the earliest
  `expires_at` among the grants it applied, and each crypto operation compares its clock to it,
  with no I/O. Past it, the operation first drops the expired grants and re-runs the §5.1 check on
  the held witnesses. An expired `admit_epoch` leaves the process below the floor (§5.5 step 6),
  and an expired `readmit` withdraws its pairs again, as a new withdrawal does (steps 2–5).
- **A grant needs a verified operator.** An `OpsApp` whose identity is a `StaticIdentity` is
  refused (`core.crypto.floor_grant_refused`); only a verified identity grants.
- **These are the command's checks, not the store's.** Under P2 a reader cannot tell a grant the
  command wrote from one a database writer inserted, which is why an unsigned grant never crosses
  W1 (§5.1). On read, a grant whose `granted_at` lies in the future, or whose span exceeds
  `max_grant`, is ignored.
- **A grant needs an audit sink.** Without a bound `AuditPort` the grant is refused. The audit
  entry (`crypto.security_floor.grant`) is recorded first, and a failed audit write refuses the
  grant.
- **Under P3, a grant needs the root.** With a root configured, a grant is valid only when the
  root's policy signs it, so a database writer cannot grant itself an exception.
- **A grant is never automatic.** Nothing in forze issues one, and a deployment that wants one
  runs the command.

### 5.5 Runtime: what a raise does to a running process

By default the floor is read at startup only. A raise takes effect when the fleet restarts, and
the runbook rolls it. With `CryptoDepsModule(floor_refresh=timedelta(...))`, a lifecycle-managed
loop on the existing `BackgroundLoopControl`
([`loop.py`](../src/forze/application/execution/background/loop.py)) re-reads the witnesses, and
inherits that primitive's interval guard. On an observed change, the process acts in this order:

1. **Ratchet.** The process holds the highest floor it has seen. A read lower than the held
   value is ignored and logged once, so a store rolled back under a running process does not
   lower that process's floor. The process also keeps a **floor revision**, a counter that starts
   at 0 and rises by one on every observed raise of the security epoch and every new withdrawal.
   A withdrawal that leaves the epoch unchanged therefore still changes the revision, and steps
   3 to 5 act on the revision, not the epoch.
2. **Keyrings.** Every observed raise of the security epoch, and every new withdrawal, calls
   `Keyring.revoke()` on every keyring. That is RFC 0102's fencing hook: it bumps the generation,
   so no cached key is used again, and in-flight work stops where it can. A raise is rare and
   incident-driven, so refilling the caches from the KMS is an acceptable cost for never reasoning
   about which cached key was safe.
3. **Verification caches.** RFC 0109's token verify cache keys on the floor revision
   (`floor_revision` there), so every entry misses on the next request, and the miss checks the
   verifier's suite against the effective policy. Nothing is called. RFC 0107 verifiers re-read
   their keyset floor on the same refresh.
4. **Pools.** The effective transport policy drops withdrawn transport suites.
   - **Routed pools.** This RFC adds the effective-policy digest to the routed fingerprint (RFC
     0111 row 15, RFC 0112 row 19), and every rise of the floor revision evicts every routed
     tenant. Each tenant's client is rebuilt on its next access under the new digest, and the old
     one drains through the existing eviction and `_dispose_client` path. Without the eviction, a
     client would be re-evaluated only at its next `evict_tenant` or `fingerprint_ttl`.
   - **Static clients** keep their policy for the life of the process. If a withdrawal touches a
     static client's leg, the process treats itself as below the floor (step 6).
5. **Realtime connections.** Each connection records the floor revision at admission.
   - The WebSocket route compares it at its existing expiry check, at most 30 s apart. A
     connection admitted under an earlier revision is closed with `WS_RECONNECT_CLOSE` (1012) and
     the reason "security floor changed - reauthenticate". The client reconnects and is verified
     under the current policy. A withdrawal closes every connection, not only those admitted
     under the withdrawn suite, for the reason step 2 gives.
   - Socket.IO adds the same comparison to `realtime_identity_expiry_lifecycle_step`. Where that
     opt-in step is not bound, a connection lasts at most one access-token lifetime, as RFC 0109
     §5.9 already bounds it, and the docs say so.
6. **Below the floor.** If the policy epoch is now below the floor and no grant admits it, every
   crypto operation refuses with `core.crypto.policy_below_floor`. The process reports itself not
   ready, so the orchestrator replaces it. It does not exit on its own: killing in-flight requests
   is worse than refusing new ones.

`keyset:` records affect only their trust domain's verifiers (step 3). They never trigger steps
2, 4 or 5. `migration:` records are read by RFC 0105's own checks, not by this refresh loop.

### 5.6 Posture and evidence

- **Two checks never mix.** The floor check refuses directly (§5.1), while `startup_expectations`
  flows through `ProductionPosture` like every other wiring finding. The `uninitialized` state is
  evidence, never a refusal (§5.2).
- **Evidence for RFC 0100.** The module exposes the current floor or `uninitialized`, its
  witnesses and whether refresh is on as RFC 0100 `CryptoEvidence`, so RFC 0099's inventory shows
  "floor 4, declared and persisted, refresh 60 s" without a key or tenant in sight.
- **Whether a strict preset requires a configured floor** is RFC 0100's to decide (row 14).

### 5.7 Error codes

| Code | Kind | When |
| --- | --- | --- |
| `core.crypto.policy_below_floor` | `configuration` | Policy epoch below the floor with no grant: at wiring, at startup, on refresh, and on each crypto operation afterwards |
| `core.crypto.floor_record_missing` | `configuration` | Declared floor above 0, route bound, no record |
| `core.crypto.floor_signature_invalid` | `configuration` | P3: a missing, invalid or under-policy signature on a record or grant |
| `core.crypto.floor_regression` | `precondition` | A raise to an epoch at or below the current floor |
| `core.crypto.floor_ahead_of_policy` | `precondition` | A raise above the loaded composition's policy epoch |
| `core.crypto.floor_grant_refused` | `authorization` | Unverified identity, no audit sink, expiry over the ceiling, or an unsigned grant under a root |

### 5.8 Honest limits

- **Old binaries.** A release before P1 never reads the floor, and nothing can refuse it.
- **Whoever controls every witness controls the floor.** With W1 and W2, an attacker must lower
  both the configuration and the record, but only for the epoch number. W1 is an integer, so
  withdrawals live in the record alone: under P2 a database writer can shrink `withdrawn` or
  insert an unsigned `readmit` grant, and can insert an unsigned grant that admits an epoch at or
  above W1, so a deployment that leaves W1 below the persisted epoch leaves that gap open (§9).
  W3 closes all three: with a root set, an unsigned record or grant is refused, and the attacker
  must hold the root or replay an older signed record. A process already running keeps its ratchet. A process that
  starts fresh against every rolled-back witness cannot tell, and the RFC does not claim
  otherwise.
- **Signatures prove authorship, never currency** (invariant 7). This design takes monotonicity
  from the maximum over witnesses and from the ratchet, never from a signature.
- **Fleet freshness is bounded by the refresh interval, or by a restart.** It is never instant.

### Alternatives considered

- **A dedicated `SecurityFloorPort` with its own store table per backend.** This mirrors
  `PrincipalEpochPort`. It is a new contract plane with an adapter, a conformance family and a
  mock store per backend, for one row. The document port already gives revision-checked writes
  on every backend, and RFC 0080 already prints framework tables. Rejected for P2; it stays the
  escape hatch if a backend's document port cannot hold the record.
- **The application version as the floor.** It would refuse every bug-fix rollback, including
  ones that change no crypto, and teach operators to bypass the check. The epoch moves only when
  policy tightens.
- **Raising the floor automatically when a release first boots.** It is simple, and it makes
  every canary irreversible. Rejected (row 4).
- **Lowering the floor as the recovery path.** One write would undo an incident's whole posture,
  and nothing would expire it. Grants are narrower, expire and leave the floor's history intact.
- **The floor as a posture finding, so `Exempt` covers recovery.** An `Exempt` is static
  configuration, unaudited, and never expires. It is the very thing a rollback carries with it.

## 6. Tests

Mapped to the F4 gate names of [RFC 0098](0098-cryptographic-resilience-program.md) §6.

- **DST/lifecycle: the rollback drill.** This is the package's "security policy recovery drill"
  (F-14) and the incident exercise "rollback to old binary".
  1. Boot a composition at policy epoch 3 with no declared floor, under a production posture: it
     boots with `uninitialized` evidence. `init` through its `OpsApp`, then raise the record to 3.
  2. Boot epoch 2: refused.
  3. Grant `--admit-epoch 2` for one hour: epoch 2 boots, and the audit entry exists with the
     actor.
  4. Advance the clock past expiry: epoch 2 is refused again. The process that booted under the
     grant, with refresh off, refuses its next crypto operation and reports not ready.
  5. Declare the floor at 3 and grant `--admit-epoch 2` again: epoch 2 is refused at wiring,
     since an unsigned grant never crosses W1. With a floor root (P3), a grant signed under it
     boots epoch 2 from the startup step.
  6. Delete the record with the declared floor at 3: refused, `floor_record_missing`.
- **DST/lifecycle: concurrency and the ratchet.**
  - Two raises race and exactly one wins, through `rev`.
  - A store rolled back under a running process leaves its held floor unchanged.
  - A raise during an in-flight encrypt with refresh on: `revoke()` runs before the next issue.
- **Downgrade.**
  - `raise --to` at or below current: `floor_regression`.
  - With floor and policy both at epoch 3, `raise --withdraw` with no `--to` writes the
    withdrawal and leaves the epoch at 3.
  - A grant from a `StaticIdentity`, or with no audit sink: refused.
  - An expired grant: ignored. So is a grant written straight to the store with a future
    `granted_at` or a span over `max_grant`.
  - A tenant-aware binding of the floor route: refused at wiring.
  - `--withdraw` then `read`: reads under other suites continue, and issue under the withdrawn
    suite fails closed.
  - An `Exempt` naming the floor changes nothing.
- **Tenant and purpose.** A `keyset:` record, or any other named value, never triggers a keyring
  revoke or a connection close, and a grant never touches one. Each named value refuses a lower
  write on its own.
- **Runtime propagation (P2), one test per §5.5 step:**
  - the token cache misses after a raise, and after a withdrawal at an unchanged epoch, and a
    token under a suite withdrawn from `verify` is then refused;
  - a routed client is rebuilt and the old one disposed;
  - a WebSocket connection admitted before a raise, or before a withdrawal at an unchanged epoch,
    receives 1012 within one check interval;
  - the Socket.IO sweep closes it when the step is bound;
  - a static-client withdrawal turns readiness off.
- **Backends.** The floor record round-trips through the mock document store and through
  Postgres, where `forze schema sql --specs` prints its table and RFC 0091's check covers it.
  Other document backends run the same conformance case.
- **Signed records (P3).** Unsigned, wrongly signed, signed under a different root, and signed
  but replayed at a lower epoch. The first three are refused. The replay is ignored, because the
  ratchet and W1 hold.

## 7. Docs

- `pages/docs/running-in-prod/security-floor.md`, a new page, covers:
  - what the epoch is, and the two-witness rule for W1 placement;
  - `init`, `raise` and `grant`;
  - what a raise does to a running process, with and without refresh, and the Socket.IO caveat;
  - the honest limits of §5.8, stated as plainly as here.
- `pages/docs/reference/crypto-cli.md` (RFC 0099) gains the `epoch` subcommands.
- `pages/docs/reference/errors.md` gains the six codes.
- `pages/docs/running-in-prod/upgrading-forze-tables.md` lists the floor table.
- The strict-mode runbook ([RFC 0098](0098-cryptographic-resilience-program.md) §5.8, step 6)
  links here.

## 8. Out of scope

- **A push channel for raises,** such as pub/sub or the hot-reload binder. Refresh polls. A push
  path is demand-gated on a fleet whose refresh interval is too slow.
- **Fleet-wide floors without a shared store,** beyond P3's floor file. Distribution is the
  release and distribution tooling's job.
- **Freshness of the application binary itself.** That belongs to the deployment's runtime images
  and release tooling.
- **Per-tenant floors.** One deployment, one security epoch. A per-tenant policy epoch is
  demand-gated, and no tenant-scoped crypto policy exists to need one.

## 9. Risks

- **Operators raise the epoch and forget W1.** The record then holds alone, and a database writer
  can grant down to W1. `raise` prints the value to set, and `doctor` (RFC 0099) reports a declared
  witness below the persisted one as a finding.
- **Withdrawals have no second witness before P3.** A database writer can undo a withdrawal
  under P2 (§5.8). A deployment that relies on withdrawals against that writer sets
  `floor_root` (P3); until then, `doctor` reports a withdrawal held by the record alone.
- **A raise bricks the fleet.** `floor_ahead_of_policy` refuses a target above the loaded
  release. An operator who loads the wrong release can still strand a fleet; the escape is a
  grant, which is why grants exist.
- **Refresh adds load.** One document read per interval per process. The interval has a floor
  from `BackgroundLoopControl`'s guard, and refresh is off by default.
- **The epoch read as a release version.** The docs say a bug-fix rollback with the same policy
  epoch is not refused, by design.

## 10. Unresolved questions

- **Whether strict presets require a configured floor** (row 14), and the default grant ceiling
  (row 15).

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | The security epoch is a monotonic integer in deployment state, independent of the application version. A policy below the floor refuses to start in every environment, and no `Exempt` waives it. Locked because RFCs 0107, 0109 and 0111 build on it being a hard floor. |
| 2 | `LOCKED` | Nothing lowers the floor: no code path writes a lower `epoch` or a smaller `withdrawn` set. Recovery is a grant beside the floor (row 7). Invariant 7 in RFC 0098 row 7. |
| 3 | `ASSUMED` | The effective floor is the maximum over the witnesses present: declared (P1), persisted (P2), signed (P3). Withdrawals are their union. |
| 4 | `LOCKED` | Only an explicit operator command raises the `security_epoch` floor. No process raises it at boot, so a canary never strands its own rollback. The rule binds `security_epoch` alone; `migration:` records are RFC 0105's to write (row 12). Locked because the runbook and the release plan assume rollback stays possible until the operator raises. |
| 5 | `ASSUMED` | The persisted witness is a record in a framework-owned document spec, on a route that is not tenant-aware, written with the document port's `rev` compare-and-set and printed by `forze schema sql --specs`. Forze never runs its DDL. A dedicated port and store table are the escape hatch. |
| 6 | `ASSUMED` | Absence is not zero. A declared floor above 0 with no record refuses. A declared floor of 0 with no record boots with a warning and `uninitialized` evidence until `init`, under a production posture too, so `init` can run on the same composition. |
| 7 | `ASSUMED` | A recovery grant admits one lower policy epoch, or listed operation/suite pairs, until an expiry under `max_grant`. A running process enforces that expiry at its next crypto operation, whether refresh is on or not. The command requires a verified identity and a bound audit sink, and audits before the grant takes effect. Those checks bind the command, not the store, so an unsigned grant never admits an epoch below the declared floor (W1), and a grant with a future `granted_at` or an over-long span is ignored. Under P3 a grant needs the root's signature and may then cross W1, checked at the startup step. |
| 8 | `ASSUMED` | Withdrawals restrict the effective policy and never refuse startup; the epoch alone refuses rollback. An incident can freeze issuance under a suite without taking the fleet down. |
| 9 | `ASSUMED` | `raise` refuses a target at or below the current floor, and one above the loaded composition's policy epoch. Without `--to` it only adds withdrawals and leaves the epoch as it is. It records an audit entry when an `AuditPort` is bound and logs a warning otherwise, because a raise only tightens. |
| 10 | `ASSUMED` | The floor is read at startup by a `CryptoDepsModule` lifecycle step that covers `security_floor`, and refreshed only when configured. Each process ratchets to the highest floor it has seen. |
| 11 | `ASSUMED` | On an observed raise, in order: ratchet; `Keyring.revoke()` on every keyring, RFC 0102's fencing hook, for every raise and every new withdrawal; token-cache entries miss by key; routed tenants are evicted and rebuild under the policy digest this RFC adds to the fingerprint; realtime connections admitted under an earlier floor revision close with 1012 at their next check. The floor revision is a per-process counter that rises on every observed raise and every new withdrawal, so a withdrawal at an unchanged epoch reaches caches, pools and connections too. A process below the floor refuses crypto operations and reports not ready, but does not exit. |
| 12 | `ASSUMED` | The floor spec holds named monotonic values, not only the security epoch. RFC 0107's keyset epochs live there as `keyset:<trust_domain>` records, per trust domain and distinct from the security epoch, and stay `min_epoch` in configuration until P2. RFC 0105's migration rollback floor is its own record, `migration:<scope>`, which RFC 0105's migration path may write automatically on the first issue under a new reader generation (§5.2); this settles RFC 0105 row 17. Grants, withdrawals and row 4's operator-only rule apply to `security_epoch` alone. |
| 13 | `ASSUMED` | Signed floor records (P3) are verified against a root that only deployment configuration supplies, never one taken from the record, from storage or from an envelope. Signing adds authorship, never freshness. |
| 14 | `OPEN` | Whether RFC 0100's strict presets require a configured floor with a persisted witness. Settled by RFC 0100, against how many deployments bind a document backend that can hold the record. **Settled for now by row 17.** |
| 15 | `OPEN` | The default grant ceiling, proposed at 72 hours. Settled by the first recovery drill run against a real deployment's restore time. |
| 16 | `ASSUMED` | The floor is deployment-wide. Per-tenant floors are demand-gated. |
| 17 | `ASSUMED` | **`pq-standard/1`, `pq-high/1` and `pq-diverse/1` require no security floor and no persisted witness.** RFC 0108's persisted record and the evidence a floor reports do not exist when they ship. A preset that requires a floor is a new constant with a new name (RFC 0100 row 18), proposed once RFC 0108 P2 ships the record and its evidence. Settles row 14 for now. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1252 (Unit 84). |
| 18 | `ASSUMED` | **The declared floor (W1) is compared when `CryptoDepsModule` is constructed.** A policy epoch below it raises `configuration` `core.crypto.policy_below_floor`, naming both epochs, and is never reported as a `WiringFinding`, so no posture or `Exempt` is consulted. Amends §5.2 W1's "at wiring". Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1400 (Unit 87). |
| 19 | `ASSUMED` | **With no `required_crypto`, the floor check reads policy epoch 0, so a floor above 0 refuses a deployment with no policy.** A floor of 0, the default, compares nothing. The check reads `required_crypto` only, `CryptoPolicyDepKey`'s one registrant (RFC 0100 row 42). Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1401 (Unit 87). |
| 20 | `ASSUMED` | **`security_floor` is an `int` of at least 0.** A `bool`, another type or a negative raises `configuration` `core.crypto.policy_declaration`, without echoing the value. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1402 (Unit 87). |

## 12. Phasing

- **P1, one PR, after RFC 0100 P1, which ships `CryptoPolicy.epoch`:**
  - `CryptoDepsModule(security_floor=N)` and the wiring check;
  - `policy_below_floor`;
  - unit tests for the check and the docs page's first section.
- **P2, after P1:**
  - `security_floor_spec()`, the startup step and `startup_expectations`;
  - `forze crypto epoch show|init|raise|grant`;
  - withdrawals and grants, with `max_grant`;
  - opt-in refresh with the runtime steps of §5.5. Step 2 needs RFC 0102's `revoke()`; until it
    lands, it calls `purge()`, which drops cached keys and fences nothing. Work that already holds
    a key, such as a stream being sealed or opened or a decrypt batch, finishes under the policy
    it started with ([`keyring.py`](../src/forze/application/integrations/crypto/keyring.py)
    :385-400). The docs state that window until `revoke()` replaces the call. Step 3 is free once
    RFC 0109 P3 lands.
  - the `keyset:` records for RFC 0107 and the `migration:` record kind for RFC 0105;
  - the rollback drill and propagation tests.
- **P3, demand-gated, after RFC 0107 P1:** signed records and grants, the floor root, the floor
  file, and moving the W1 check to the startup step when a root is configured. Built when a deployment needs authorship beyond its database's access control.
