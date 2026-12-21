---
title: Security floor
icon: lucide/shield-alert
summary: Refuse a rollback to a crypto policy older than the one the deployment has moved past, and withdraw a suite without a release
---

A crypto policy is code, so it ships inside the image. Roll back to an older image and you roll
back its policy too, which can quietly re-enable a suite an incident withdrew. The security floor
stops that: the deployment declares the lowest policy epoch it may run, and a process whose policy
is older refuses to start.

## The epoch and the floor

Every [crypto policy](production-posture.md#crypto-assurance) carries an `epoch`, an integer you
write in code. Raise it each time you tighten the policy, by withdrawing a suite or raising a
requirement, and never reuse a number for a looser one. An epoch claims "at least as strict as
every policy before it".

Once the tightened release runs everywhere, raise the deployment's floor to that epoch:

```python
from forze.application.contracts.crypto import CryptoPolicy
from forze.application.execution import CryptoDepsModule

policy = CryptoPolicy(name="app/2", epoch=4, requirements=(...))

crypto = CryptoDepsModule(
    kms=kms,
    directory=directory,
    required_crypto=policy,
    security_floor=settings.security_floor,  # 4, from the environment
)
```

Building the module compares the two. A policy epoch below the floor raises `configuration`
(`core.crypto.policy_below_floor`), and the message names both epochs and nothing else. No policy
counts as epoch `0`, so a floor above `0` also refuses a deployment that sets no
`required_crypto`. The check runs once, with no I/O, before any production posture is read: it
refuses in every environment, and no `Exempt` lifts it. A floor of `0`, the default, refuses
nothing.

!!! warning "Set the floor where a rollback cannot reach it"

    The floor protects you only if rolling back the image leaves it in place. Read it from an
    environment variable or a configuration object versioned apart from the image tag. If your
    rollback also reverts that configuration, the declared floor does not protect you.

The epoch tracks the crypto policy, not the application version. Rolling back a bug fix that
keeps the same policy epoch is not refused, by design. A release older than the first one to
declare a floor never reads it, so it cannot be refused either.

## Persist the floor

The declared floor lives in configuration, which a rollback of that configuration lowers with
it. A second witness lives in the store: a `security_epoch` record that only rises. The process
runs at the higher of the two, so lowering either one alone moves nothing. Turn it on with
`floor_record=True`, and bind the record's spec on a route that is not tenant-aware:

```python
from forze.application.contracts.crypto import security_floor_contributions
from forze.application.execution import CryptoDepsModule, build_runtime

crypto = CryptoDepsModule(
    kms=kms,
    directory=directory,
    required_crypto=policy,
    security_floor=settings.security_floor,
    floor_record=True,
)

runtime = build_runtime(
    [postgres, crypto],
    specs=registry.merge(security_floor_contributions()),
)
```

`security_floor_contributions()` catalogues the spec as the framework's, so `forze schema sql
--specs` prints its table and the startup table check covers it. Bind it under the name
`security_floor` on an `rw_documents` route, as you bind any other framework document.

Unlike forze's identity and audit specs, no deps module names this one, so the floor step reads it
only from `build_runtime(specs=...)` and does not run without it there. Catalogued there, it counts
as framework-owned, so a `PostgresLifecycleModule(documents=, specs=)` registry may leave it out.
Left out of both, the boot refuses the floor route with `postgres_schema_spec_uncatalogued`.

A startup step then reads the record, after every client the lifecycle starts:

- **No record, no declared floor.** The process boots and logs that the persisted floor is
  `uninitialized`. `forze crypto epoch show` reports the same.
- **No record under a declared floor above `0`.** Refused: `configuration`
  (`core.crypto.floor_record_missing`). Deleting the record does not lower the floor.
- **A policy below the record.** Refused: `configuration` (`core.crypto.policy_below_floor`),
  unless a live recovery grant admits that epoch.
- **A tenant-aware route.** Refused: `configuration` (`tenant_global_required`). The floor is
  deployment-wide, and a startup step runs with no tenant bound.

With `floor_record=True` and no catalogued spec, nothing reads the record. The production
posture reports that as a finding on the target `security_floor`; an `Exempt` naming it accepts
the missing step. An `Exempt` never lifts `policy_below_floor` or `floor_record_missing`.

## Raise the floor

Initialize the record once, then raise it as each tightened release reaches every process. Each
command runs through an `OpsApp` whose runtime is `SERVERLESS`-profiled, so its startup reads the
floor as any process of the deployment does:

```bash
forze crypto epoch init  --app myapp.ops:app --reason "first floor"
forze crypto epoch raise --app myapp.ops:app --to 4 --reason "policy 4 everywhere"
forze crypto epoch show  --app myapp.ops:app
```

`init` writes the record at the declared floor, which must be `0`: above `0`, startup refuses a
missing record before `init` can write one. A deployment that already declares a floor runs
`init` and its first `raise --to` from an `OpsApp` declaring `0`, then turns `floor_record` on
for its processes. `raise --to` refuses a target at or below the current floor
(`core.crypto.floor_regression`) and one above the running policy's epoch
(`core.crypto.floor_ahead_of_policy`): a floor above the policy would refuse the process that
wrote it. When an audit sink is bound, the raise is audited
(`crypto.security_floor.raise`) before it is written. Each command prints the record as JSON,
and names the value to set as `security_floor` on stderr. Set it, so the declared witness keeps
up with the persisted one.

Every write is checked against the record's revision. Of two operators who raise at once,
exactly one wins, and the other's command fails with `revision_mismatch`: read the floor again
and decide.

## Withdraw a suite

A withdrawal takes one suite out of one operation, without waiting for a release:

```bash
forze crypto epoch raise --app myapp.ops:app \
    --withdraw issue:fzev1/aes-256-gcm --withdraw issue:fzec1/aes-256-gcm \
    --reason "rotate to ChaCha20-Poly1305"
```

`--withdraw` takes `OPERATION:SUITE`, the operation one of `issue`, `read`, `verify` or
`recovery`, and the suite catalogued. With no `--to`, the epoch stays where it is. The keyring and
the deterministic cipher ask the floor before each operation: sealing under a suite withdrawn
from `issue`, or opening under one withdrawn from `read`, fails closed with `validation`
(`core.crypto.policy_denied`). A withdrawal from `issue` alone leaves stored values readable. A
withdrawal is never removed: a later write that drops it is ignored by every process that has
seen it.

A withdrawal the record's own store needs is refused. A SQLite store seals each row, and its own
key, with the keyring: the record there is written under the keyring's sealing suite, and read
under the suites its row and the store's key were sealed under. Withdrawn, that suite would leave
the record unreadable or unwritable, so no grant could undo it, and `raise` refuses it with
`precondition` (`core.crypto.floor_store_dependency`). Rotate the keyring onto another suite
first; the next raise seals the record under it. The store's key stays sealed under the suite
the store was created with, so `read` of that suite stays refused there. A store that does not
seal the record, such as Postgres or Mongo, refuses nothing.

## Recover with a grant

A grant is the one way to run below the floor: an exception beside it that expires, never a
lower floor. It admits one lower policy epoch, or re-admits withdrawn pairs:

```bash
forze crypto epoch grant --app myapp.ops:app --admit-epoch 3 --expires 24h \
    --reason "restore while the fix ships"
forze crypto epoch grant --app myapp.ops:app --readmit read:fzev1/aes-256-gcm --expires 2h \
    --reason "drain the old values"
```

A grant needs:

- **A verified identity.** The `OpsApp` authenticates with `ApiKeyIdentity`. A `StaticIdentity`
  is refused.
- **A bound audit sink.** The entry (`crypto.security_floor.grant`) is written first. If it
  fails, so does the grant.
- **An expiry within `max_grant`.** 72 hours by default; set `CryptoDepsModule(max_grant=...)`.

Each refusal is `authorization` (`core.crypto.floor_grant_refused`), exit `5`. A grant never
admits an epoch below the declared floor, which `CryptoDepsModule` checks before any record is
read. A grant written with a future `granted_at` or a span over `max_grant` is ignored, however
it reached the store.

A running process enforces each grant's expiry at its next crypto operation, with no I/O. Past
it, the process is below the floor again: every operation refuses with
`core.crypto.policy_below_floor`, and a readiness check on the floor reports it not ready. The
keyring is revoked as on a raise, so in-flight streams stop at their next frame, and a realtime
connection admitted before the grant ended is closed at its next check, as after a raise (below).

When the record lives in a SQLite store sealed by the keyring, a process that is already below
the floor cannot read the record on refresh: the store seals each row, and its own key, with the
keyring, so decrypting the record is itself a gated operation and refuses with
`core.crypto.policy_below_floor`. A grant written later does not reach that process live. Cold
restart is the supported recovery: the restarted process reads the record at startup, before it
holds the floor, and boots under the grant when the grant is still live and the declared floor
permits that policy.

## What a raise does to a running process

Without refresh, a process holds the floor it read at startup until it restarts. Turn refresh on
to have it read the record again:

```python
crypto = CryptoDepsModule(..., floor_record=True, floor_refresh=timedelta(seconds=60))
```

The refresh loop needs a long-running runtime: a `SERVERLESS` one refuses it. On each read:

- **The floor only rises.** A lower epoch, a missing record or a shorter withdrawal list is
  ignored and logged once, so a store restored from an old backup does not lower a running
  process's floor. The next `raise` or `grant` that process runs writes the floor it holds, the
  higher epoch and every withdrawal it has seen, back to the store, and judges `--to` against it.
  A withdrawal the record's own store needs is left out of that write and stays enforced by the
  process alone.
- **Every raise and every new withdrawal revokes the keyring.** No cached data key is used again,
  and in-flight streams stop at their next frame. Each one also moves the floor's revision.
- **Realtime connections are verified again.** A WebSocket connection admitted under an earlier
  revision is closed with `1012` and the reason `security floor changed - reauthenticate`
  within 30 seconds, and the client reconnects. Socket.IO ends it at the next sweep of
  `realtime_identity_expiry_lifecycle_step`. Without that step bound, a Socket.IO connection
  lasts until its credential expires.
- **A policy left below the floor refuses every operation.** The process does not exit, since
  that would kill in-flight requests. Report it not ready, and the orchestrator replaces it:

```python
from forze.application.contracts.crypto import SecurityFloorDepKey
from forze_fastapi.routes import attach_readiness_route

attach_readiness_route(router, runtime, probes={"security_floor": SecurityFloorDepKey})
```

## What the floor does not cover

- **Transport clients.** A withdrawal does not rebuild an outbound client. TLS settings come
  from the transport policy, and a client keeps them until it is rebuilt.
- **Token verification caches.** A raise does not empty them. A token stays valid until it
  expires or its own revocation.
- **A store writer.** The record is not signed. Whoever can write the store can raise the floor,
  withdraw a suite or write a grant; the declared floor is the witness the store cannot lower.

Library code that needs its own monotonic value, such as a keyset's epoch or a migration's floor,
uses `raise_named_floor` and `read_named_floor` with `keyset_floor_name` or
`migration_floor_name`. Those records sit in the same table. They refuse a lower write, and
never revoke a keyring or close a connection.

Every code the floor raises is listed under [Crypto codes](../reference/errors.md#crypto-codes),
and every command under [Crypto CLI](../reference/crypto-cli.md#forze-crypto-epoch).
