---
title: KMS backends
icon: lucide/key-round
summary: Hold the key-encryption key in AWS, Google Cloud, or Yandex Cloud KMS — or self-hosted, in process
---

`forze[kms-aws]`, `forze[kms-gcp]`, and `forze[kms-yc]` each supply a
`KeyManagementPort` backed by a managed key service, so the key-encryption key
never leaves the KMS — reach for one when you want
[envelope encryption](../identity-tenancy-enc/encryption.md) without running Vault.
For deployments with no cloud at all, `forze_kms.local` supplies the same port
over operator-provided master keys, with no extra to install — see
[Self-hosted keys](#self-hosted-keys-no-cloud).

## Install

=== "AWS"

    ```bash
    uv add 'forze[kms-aws]'
    ```

=== "Google Cloud"

    ```bash
    uv add 'forze[kms-gcp]'
    ```

=== "Yandex Cloud"

    ```bash
    uv add 'forze[kms-yc]'
    ```

## Settings

Each cloud KMS ships its own: `AwsKmsSettings` (region, optional endpoint override,
optional static credentials, refusing a half-set pair), `GcpKmsSettings` (endpoint
override, emulator opt-in and timeout — credentials are ambient) and `YcKmsSettings`
(an IAM *or* OAuth token, never both). See
[connection settings](index.md#connection-settings).

## Wire it

Build the client and register its deps module — that publishes the client so the
lifecycle step can open it. `CryptoDepsModule` composes the keyring over the
adapter and registers `KeyManagementDepKey` itself:

=== "AWS"

    ```python
    from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
    from forze.application.execution import CryptoDepsModule, DepsRegistry, LifecyclePlan
    from forze_kms.aws import (
        AwsKmsClient,
        AwsKmsDepsModule,
        AwsKmsKeyManagement,
        awskms_lifecycle_step,
    )

    kms = AwsKmsClient()

    deps = DepsRegistry.from_modules(
        AwsKmsDepsModule(client=kms),
        CryptoDepsModule(
            kms=AwsKmsKeyManagement(client=kms),
            directory=StaticKeyDirectory(KeyRef(key_id="alias/app-kek")),
        ),
    )
    lifecycle = LifecyclePlan.from_steps(awskms_lifecycle_step(region_name="eu-central-1"))
    ```

=== "Google Cloud"

    ```python
    from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
    from forze.application.execution import CryptoDepsModule, DepsRegistry, LifecyclePlan
    from forze_kms.gcp import (
        GcpKmsClient,
        GcpKmsDepsModule,
        GcpKmsKeyManagement,
        gcpkms_lifecycle_step,
    )

    kms = GcpKmsClient()
    key = "projects/acme/locations/europe-west1/keyRings/app/cryptoKeys/app-kek"

    deps = DepsRegistry.from_modules(
        GcpKmsDepsModule(client=kms),
        CryptoDepsModule(
            kms=GcpKmsKeyManagement(client=kms),
            directory=StaticKeyDirectory(KeyRef(key_id=key)),
        ),
    )
    lifecycle = LifecyclePlan.from_steps(gcpkms_lifecycle_step())
    ```

=== "Yandex Cloud"

    ```python
    from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
    from forze.application.execution import CryptoDepsModule, DepsRegistry, LifecyclePlan
    from forze_kms.yc import (
        YcKmsClient,
        YcKmsDepsModule,
        YcKmsKeyManagement,
        yckms_lifecycle_step,
    )

    kms = YcKmsClient()

    deps = DepsRegistry.from_modules(
        YcKmsDepsModule(client=kms),
        CryptoDepsModule(
            kms=YcKmsKeyManagement(client=kms),
            directory=StaticKeyDirectory(KeyRef(key_id="abjq…")),
        ),
    )
    lifecycle = LifecyclePlan.from_steps(yckms_lifecycle_step())
    ```

Leave `key_management` unset on the KMS deps module: `CryptoDepsModule` already
registers the port, and registering it twice is a conflicting dependency.

## Per-tenant keys

Give each tenant its own KEK, and create it when the tenant is onboarded. A
provisioner resolves through the **same** directory the keyring encrypts through,
so the provisioned key and the encrypt-path key can never drift:

=== "AWS"

    ```python
    from forze.application.contracts.crypto import TenantTemplateKeyDirectory
    from forze_kms.aws import AwsKmsTenantProvisioner

    # KMS mints the CMK id, so a tenant's key is addressed by a caller-chosen alias.
    directory = TenantTemplateKeyDirectory(
        template="alias/tenant-{tenant_id}",
        default_key_id="alias/shared-kek",
    )
    provisioner = AwsKmsTenantProvisioner(client=kms, directory=directory)
    ```

=== "Google Cloud"

    ```python
    from forze.application.contracts.crypto import TenantTemplateKeyDirectory
    from forze_kms.gcp import GcpKmsTenantProvisioner

    ring = "projects/acme/locations/europe-west1/keyRings/app"
    directory = TenantTemplateKeyDirectory(
        template=f"{ring}/cryptoKeys/tenant-{{tenant_id}}",
        default_key_id=f"{ring}/cryptoKeys/shared-kek",
    )
    # The key ring is shared and long-lived; only the CryptoKey is per-tenant.
    provisioner = GcpKmsTenantProvisioner(client=kms, directory=directory)
    ```

=== "Yandex Cloud"

    ```python
    from forze_kms.yc import YcKmsKeyDirectory, YcKmsTenantProvisioner

    # Yandex Cloud mints the key id, so a template cannot address a tenant's key —
    # this directory looks it up by the name the provisioner creates.
    directory = YcKmsKeyDirectory(client=kms, folder_id="b1g…", template="tenant-{tenant_id}")
    provisioner = YcKmsTenantProvisioner(client=kms, directory=directory)
    ```

Pass the provisioner to `TenancyDepsModule(tenant_provisioner=…)` — alongside a
schema or bucket provisioner via `CompositeTenantProvisioner` — so onboarding a
tenant readies every backend at once. Provisioning is idempotent, so a retried
onboarding is safe.

## Self-hosted keys (no cloud)

`LocalKeyManagement` implements the same port entirely in process: it wraps data
keys under raw 32-byte master keys you supply, with AES-256-GCM. It needs no
extra — the `cryptography` library is already a core dependency — and no client,
deps module, or lifecycle step:

```python
from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.execution import CryptoDepsModule
from forze_kms.local import LocalKeyManagement

CryptoDepsModule(
    kms=LocalKeyManagement({"k1": load_master_key()}),  # key id → raw 32 bytes
    directory=StaticKeyDirectory(KeyRef(key_id="k1")),
)
```

**Know the trust model.** The master keys live in process memory and in your
configuration — there is no HSM, no non-exportability, no backend audit log.
Compromise of the host or the config is compromise of the keys. That is the
honest boundary of a self-hosted deployment; if you need keys that never leave a
service, use one of the cloud backends or Vault above. How the raw bytes get to
the process (env var, file mount, secret manager) is your application's choice,
same as `deterministic_root`.

**No wrap-count rotation cadence.** AES-GCM with random nonces is only safe for
about 2^32 encryptions under one key, and DEKs are minted per stream, TTL, and
tenant — so a busy fleet could plausibly approach that ceiling under one
long-lived master key. Each wrap therefore seals under a one-shot HKDF subkey
(a fresh random salt stored in the envelope), so the ceiling never accrues
against the master key: rotate on policy and on suspicion of compromise, not on
volume. Envelopes sealed by earlier builds remain readable.

**Replacing a key** uses the standard
[previous-key overlap](../identity-tenancy-enc/encryption.md#replacing-a-key),
with one extra rule: the outgoing key stays **in the map** until the sweep is
done — the directory widens what reads accept; the map is what can unwrap:

```python
CryptoDepsModule(
    kms=LocalKeyManagement({"k2": new_key, "k1": old_key}),  # old key still unwraps
    directory=StaticKeyDirectory(
        KeyRef(key_id="k2"),                                 # new writes seal here
        previous_key_ref=KeyRef(key_id="k1"),                # old reads still accepted
    ),
)
```

Run the [re-encryption sweeps](../identity-tenancy-enc/encryption.md#re-encrypting-stored-data)
(or let natural rewrites drain the old key), then drop `k1` from both places in
the same deploy. Dropping it from the map too early fails closed with an error
telling you to put it back.

**Fleets work — same keys, every replica.** "Local" means the wrap is computed
in process, not that the deployment is single-node: any replica holding the same
key map can open any envelope, so a fleet just injects the same secret into
every process (a mounted Secret, env injection — however you already ship
`deterministic_root`). Two rules follow. *Rotate in two phases*: first roll out
the new key to every replica's **map** (directory unchanged), then flip
`key_ref` in a second rollout — otherwise a mid-rollout replica that already
seals under the new key writes envelopes its not-yet-updated peers cannot open.
And *every config holder is a key holder* — there is no central place that
audits or revokes access.

Drift between replicas is fail-closed but worth catching early: each instance
logs its key ids and a one-way `fingerprint` of the key map at construction —
compare that value across the fleet (grep startup logs, or attach it to your
own metrics) and any divergence is a ten-second diagnosis. In particular,
fleet-wide `core.crypto.aead_auth_failed` right after a deploy usually means
two replicas hold *different bytes under the same key id* — differing
fingerprints confirm it; envelopes sealed by the odd node out are fine once its
config is corrected. If you need keys that never leave one service, that
property is exactly what requires a networked unwrap: use
[Vault Transit](vault.md) (or OpenBao, which the suite is verified against) or
a cloud backend above.

Moving to a cloud backend later changes wiring only — envelopes and call sites
are identical across backends — but envelopes wrapped under a local master key
still have to be re-encrypted under the new backend's key: an overlap window
plus a sweep, the same procedure as replacing any key.

### Keys sealed under a passphrase

On one machine — a laptop, a small VM — an env var or a mounted file leaves the
master key on the same disk as the data it protects, so a copied disk, a VM
snapshot or a backup holds both. `PassphraseKeyFile` seals the master keys under
an operator passphrase instead, and `LockableKeyManagement` lets the app boot
without them and take the passphrase through its own UI or API:

```python
from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.execution import CryptoDepsModule
from forze_kms.local import LockableKeyManagement, PassphraseKeyFile

key_file = PassphraseKeyFile("/var/lib/app/master.key")
key_file.create(passphrase)  # once, at setup: a random key under id "k1"

kms = LockableKeyManagement()  # boots locked
CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))
```

While it is locked, every encrypted read and write fails with
`core.crypto.locked` (kind `unavailable`), which `forze_fastapi` renders as 503
with that code — the cue for a frontend to show its unlock screen. Unlock and
lock it from routes of your own:

```python
from forze.base.primitives import run_cpu

async def unlock(passphrase: str) -> None:
    kms.unlock(await run_cpu(key_file.unlock, passphrase))

async def lock() -> None:
    kms.lock()
```

**Unlocking is slow on purpose, so rate-limit it.** The key is derived with
Argon2id, which costs about 0.4 s and 256 MiB per attempt at the default
parameters (`iterations=3, lanes=4, memory_kib=262144`; measured on an Intel
i7-11700KF desktop — expect somewhat more on a laptop). That is why the call goes
through `run_cpu`: on the event loop it would stall every request. The cost makes
each guess expensive. A wrong passphrase and a damaged or edited file give the
same answer, `core.crypto.unlock_failed` (`authentication`, 401) — except an edit
that lowers the KDF parameters, which is refused before any key is derived
(below).

Count the failures with the [authn limit per source](authn.md#limits-per-source):
with `AuthnDepsModule(source_limit=...)` wired, run the unlock inside the limiter it
registers, so each client address gets `threshold` wrong passphrases a window, shared
with its failed logins, and further attempts are refused `source_limited` (429)
before any key is derived:

```python
from forze.application.contracts.authn import SourceLimitDepKey
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import run_cpu

async def unlock(ctx: ExecutionContext, passphrase: str) -> None:
    limiter = ctx.deps.provide(SourceLimitDepKey)(ctx)

    async with limiter.attempt(ctx.inv_ctx.get_client_address()) as attempt:
        try:
            keys = await run_cpu(key_file.unlock, passphrase)
        except CoreException as error:
            if error.kind is ExceptionKind.AUTHENTICATION:
                attempt.fail()
            raise

    kms.unlock(keys)
```

**Report locked as not ready.** `LockableKeyManagement` answers `health()` like
any client, so naming its key in the
[readiness probe](../running-in-prod/shutdown-and-fleets.md#readiness) keeps
traffic away until someone unlocks it:

```python
from forze.application.contracts.crypto import KeyManagementDepKey
from forze_fastapi.routes import attach_readiness_route

attach_readiness_route(router, runtime, probes={"kms": KeyManagementDepKey})
# locked → 503 {"status": "degraded",
#               "checks": {"kms": {"ok": false, "detail": "locked"}}}
```

There is no idle auto-lock; call `kms.lock()` from a timer of your own if you
want one.

**Locking again** drops the master keys, overwrites the buffers that held them,
and purges every keyring built over the adapter of its cached data keys
(`Keyring.purge`, wired through `LockableKeyManagementPort`), so the next read
or write that needs a key fails at once instead of using a cached one. An
operation already in flight — a stream being sealed or opened — finishes with the
key it holds. A `warm` or `ensure_unwrapped` whose keys the purge takes runs once
more, and raises `core.crypto.cache_purged` (kind `unavailable`) if that run leaves
them uncached too. To have a lock stop that work too, register the emergency path
yourself with `kms.on_lock(keyring.revoke)`: a stream, ranged read or decrypt
snapshot in flight then raises `core.crypto.key_revoked` (kind `unavailable`) at
its next chunk or open. Either way the keyring acts on this process only, and drops its
keys rather than erasing them from memory. A document cache with an in-process L1
holds decoded documents, not keys, and serves them until they expire.

**Rotating and re-sealing** never touch the envelopes. `change_passphrase(old,
new)` re-wraps only the master keys. `add_key(passphrase, "k2")` and
`remove_key(passphrase, "k1")` run the
[replacement overlap above](#self-hosted-keys-no-cloud): add the new key, unlock,
point the directory at `k2` with `k1` as the previous key, sweep, then remove
`k1`. Each rewrite draws a fresh salt and uses the instance's parameters, so it
also upgrades an older file to them.

**The file** is a small versioned header — format, KDF and its parameters, salt,
nonce — and the AES-256-GCM ciphertext of the key map, with the header as
associated data, so an edited byte fails to unlock. Unlock refuses parameters
below Argon2id's second recommended set (`t=3`, `p=4`, 64 MiB) with
`core.crypto.key_file_kdf_out_of_bounds`, so a file edited to make guessing
cheaper never derives a key. Writes are atomic and leave the
file `0600`; a file that another user owns, or that is group- or world-writable,
is refused (`core.crypto.key_file_unsafe`), as is overwriting an existing one.

**Know what it protects.** The disk, snapshots at rest and backups — given a
strong passphrase. A stolen file is an offline guessing target that the KDF
only slows down: a weak passphrase still falls. It does not protect the memory
of the running process: once unlocked, the master keys and data keys sit in
memory, where a memory dump, a debugger, a core dump, swap or a hibernation
image can reach them. Python cannot reliably erase secrets either — `bytes` are
immutable and copies linger until the allocator reuses them, so `lock()`
overwriting what it holds is best effort. Where that matters, lock by restarting
the process. And it seals only the master keys: a `deterministic_root` for
searchable fields is a separate secret that you still load at boot, and that
keeps working while the KMS is locked.

### Signing keys

`forze_kms.local` also holds private signing keys, in a file of their own: `PrivateKeyFile`
uses this format's version 2, with the same floor and checks, and seeds ML-DSA and Ed25519
keys under a version label. `LocalSigner` signs with one of them, and its `lock()` plugs into
`kms.on_lock`. [Digital signatures](../identity-tenancy-enc/signing.md#the-local-key-file) covers
both.

## What it provides

| Contract | Implementation | Dep key |
|----------|---------------|---------|
| Key management (envelope encryption) | `AwsKmsKeyManagement` · `GcpKmsKeyManagement` · `YcKmsKeyManagement` · `LocalKeyManagement` · `LockableKeyManagement` | `KeyManagementDepKey` (registered by `CryptoDepsModule`) |
| Passphrase-sealed master keys (self-hosted) | `PassphraseKeyFile` | — (returns the key map for `LockableKeyManagement.unlock`) |
| Passphrase-sealed signing keys (self-hosted) | `PrivateKeyFile` · `LocalSigner` | — (signers are passed to `sign_payload`) |
| Per-tenant KEK provisioning | `AwsKmsTenantProvisioner` · `GcpKmsTenantProvisioner` · `YcKmsTenantProvisioner` | via `TenantProvisionerPort` |
| Key directory (Yandex Cloud only) | `YcKmsKeyDirectory` | passed to `CryptoDepsModule(directory=…)` |
| Raw client | `AwsKmsClient` · `GcpKmsClient` · `YcKmsClient` | `AwsKmsClientDepKey` · `GcpKmsClientDepKey` · `YcKmsClientDepKey` |

What each backend reports as [crypto evidence](../running-in-prod/production-posture.md#crypto-assurance),
read from its configuration alone, with no call to the provider. Every record is at level
`configured`, and none claims `hardware` custody.

| Backend | Custody | Suite | Data-key size |
|---------|---------|-------|---------------|
| AWS, Google Cloud, Yandex Cloud KMS | `remote` | none: the KEK's algorithm is the provider's | `dek_bytes` |
| Vault Transit | `remote` | none | not reported; Transit fixes it |
| `LocalKeyManagement`, `LockableKeyManagement` | `software` | `kms/local-v2` | 32 bytes |
| `LocalSigner` (signing, not key wrap) | `software` | its `fzsig1/` suite | not applicable |
| `MockKeyManagement` | `none`, reported as a test double | none | not reported |

`PQ_STANDARD` asks for `software` custody at least, and `PQ_HIGH` and `PQ_DIVERSE` for
`remote`, so a local backend fails their `key_wrap` requirement
([strict presets](../running-in-prod/production-posture.md#crypto-assurance)).

A backend of your own reports nothing, so the keyring holding it reports it as present and
unobservable, which reads `unknown` under every requirement it matches. A backend whose report
holds no `key_wrap` record is reported present the same way, beside what it does report. The keyring's records
carry the data-key size the backend reports, so a size other than the AEAD's 32 bytes fails a
requirement on stored values. A component of your own that holds a backend reports the
backend's records, or its presence record, by returning `key_backend_evidence(kms)` from its own
`crypto_evidence()`.

What a `KeyRef.key_id` names, per provider:

| Provider | Extra | `key_id` | Credentials when unset |
|----------|-------|----------|------------------------|
| AWS | `forze[kms-aws]` | a CMK id, ARN, or `alias/<name>` | the botocore chain (env, profile, instance role) |
| Google Cloud | `forze[kms-gcp]` | a CryptoKey resource name (`projects/…/cryptoKeys/…`) | application-default credentials |
| Yandex Cloud | `forze[kms-yc]` | a symmetric key id | the instance metadata service |
| Self-hosted | none needed | an operator-chosen name keying the master-key map | — (keys are supplied directly) |

## Notes

- **Transport floor.** Each client is judged before it connects, under `forze_kms:<step id>`; [KMS](../running-in-prod/transport-security.md#kms) lists what passes.
- **The data key crosses this leg.** Every generate and unwrap carries a plaintext data key over
  TLS, so the leg's key exchange is part of what protects stored values. Its
  [key-exchange status](../running-in-prod/transport-security.md#post-quantum-key-exchange)
  is `unknown` today on every backend: AWS through aiobotocore, which takes no context from
  forze; Google Cloud and Yandex Cloud through gRPC's own TLS stack; Vault Transit through hvac,
  which takes no context from forze either. `LocalKeyManagement` has no network leg.
- **Credentials are implicit by default** — each lifecycle step falls back to its
  platform's ambient chain (the table above). Pass them explicitly when you must:
  `access_key_id` / `secret_access_key` on `awskms_lifecycle_step`, `credentials`
  on `gcpkms_lifecycle_step`, and `iam_token` / `oauth_token` /
  `service_account_key` on `yckms_lifecycle_step`.
- **An AWS KMS `https` endpoint is verified.** Its certificate must name the endpoint's
  host and chain to botocore's CA bundle, or to the file `AWS_CA_BUNDLE` names,
  directly and through an `HTTPS_PROXY` alike.
- **A Google Cloud `endpoint` keeps TLS and credentials.** Only a loopback or
  `unix:` endpoint is treated as a plaintext emulator. For an emulator on another
  host, such as a compose service, construct
  `GcpKmsClient(allow_insecure_emulator=True)` (the flag is also on
  `GcpKmsSettings`); startup then logs a warning, and a
  [production posture](../running-in-prod/production-posture.md) refuses it unless
  it exempts `gcp_kms_client`.
- **Rotation is transparent.** A wrapped data key is decryptable by the KMS without
  being told which version sealed it, so rotating the KEK never orphans data: new
  writes wrap under the new version while old ciphertext still decrypts. Nothing to
  migrate, no re-encrypt sweep — see [Searchable fields and rotation](../identity-tenancy-enc/encryption.md#searchable-fields-and-rotation)
  for the one case that *does* need a re-index. Pointing a tenant at a
  *different* `key_id` is a migration, not a rotation — it needs a previous-key
  read overlap and a re-encrypt sweep; see
  [Replacing a key](../identity-tenancy-enc/encryption.md#replacing-a-key).
  The self-hosted backend has no key versions at all: rotating it *is* replacing
  the key ([above](#self-hosted-keys-no-cloud)).
- **Data-key length** is `dek_bytes` on the adapter — 32 bytes (AES-256) by
  default, the only length the shipped ciphers seal under. 16 (AES-128) suits only
  an AEAD built for 128-bit keys; values already sealed under a 16-byte key still
  decrypt.
- **Teardown is opt-in and never immediate.** `deprovision` does nothing unless you
  set `allow_deletion=True` — destroying a KEK makes every value wrapped under it
  unrecoverable. Even then the platform protects you: AWS drops the alias and
  *schedules* the CMK for deletion after `pending_window_days` (7–30, so you can
  cancel); Google Cloud cannot delete a CryptoKey at all, so the provisioner
  destroys its versions and the empty key resource remains; Yandex Cloud deletes
  the key outright.
- **Google Cloud KMS has no data-key API.** The adapter mints the data key itself
  from the framework's CSPRNG entropy seam and wraps it with `Encrypt`; AWS and
  Yandex Cloud use their native `GenerateDataKey`. The envelope is identical
  either way.
- **The Yandex Cloud SDK is blocking.** Calls are driven off the event loop, so a
  KMS round-trip never stalls the runtime.
- Each client needs its lifecycle step — the deps module only registers an
  already-constructed client; it doesn't open it.
