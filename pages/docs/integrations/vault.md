---
title: Vault
icon: lucide/lock
summary: Resolve secrets from HashiCorp Vault (KV v2)
---

`forze[vault]` implements the secrets contract against HashiCorp Vault (KV v2).
It supplies a `SecretsPort` so the rest of Forze — especially the **routed,
per-tenant clients** — can resolve credentials by reference instead of holding
them in config.

Works with [OpenBao](https://openbao.org) too: the integration suite passes
unchanged against it (verified on OpenBao 2.6.1 — KV v2, Transit, key
provisioning, JWT signing, token renewal).

## Install

```bash
uv add 'forze[vault]'
```

Needs a Vault server with a KV v2 mount.

### Settings

`VaultSettings` is the mountable form of `VaultConfig`: address, token, mount points and
namespace as a pydantic model. The address must be `https://` unless it is a loopback one
— the token rides on every request and every response carries a secret, so `http://` to
anything but this machine puts both on the wire. `VaultConfig` holds the same rule, so a
client built without the settings model is held to it too. On a loopback address the
client stops honouring `HTTP_PROXY`, since `requests` would otherwise route even a
localhost request (and its token) through the proxy. Redirects are held to the same rule:
the client follows a redirect from an `https://` address only to another `https://`
address, and one from an `http://` address to `https://` or to a loopback `http://`
address. It refuses any other with `infrastructure`. See
[connection settings](index.md#connection-settings).

`verify=False` towards a remote host is for development: the config logs a warning when it
is built, and a [production posture](../running-in-prod/production-posture.md) refuses the
boot, named `vault_client`. Point `verify` at a CA bundle for a Vault behind a private CA.

## Wire it

Build a client with its config, register the deps module (which publishes a
`SecretsPort`), and wire the lifecycle step:

```python
from forze.application.execution import DepsRegistry, LifecyclePlan
from forze_vault import VaultClient, VaultConfig, VaultDepsModule, vault_lifecycle_step

vault = VaultClient(config=VaultConfig(url="https://vault.example.com", token="…"))

deps = DepsRegistry.from_modules(VaultDepsModule(client=vault))
lifecycle = LifecyclePlan.from_steps(vault_lifecycle_step())
```

## What it provides

| Contract | Implementation | Dep key |
|----------|---------------|---------|
| Secrets (`resolve_str`, `exists`) | `VaultKvSecrets` (KV v2) | `SecretsDepKey` |
| Versioned reads (`resolve_versioned`, `current_version`) | `VaultKvSecrets` (native KV v2 versions) | `SecretsDepKey` |
| Control-plane writes (`put`, rotator-facing) | `VaultKvSecrets` | `SecretsAdminDepKey` |
| Dynamic credentials (leases) | `VaultDynamicSecrets` (database engine) | `SecretsLeaseDepKey` (opt-in) |
| Raw client | `VaultClient` | `VaultClientDepKey` |
| Key management (envelope encryption) | `VaultTransitKeyManagement` (Transit) | `KeyManagementDepKey` |
| Per-tenant KEK provisioning | `VaultTransitTenantProvisioner` (Transit) | via `TenantProvisionerPort` |
| Token signing (RS256 / ES256 / EdDSA) | `VaultTransitSigner` (Transit) | via the identity authn signer |

## Notes

- **Transport floor.** The client is judged from `url` and `verify` before it connects; [Vault](../running-in-prod/transport-security.md#vault) lists what passes.
- **KV v2 only.** The mount is set once on `VaultConfig.mount_point`; a
  `SecretRef.path` is mount-relative.
- The client needs the lifecycle step — `VaultDepsModule` only registers an
  already-constructed client; it doesn't initialize it.
- This is what powers per-tenant secret routing (`secret_ref_for_tenant`) for the
  routed Postgres/Mongo/HTTP/… clients — see
  [Multi-tenancy](../identity-tenancy-enc/multi-tenancy.md).
- **Transit** is a separate mount from KV. `VaultTransitKeyManagement` is the KMS
  backend for [envelope encryption](../identity-tenancy-enc/encryption.md) (the KEK never
  leaves Vault), `VaultTransitTenantProvisioner` creates a tenant's Transit key
  on onboarding (its `key_type` takes the types `hvac` can create, and refuses any
  other when constructed), and `VaultTransitSigner` signs JWTs without the private key leaving
  Vault: `RS256` with an `rsa-2048` (or larger) key, `ES256` with `ecdsa-p256`, and
  `EdDSA` with `ed25519`, whose public key the JWKS serves as an `OKP` key.
- **Rotating a signing key in place** (`transit/keys/<k>/rotate`):
  `VaultTransitSigner` signs with the key version whose public key it holds, so
  what it issues always verifies against its own JWKS. By default it follows the
  latest version, re-read every `public_key_ttl_seconds`; once it moves on, tokens
  signed by the previous version stop verifying. To overlap, pin versions with
  distinct `kid`s: issue with `key_version=2, kid="k-2"` and keep a
  `key_version=1, kid="k-1"` signer in the access-token service's
  `additional_verifiers` until the old tokens expire. Signing reads the key's
  version first, so the signer's policy needs `read` on `transit/keys/<k>` as well
  as `update` on `transit/sign/<k>`.
- KV v2 assigns **native version tokens**, so the secrets lifecycle plane
  (watchers, hot reload, the rotator) works over Vault without content hashing —
  and `current_version` is served from KV metadata, never reading the payload.
  See [Credential rotation](../running-in-prod/credential-rotation.md).
- **Dynamic credentials** need the database secrets engine enabled
  (`VaultConfig.database_mount`, default `database`); register
  `VaultDynamicSecrets` via `VaultDepsModule(dynamic_secrets=…)` and pair it with
  the kit lease manager. Where you adopt leases for a backend, short TTLs *are*
  the rotation — skip the rotator there.
