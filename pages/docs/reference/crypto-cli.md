---
title: Crypto CLI
icon: lucide/terminal
summary: The forze crypto inventory and epoch commands, their JSON output field by field, and their exit codes
---

The background is [Crypto assurance](../running-in-prod/production-posture.md#crypto-assurance);
this page is the contract a script or an auditor relies on.

## Commands

```text
forze crypto inventory --deps MODULE:ATTR [--specs MODULE:ATTR] [--retention FILE] --json
```

`--deps` names the application's `DepsRegistry` or `FrozenDepsRegistry`, or a callable taking no
arguments that returns either. A `DepsRegistry` is frozen first, as the runtime freezes it, and
the inventory reads what that freeze kept: the crypto evidence and posture findings its modules
and providers reported, and the findings of the policy registered under `CryptoPolicyDepKey`.
What registered providers report reads the same whether the application is wired as modules or as
the `Deps` they build, and every forze component reports its crypto evidence that way. A deps
module of your own that reports for itself is read only when it is passed as a module, since
built `Deps` carry no module. A `FrozenDepsRegistry` built by hand carries no assessment and is
refused.

`--specs` names the application's `SpecRegistry` or `FrozenSpecRegistry`, or a callable taking no
arguments that returns either. It adds a record for each sealed field set of each catalogued
spec, and one for each spec whose whole payload its backend may seal.

`--retention` names a JSON file mapping a surface the inventory lists to a retention, merged into
every record of that surface.

`--json` is required: JSON is the only format.

The command opens no connection and makes no network call. It reports and never judges: a
failing finding is data in the output, not the exit code.

## What the inventory covers

- **One composition.** It describes the composition you point it at, not every deployment of the
  application. Run it against each one you need to describe.
- **What reports evidence.** A component that reports nothing appears only if a component holding
  it reports for it, such as a keyring passing on its key backend's records.
- **`unknown` means no evidence**, never a pass. A record that cannot back a pass says why in
  `limitations`.
- **Route names are your text.** A static route or spec name is printed as you wrote it. The
  inventory resolves no tenant, so no tenant id forze holds reaches the output, but it cannot
  tell a tenant id you wrote into a route name. A composition that names static routes after
  tenants renames them before it exports, or does not export.
- **No secret.** No field holds a secret, a key id, ciphertext or a tenant id forze holds. As a
  second line, a value to print that carries an envelope marker (`FZEv`, `FZEc`, `__fz_enc__`, or
  the base64 prefix of a sealed value) refuses the whole export.

## Output

```json
{
  "format": "forze.crypto.inventory/v1",
  "forze_version": "0.29.0",
  "policy": {"name": "compatible/1", "mode": "report"},
  "plaintext": {"default": "tolerate"},
  "records": [
    {
      "surface": "document:notes",
      "purpose": "aead_storage",
      "suite": "fzev1/aes-256-gcm",
      "provider_namespace": "AesGcmAead",
      "key_count": "unknown",
      "evidence": "configured",
      "limitations": [],
      "synthetic": false,
      "leakage": ["length"],
      "observed_suites": null,
      "evidence_expires_at": null,
      "fields": ["secret"],
      "record_bound": true,
      "findings": [{"requirement": "aead_storage", "status": "pass", "reason": "satisfied"}],
      "retention": "7y"
    }
  ],
  "findings": [{"requirement": "deterministic", "status": "unknown", "reason": "no_reporter"}],
  "exceptions": [],
  "posture_findings": []
}
```

| Field | What it holds |
|---|---|
| `format` | `forze.crypto.inventory/v1`. A change to the shape is a new version |
| `forze_version` | The installed forze version |
| `policy` | The assessed policy's `name` and `mode`, or `null` when none is registered |
| `plaintext` | The registered plaintext declaration's `default` mode, `tolerate` or `reject`: the mode of every source except one a `legacy_plaintext` entry under `exceptions` names, which tolerates until its `expires_at`. `null` when no declaration is registered |
| `records` | One per component that reports evidence, and with `--specs` one per sealed field set and whole payload of each spec; sorted by `surface`, `purpose`, `fields` and then the whole record, so registration order never changes the output; identical records are listed once |
| `findings` | Findings no record matched: a requirement whose purpose nothing reports |
| `exceptions` | Each requirement's legacy allowance, as `kind` (`legacy_suites`), `target` (the requirement id) and `expires_at`; its suites and owner stay in your declaration. Then each legacy-plaintext allowance in force, as `kind` (`legacy_plaintext`), `target` (the source) and `expires_at`; a lapsed one is not in force, and is listed under `posture_findings` instead |
| `posture_findings` | Each crypto posture finding the freeze raised, as `target` and `exemptable`: what a production posture refuses unless an `Exempt` names it |

### A record

| Field | What it holds |
|---|---|
| `surface` | A component's name, such as `crypto.kms.vault`, `crypto.keyring/fzev1` or `authn.api_key:partner`, or a spec's label, such as `document:notes`; a graph's kinds are `graph:<module>/node/<kind>` and `graph:<module>/edge/<kind>` |
| `purpose` | The crypto purpose, such as `aead_storage`, `deterministic`, `key_wrap` or `bearer_secret` |
| `suite` | The negotiated suite, else the configured one, else `unknown` |
| `provider_namespace` | What implements it: a key backend's namespace, such as `aws-kms` or `forze_kms.local`, or the class, such as `AesGcmAead`; `unknown` with no evidence. Never a key id, ARN or alias |
| `key_count` | `unknown`: no evidence counts key versions yet |
| `evidence` | How the component knows: `configured`, `supported`, `negotiated` or `verified`; `unknown` with no evidence |
| `limitations` | Why the record cannot back a pass: `not_enforced`, `not_verified`, `unobservable`; `null` with no evidence |
| `synthetic` | `true` when a test double reported it, which satisfies nothing; `null` with no evidence |
| `leakage` | What the suite reveals by construction, such as `equality` and `length`; `unknown` without a catalogued suite |
| `observed_suites` | Suites seen in use, with counts only, or `null` when the component reports none |
| `evidence_expires_at` | When the evidence stops counting, in UTC, or `null` for the life of the process |
| `fields` | A spec record's sealed fields; `null` on a component record and on a whole-payload record |
| `record_bound` | Whether the sealed fields bind the record's id (`binds_record_id`); `null` where `fields` is |
| `findings` | The policy's findings on this record: `requirement`, `status` (`pass`, `fail`, `unknown`, `not_applicable`) and `reason`. A finding is data, never an error code |
| `retention` | The retention `--retention` gives the surface, or `null` |

A spec record reports through the component that seals it: `encrypted` fields through the
keyring's whole-value record, `crypto.keyring/fzev1`, and `searchable` fields through the
deterministic cipher's, `crypto.deterministic`. It copies that record's suite, evidence and
findings only when the registry serves the spec: a provider of one of its plane's ports is
registered under the spec's name, or for every name. Otherwise, or when nothing reports, it
reads `unknown`. A worker that shares the application's spec registry but wires no document
backend shows its documents as `unknown`, not as sealed.

A spec on the `document`, `counter`, `storage`, `outbox`, `queue`, `stream`, `pubsub` or
`idempotency` plane also gets a whole-payload record: `aead_storage` with `fields` set to `null`.
Whether its backend seals the whole payload is that backend's configuration or default (SQLite
seals every document and counter row), which nothing reports, so the record reads `unknown`.

A finding names a component, not a record, so each record of one component and purpose carries
every finding on that pair.

## Retention file

```json
{"document:notes": "7y", "crypto.kms.vault": "indefinite"}
```

A key is a `surface` the inventory lists. A value is a duration, one to four digits with no
leading zero followed by `d`, `w`, `m` or `y`, or `"indefinite"`. Forze does not model retention;
it checks the file and merges it.

A key the inventory does not list, a value of any other form, or a file that cannot be read, is
not JSON or is not an object refuses the export with exit `2`. The error names an entry by its
position in the file, and never echoes a key or a value.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Printed |
| `1` | Internal error |
| `2` | Usage error: `--json` missing, or the `--retention` file refused |
| `78` | Configuration: `--deps` or `--specs` does not load or name a registry, the registry does not freeze or carries no crypto assessment, or a value to print looks like ciphertext |

A `--deps` or `--specs` target that fails to import, build or freeze, or exits while it does,
is reported by its error's type alone, since its message, exit status or traceback can echo a
secret from the configuration.

## forze crypto epoch

```text
forze crypto epoch show  --app MODULE:ATTR
forze crypto epoch init  --app MODULE:ATTR --reason TEXT
forze crypto epoch raise --app MODULE:ATTR [--to EPOCH] [--withdraw OPERATION:SUITE]... --reason TEXT
forze crypto epoch grant --app MODULE:ATTR (--admit-epoch EPOCH | --readmit OPERATION:SUITE...) --expires DURATION --reason TEXT
```

The background is [Security floor](../running-in-prod/security-floor.md). `--app` names an
`OpsApp`, as `forze ops` does (default: `$FORZE_OPS_APP`). Its runtime must be
`SERVERLESS`-profiled, and its composition must set `CryptoDepsModule(floor_record=True)` and
catalogue `security_floor_contributions()`. Each command starts that runtime, whose startup reads
the floor, and runs as the app's identity, with no tenant bound. An `ApiKeyIdentity` reads its
key from its environment variable.

| Command | What it does |
|---|---|
| `show` | Prints the floor the process holds once startup read it: `status` (`uninitialized` or `persisted`), `floor`, `declared`, `persisted`, `policy_epoch`, `withdrawn`, the live `grants`, `max_grant_seconds` and `refresh_seconds` |
| `init` | Writes the `security_epoch` record at the declared floor |
| `raise` | Raises the epoch to `--to`, adds each `--withdraw` pair, or both; prunes expired grants |
| `grant` | Adds a grant admitting one lower epoch, or re-admitting withdrawn pairs, until `--expires` from now: a number and `s`, `m`, `h` or `d` |

`--reason` is 1 to 200 characters, stored with the write. `init`, `raise` and `grant` print the
record as JSON: `name`, `epoch`, `withdrawn` (`{operation: [suite, ...]}`), `grants`, `raised_at`,
`raised_by` (a principal id, or `null`), `reason` and `rev`. `init` and `raise` add `declare`,
the floor to set as `CryptoDepsModule(security_floor=...)`, which stderr repeats. `grant` leaves
it out: declared, that floor would refuse the epoch an `--admit-epoch` grant admits, while a
`--readmit` grant admits no epoch to declare. Anything the app prints or
logs while it loads and runs goes to stderr, so stdout carries the JSON document alone.

### Exit codes

| Code | Meaning |
|---|---|
| `0` | Done |
| `1` | Internal error |
| `2` | Usage error, such as a malformed `--expires` |
| `4` | Refused: `floor_regression`, `floor_ahead_of_policy`, `floor_store_dependency`, `floor_record_exists`, `floor_input_invalid`, or `revision_mismatch` when another write won |
| `5` | `floor_grant_refused`: an unverified identity, no audit sink, or an expiry over `max_grant`; or no API key |
| `78` | Configuration: the app does not load or its runtime is not `SERVERLESS`, its startup refuses (`policy_below_floor`, `floor_record_missing`, `tenant_global_required`), `raise` or `grant` finds no record (`floor_record_missing`), or its composition reads no persisted floor (`cli_no_security_floor`) |

An error prints one line on stderr: forze's own summary and its code, or for any other error its
kind and code in place of the summary, since a message could echo a value from the configuration.
An exception that is not forze's prints `Internal error:` and its type name.
