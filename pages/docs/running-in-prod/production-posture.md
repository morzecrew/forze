---
title: Production posture
icon: lucide/shield-check
summary: Refuse to boot with development settings — declared once, checked at wiring and at startup
---

Every incident that starts with "it was running with the dev settings" is a check nobody ran. A
`ProductionPosture` is that check, declared once by the deployment: these settings must be set,
these must be HTTPS, these values are development-only. The runtime evaluates it before it
starts, and a violation refuses the boot — naming the **settings and the rules they break, never
their values**, because a boot failure ends up in logs, collectors and tickets.

**An unset environment is production.** You name the environments that are not — `dev`, `test`,
`staging` — and every other value, including none at all, gets every rule. The dangerous default
is the strict one. A blank or padded name in `non_production` is refused at construction, so an
empty environment cannot be declared non-production.

## Declaring a posture

The framework owns no settings class, so the posture carries yours and names fields by path:

```python
from pydantic import BaseModel, SecretStr

from forze.application.execution import (
    DEFAULT_RULES,
    DevValue,
    LoopbackHost,
    ProductionPosture,
    RequireHttps,
    RequireSet,
    build_runtime,
)


class Db(BaseModel):
    dsn: str | None = None
    password: SecretStr | None = None


class Settings(BaseModel):
    env: str | None = None
    db: Db = Db()
    public_base_url: str | None = None
    cors_allow_origins: list[str] = []


settings = Settings()

posture = ProductionPosture(
    settings=settings,
    environment="env",
    non_production={"dev", "test"},
    rules=(
        *DEFAULT_RULES,
        RequireSet(fields=("db.password",)),
        RequireHttps(fields=("public_base_url", "cors_allow_origins")),
        LoopbackHost(fields=("db.dsn", "public_base_url")),
        DevValue(pattern="*", fields=("cors_allow_origins",)),
    ),
)

runtime = build_runtime(posture=posture)
```

| Rule | Refuses | Reads |
|------|---------|-------|
| `RequireSet(fields=…)` | a field that is `None`, blank, an empty secret or an empty collection | the named paths |
| `RequireHttps(fields=…)` | a set value (or any element of a collection) that is not an `https` URL | the named paths |
| `LoopbackHost(fields=…)` | a URL, DSN or `host:port` pointing at `localhost` or a loopback address | the named paths |
| `DevValue(pattern=…, fields=…)` | a value containing the pattern — `"*"` for wildcard origins | the named paths, or **every** string field when `fields` is omitted |

A path naming a group — a nested model or a mapping — applies `RequireHttps`, `LoopbackHost` and
`DevValue` to every value under it. `RequireSet` asks only that the group itself holds something;
name the fields inside it that must be set.

`DEFAULT_RULES` is the one rule that needs no path: a `_dev_only` marker anywhere in the
settings, secrets included, refuses. Every other rule points at your own fields, because only you
know which one is the DSN. Extend the default rather than replacing it.

A path that names nothing in your settings is refused in **every** environment, development
included: a posture referring to a renamed field is a rule nobody enforces, and a laptop is where
that should surface. A path through an unset parent (`db.password` when `db` is `None`) reads as
unset.

## Where it is checked

- **`check_wiring(..., posture=posture)`** puts its refusals in the report's `findings`, beside
  unresolved operations. A finding makes `ok` false and `raise_if_failed` raise, so the CI gate
  that runs the wiring check catches a posture violation before a deployment does.
- **`build_runtime(posture=posture)`** evaluates it again when the runtime is built, and refuses
  it with `configuration` (code `production_posture_refused`). An application that never runs the
  wiring check still cannot boot with development settings in production.

## Integrations that escalate their own warnings

Some configs already know a hazard and warn about it, because they cannot know on their own
whether they are running on a laptop. An HTTP service that sends a credential or declared-sensitive
data over plaintext `http://` is one: its config warns when constructed. Under a production
posture the same condition refuses the boot, named `http_service:<name>`.

A tenant-routed service is the exception: it learns each tenant's URL from that tenant's secret
after the boot, so the posture never sees it, and its check stays a warning logged when the
tenant's client is first built.

The legitimate case — a service mesh terminating TLS in a sidecar, so the hop is plaintext and the
network is not — is an exemption the deployment writes down, with its reason:

```python
from forze.application.execution import Exempt

posture = ProductionPosture(
    settings=settings,
    environment="env",
    non_production={"dev", "test"},
    rules=(*DEFAULT_RULES, ...),
    exempt=(
        Exempt(target="http_service:billing", reason="the mesh terminates TLS in a sidecar"),
    ),
)
```

An exemption needs a non-blank reason, so it reads as a reviewed line. It matches a rule's
settings path as well as an integration's target; a path that does not resolve cannot be exempted.

A Vault client whose config sets `verify=False` towards a remote host is another: it accepts any
certificate, so its config warns when built, and under a production posture the boot is refused,
named `vault_client`.

An authn module whose [eligibility gate](../integrations/authn.md#principal-eligibility) is
`eligibility="allow_all"` is another: it checks nobody, so deactivating a principal does not
stop its authentication. It warns when constructed, and under a production posture every route it
wires refuses the boot, named `authn_eligibility:<route>`. A deployment that has no principal
registry to check yet writes that down:

```python
from forze.application.execution import Exempt

Exempt(target="authn_eligibility:main", reason="No authorization plane yet")
```

The finding is collected however the wiring is passed: from an `AuthnDepsModule` given to
`build_runtime` as a module, and from the gate it registers on each route, so wiring handed over
as built `Deps`, as the identity presets build it, is covered too.

A Google Cloud client constructed with `allow_insecure_emulator=True` is one as well: it reaches
an emulator on another host without TLS or credentials, so it warns at startup, and under a
production posture the boot is refused, named `gcp_kms_client` or `gcs_client`. The
tenant-routed GCS client reports the same name.

The crypto test doubles from `forze_mock`, and entropy that is not the system's, refuse the
boot too; [Crypto assurance](#crypto-assurance) lists them.

A Postgres document route that no startup step validates against its table is a finding too,
named `postgres_document:<route>`, whether `PostgresDepsModule` is given to the runtime as a
module or as the `Deps` it builds. Forze validates its own tables by default once it knows they
are its own: the identity and audit deps modules say so when the runtime is given them as
modules, and a spec registry says so when a contribution helper catalogues them. The `Deps` an
identity preset builds say nothing, so its tables are findings until a registry catalogues them.
Your routes need `PostgresLifecycleModule(documents=..., specs=...)`, as
[Schema checks at startup](../integrations/postgres.md#schema-checks-at-startup) describes.
Outside production the runtime logs each unchecked route once, as a warning, when it is built.
The finding depends on the lifecycle plan as well as the deps, so `check_wiring` reports it for a
context resolved from the runtime's `scope_deps`. A context built without a runtime, such as
`forze.testing.context_from_modules`, has no plan and carries none of these findings:

```python
from forze.application.execution import ExecutionContext, check_wiring

report = check_wiring(
    operations,
    lambda: ExecutionContext(deps=runtime.scope_deps.resolve()),
    posture=posture,
)
```

## Transport floor

Every outbound leg forze opens, such as a database pool, an HTTP client or a KMS client, is judged
where its client is created, before anything connects. The posture carries the floor the legs are
judged against:

```python
from forze.application.contracts.transport import TlsFloor, TransportPolicy

posture = ProductionPosture(
    settings=settings,
    environment="env",
    non_production={"dev", "test"},
    rules=(*DEFAULT_RULES, ...),
    transport=TransportPolicy(min_tls=TlsFloor.TLS1_2),
)
```

| Field | Default | Means |
|-------|---------|-------|
| `enforce` | `False` | Refuse a leg that breaks the floor, in production. |
| `min_tls` | `TlsFloor.TLS1_2` | The lowest TLS version a leg may negotiate: TLS 1.2 or 1.3. |
| `ca_file` | `None` | A CA bundle the legs verify against, where the driver takes one. |
| `local` | `()` | The plaintext legs to a sidecar on this machine, each a `LocalLeg`. |

**Report, then enforce.** By default a leg that breaks the floor is logged once per target and
rule, as `transport.leg.below_floor`, and nothing is refused. With `enforce=True`, the same leg in
production refuses with `configuration` (code `core.transport.refused`); its details name the
target and the rules, never a value. Outside production it still only logs. Boot a staging
deployment with the production settings, read what it logs, fix or exempt each target, then set
`enforce=True`.

| Rule | A leg breaks it when |
|------|----------------------|
| `plaintext transport` | it goes over the network without TLS |
| `local leg undeclared` | in production, it is plaintext over loopback or a Unix socket and no `LocalLeg` names it |
| `declared local leg does not match` | a `LocalLeg` names it on another channel |
| `certificate verification off` | it accepts a certificate chain it cannot verify |
| `hostname verification off` | it accepts a certificate for another host |
| `TLS floor below policy` | its driver may negotiate a version below `min_tls` |
| `transport security undetermined` | its TLS settings cannot be read, such as through a transport forze did not build |
| `transport not judged` | it is a tenant-routed client in a package this release does not judge yet |

**Targets and exemptions.** Each leg is judged under a target. A lifecycle step's leg is
`<package>:<step id>`, such as `forze_postgres:postgres_lifecycle`; a static HTTP service is
`http_service:<name>`, the same name the plaintext-credential check above uses. A client
initialized outside a step uses its class, such as `forze_redis:RedisClient`. An `Exempt` naming
the target stops the refusal; the finding is still logged.

```python
Exempt(target="forze_kms:awskms_lifecycle", reason="egress is pinned to the KMS VPC endpoint")
```

**Sidecars.** A plaintext hop to a sidecar on loopback or a Unix socket is a `LocalLeg`. It needs
two statements, so the reviewer of the deployment reads how the hop is kept local, not only that
it is:

```python
from forze.application.contracts.transport import LocalLeg

TransportPolicy(
    local=(
        LocalLeg(
            target="forze_postgres:postgres_lifecycle",
            channel="unix",
            reachable_by="the pod's containers",
            attested_by="PgBouncer image digest pinned in the pod spec; it verifies the database",
        ),
    ),
)
```

**A green guard covers the first hop only.** A pooler, an egress proxy or a mesh sidecar opens its
own leg upstream, and forze cannot see it. Name the upstream arrangement in the local leg's
`attested_by`; a remote proxy is judged as a normal leg to the proxy. The guard also reads each
leg's configuration, not the wire: a clean log means every leg is configured to encrypt and verify.

**Inbound requests.** The same floor decides whether `InboundTransportGuard` refuses a request
that did not arrive over TLS, under the target `forze_fastapi:InboundTransportGuard`; see
[FastAPI → Refuse requests that did not arrive over
TLS](../integrations/fastapi.md#refuse-requests-that-did-not-arrive-over-tls).

[Transport security](transport-security.md) lists what each driver's leg reads and how it passes.

## Crypto assurance

A crypto policy says what the deployment requires of its cryptography, purpose by purpose:
256-bit keys for stored values, key-encryption keys that never leave a remote service. Each
component reports **evidence** about itself: the suite it is configured with, where its keys
live, how it knows. When the deps registry freezes, at boot, every requirement is judged against
every component that matches it, and each pair yields one **finding**: `pass`, `fail`, `unknown`
or `not_applicable`. The policy is met only when every finding passes or does not apply. There is
no score, and `unknown` never counts as a pass.

```python
from forze.application.contracts.crypto import COMPATIBLE
from forze.application.execution import CryptoDepsModule

crypto = CryptoDepsModule(kms=kms, directory=directory, required_crypto=COMPATIBLE)
```

`required_crypto` defaults to `None`, which registers, judges and logs nothing; the
[refusals that need no policy](#refusals-that-need-no-policy) apply either way. It is
independent of `required_reach` and of each route's `required_encryption`; the
[three axes](../identity-tenancy-enc/encryption.md#coverage-reach-and-assurance) never stand in
for one another.

**Report or enforce.** A policy in `report` mode logs each finding that does not pass, once, when
the registry freezes, and refuses nothing. In `enforce` mode each `fail` and `unknown` finding is
also a posture finding, named `crypto:<requirement>:<component>`, or `crypto:<requirement>` when
no component reports that purpose at all:

```text
crypto:key_wrap:crypto.kms.local: fail: custody_below_minimum under crypto policy app/1
```

Each key backend names its own records, so an exemption for one names no other: `crypto.kms.aws`,
`crypto.kms.gcp`, `crypto.kms.yc`, `crypto.kms.vault`, `crypto.kms.local` (also
`LockableKeyManagement`) and `crypto.kms.mock`. A backend of your own that reports nothing is
named by its class, as in `crypto.kms.MyKms`.

`COMPATIBLE` is a report-mode preset that asks only what forze's own constructions already give.
What it logs is what cannot be seen or what disagrees: a key backend that reports nothing, a
purpose no component fully reports yet, a data-key size other than its suite's, a test double.
A preset is a bundle of requirements, not a ranking.

**The strict presets** enforce: `PQ_STANDARD`, `PQ_HIGH` and `PQ_DIVERSE`. Their names are not an
order: each asks for its own set of things, and none is a level above another. A shipped preset
never changes; a change is a new preset with a new name.

| Requirement | `PQ_STANDARD` | `PQ_HIGH` | `PQ_DIVERSE` |
|-------------|---------------|-----------|--------------|
| `aead_storage` | `key_256` | `key_256`, `header_authenticated` | as `PQ_HIGH` |
| `aead_storage.plaintext`, components named `plaintext:` | `plaintext_refused` | `plaintext_refused` | `plaintext_refused` |
| `deterministic` | `key_256`, `nonce_misuse_resistant` | the same | the same |
| `key_wrap` | custody at least `software` | custody at least `remote` | as `PQ_HIGH` |
| `kem` | `pq_kem` | `pq_kem`, custody at least `remote` | as `PQ_HIGH` |
| `signature` | `pq_signature` | `pq_signature`, `nist_category_5`, custody at least `remote`, `verified` evidence | as `PQ_HIGH` |
| `signature.root`, scope `signing_root` | — | — | `pq_signature`, `hash_based_signature`, custody at least `remote` |
| `transport.kex` | permits `x25519mlkem768`, negotiated or verified | permits `x25519mlkem768` and `secp384r1mlkem1024`, negotiated or verified | as `PQ_HIGH` |
| `mac` | `key_256`; parameters `active_pepper: named`, `shared_with: none`, `kid: set` | the same | the same |
| `bearer_secret` | `key_256` | the same | the same |
| `commitment` | `hash_384` | the same | the same |
| `password_hash` | `memory_hard` | the same | the same |

The `mac` parameters are facts a property cannot carry: the active pepper of a ring is named, a
secret serves one purpose only, and an HMAC token issuer names its key
([authn](../integrations/authn.md#crypto-evidence)). A record that reports one of them with
another value fails with `parameter_mismatch`; a record that does not report it, such as a MAC
with no pepper, is not judged on it. `CryptoRequirement(required_parameters=...)` asks for any
reported parameter the same way.

**Adopt one in report mode first.** `PQ_STANDARD.reporting()` is the same policy in `report`
mode, under the same name. It logs every finding that enforcing would refuse and refuses
nothing of its own. One refusal still lands when the runtime is built: a secret shared across
purposes, since only an enforcing policy under a production posture takes it over (see
[Refusals that need no policy](#refusals-that-need-no-policy)):

```python
from forze.application.contracts.crypto import PQ_STANDARD
from forze.application.execution import CryptoDepsModule

crypto = CryptoDepsModule(
    kms=kms,
    directory=directory,
    required_crypto=PQ_STANDARD.reporting(),  # PQ_STANDARD once the log is clean
)
```

Fix what it names, exempt what you accept with the reason, then pass `PQ_STANDARD` itself. The
path is `COMPATIBLE`, then `PQ_STANDARD.reporting()`, then `PQ_STANDARD`.

A purpose that no component reports reads `unknown` under a strict preset, and enforcing
refuses it as `crypto:<requirement>` until the component reports or an `Exempt` names the
target. In this release only `kem` reads `not_applicable` when nothing reports it, since no
forze component uses it. A deployment over a keyring and local keys sees seven such targets
under `PQ_STANDARD`: `bearer_secret`, `commitment`, `deterministic` (with no deterministic
root), `mac`, `password_hash`, `signature` and `transport.kex`. A component that reports a
purpose turns its target into one finding per record: `AuthnDepsModule` reports
`bearer_secret`, `mac` and `password_hash`, and `signature` for an asymmetric access-token
signer or a passkey route. `CryptoDepsModule` reports its decoders as
`plaintext:*`, which fails `aead_storage.plaintext` until it is given
`plaintext=PlaintextAcceptance(default="reject")`
([turning tolerance off](../identity-tenancy-enc/encryption.md#turning-tolerance-off)). A TLS
leg records the group it negotiated only once it connects, after the registry froze, so
`transport.kex` reads `unknown` at boot.

A policy of your own works the same way. Write the requirements you need into a `CryptoPolicy`
in `report` mode, fix or exempt what it finds, then set `mode="enforce"`:

```python
from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    KeyCustody,
)

policy = CryptoPolicy(
    name="app/1",
    mode="report",  # "enforce" once the log is clean
    requirements=(
        CryptoRequirement(
            id="key_wrap",
            purpose=CryptoPurpose.KEY_WRAP,
            minimum_custody=KeyCustody.REMOTE,
        ),
    ),
)
```

A green assessment means the declared requirements are met by the reported evidence, and no
more. A component that cannot describe itself, such as a key backend of your own, reads
`unknown` under every requirement it matches; exempting its target, with the reason, is how a
deployment accepts that. The frozen registry keeps the whole assessment, every record and every
finding, as `crypto_assessment`; without a policy it holds the records and no findings.
`forze crypto inventory` prints it as JSON, with the sealed surfaces of your spec registry
([Crypto CLI](../reference/crypto-cli.md)).

Key backends, keyrings and the deterministic cipher report however they are wired, as
`CryptoDepsModule` or as the `Deps` it builds. A keyring reports its two records, an
`EnvelopeCipher` its one, `crypto.envelope/fzev1`, and an `ArchiveSealer` registered in `Deps`
its one, `crypto.archive/fzec1`; each passes on its key backend's, so a backend held only inside
one of them is judged too. Only what the registry keeps reports: a keyring another registration
replaced is not judged, and nor is a sealer passed straight to an export or import.

`AuthnDepsModule` reports its token lengths, peppers, access-token signers, passkey algorithms
and password costs, under `bearer_secret`, `mac`, `signature` and `password_hash`, however it
is wired ([authn](../integrations/authn.md#crypto-evidence)). An OIDC verifier reports the
algorithms it accepts ([OIDC](../integrations/oidc.md#notes)). A policy whose `suites` do not
permit an access-token signer's suite refuses the freeze with `core.crypto.policy_denied`, in
either mode.
Other components use those purposes and report nothing yet, so a requirement on one still reads
`unknown` wherever no record matches it.

### Refusals that need no policy

These are raised whenever the registry freezes, with or without `required_crypto`, and refused
under a production posture like any other finding:

| Target | Raised when |
|--------|-------------|
| `crypto:synthetic:<component>` | A test double reports the component: `MockKeyManagement` as `crypto:synthetic:crypto.kms.mock`, `MockDeterministicFieldCipher` as `crypto:synthetic:crypto.deterministic`. Found however they are wired: through `MockDepsModule`, `CryptoDepsModule(kms=...)` or built `Deps`. |
| `crypto:entropy.secret` | The source of durable secrets at freeze is not the system CSPRNG, as inside `bind_secret_entropy(...)`. |
| `crypto:entropy.replayable` | The replayable entropy source at freeze is a `SeededEntropySource`. |
| `crypto:review_required:<suite>` | The policy or any evidence names a suite this release does not yet consider reviewed for production. No `Exempt` lifts it. |
| `crypto:shared_secret:<component>` | A secret is shared across purposes and no enforcing policy under a production posture judges it for `shared_with: none`; the runtime build raises `configuration` (`core.crypto.shared_secret_reused`) naming the components, never a value. An `Exempt` does not lift it ([authn](../integrations/authn.md#crypto-evidence)). |

A real key backend registered beside `MockDepsModule` replaces the mock one, and the finding
goes with it; the mock deterministic cipher goes when `CryptoDepsModule(deterministic_root=...)`
is set beside the mock module. A demo deployment that holds no real data exempts both targets. A
secret entropy source of your own, such as a hardware generator, boots in production only
through an `Exempt`. The entropy checks read the context at freeze, so they catch a binding
left in place at boot, not one made later.

An `Exempt` naming a `crypto:review_required:` target has no effect, and the posture logs a
warning saying so. No suite in this release awaits review.

### Evidence observed while running

Some evidence exists only once traffic flows, such as the group a TLS connection negotiated.
With a policy, `CryptoDepsModule` registers an in-memory ledger for it under
`CryptoEvidenceDepKey`. A component records what it observed, and the record stops counting
`evidence_ttl` after it was observed (15 minutes by default) unless the component observes
again. Where an operation needs the property, `ensure_evidence(policy, ledger, component=...,
purpose=..., scope=...)` judges the current record. In `enforce` mode it raises `unavailable`
(`core.crypto.evidence_unknown`) for a record that is absent, expired or unknown, and
`validation` (`core.crypto.policy_denied`) for one that fails; only that operation is refused,
and readiness is untouched. Each component that does not pass is logged once. No forze component
records into the ledger yet.

!!! warning "Adopting a posture can refuse a deployment that boots today"

    That is the point, and it is still a break. Run `check_wiring` with the posture in CI first,
    against the production settings, and fix what it names before the runtime starts refusing.

!!! note "What a green posture means"

    That the declared rules passed — not that the deployment is safe. The posture is a checklist
    you write; the shipped rule is a starting point, and it grades nothing it was not told about.
