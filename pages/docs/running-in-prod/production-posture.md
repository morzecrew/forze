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
is the strict one.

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
production posture the boot is refused, named `gcp_kms_client`, `gcs_client`, `bigquery_client`
or `firestore_client`. The tenant-routed GCS, BigQuery and Firestore clients report the same
names.

`MockKeyManagement`, the test key backend from `forze_mock`, protects nothing, so under a
production posture it refuses the boot, named `key_management:mock`. It is found however it is
wired: through `MockDepsModule`, through `CryptoDepsModule(kms=...)`, or as built `Deps`. A real
key backend registered beside `MockDepsModule` replaces the mock one, and the finding goes with
it. A demo deployment that holds no real data can write that down with
`Exempt(target="key_management:mock", reason=...)`.

`MockDepsModule` also registers `MockDeterministicFieldCipher`, which serves equality-searchable
encrypted fields under a root published in the source. Under a production posture it refuses
the boot too, named `deterministic_cipher:mock`, wherever it is wired. A real key backend does
not replace it: set `CryptoDepsModule(deterministic_root=...)` beside the mock module, and the
finding goes with it. A demo deployment exempts both targets.

A Postgres document route that no startup step validates against its table is a finding too,
named `postgres_document:<route>`. With a spec registry, forze validates its own tables by
default; your routes need `PostgresLifecycleModule(documents=..., specs=...)`, as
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

!!! warning "Adopting a posture can refuse a deployment that boots today"

    That is the point, and it is still a break. Run `check_wiring` with the posture in CI first,
    against the production settings, and fix what it names before the runtime starts refusing.

!!! note "What a green posture means"

    That the declared rules passed — not that the deployment is safe. The posture is a checklist
    you write; the shipped rule is a starting point, and it grades nothing it was not told about.
