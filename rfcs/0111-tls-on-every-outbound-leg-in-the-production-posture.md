# RFC 0111 — TLS on every outbound leg in the production posture

- **Status:** 🚧 In progress — P1 shipped (#1120): the core value objects, report mode, and the
  HTTP, database and KMS adapters. P2 shipped (#1146): brokers, storage, the Socket.IO backplane
  and SageMaker. Later phases follow by driver group. Making enforcement the default is a release
  decision (row 8).
- **Scope:** A classical transport floor for every network leg forze opens, judged per driver and
  refused in production unless the deployment exempts it. No post-quantum work: RFC 0112 adds that
  on top.
  - **Core:** one shared value object for the policy, `TransportPolicy`. Beside it, the facts one
    leg reports, `TransportLeg`, and the guard that judges a leg, `TransportGuard`. All three live
    in a new `forze.application.contracts.transport`, and all names are proposals.
  - **Per driver:** each sibling package gets a small capability adapter. It reads the leg's
    effective settings: the scheme, the query flags in a DSN or URL, the typed flags and the
    environment variables the driver itself reads. It also fills in what the policy asks for and
    the driver lacks.
  - **When the guard runs:** where each client or pool is created. For a static client that is
    lifecycle startup, and for a routed tenant it is the moment the tenant's client is built. It
    never runs per request, and no socket opens before it.
  - **Inbound:** an ASGI guard for FastAPI, Socket.IO and MCP. The app declares where TLS ends. The
    guard derives the scheme only from the ASGI scope or from a trusted hop, sends HSTS only when
    TLS ends in the app, and caps the size of credential headers.

  The contract changes are additive: one field on `ProductionPosture`, and one new error code. Not
  covered: post-quantum key exchange and its evidence (RFC 0112), client certificates, revocation
  checking, a policy that changes at runtime, and the dev-only packages.
- **Related:**
  - **The posture this builds on:**
    [`posture.py`](../src/forze/application/execution/posture.py) (`WiringFinding` :47,
    `PostureAware` :72, `LifecycleContributor` :87, `RequireHttps` :174 and its check :367–375,
    `Exempt` :228, `ProductionPosture` :267, `refuse_findings` :411);
    [`runtime.py`](../src/forze/application/execution/runtime.py) (where the posture is enforced
    :341–346, where the scope deps are evolved :386–392);
    [`registry.py`](../src/forze/application/execution/deps/registry.py) (module and provider
    findings :148–156, :366–373).
  - **HTTP:** [`client.py`](../src/forze_http/kernel/client/client.py) (`initialize` :347, which
    takes `transport` at :353); [`pool.py`](../src/forze_http/execution/lifecycle/pool.py) :47;
    [`routed_client.py`](../src/forze_http/kernel/client/routed_client.py) (:62, :88);
    [`configs.py`](../src/forze_http/execution/deps/configs.py) (`sends_secrets_in_cleartext`
    :204); [`cleartext.py`](../src/forze_http/kernel/client/cleartext.py);
    [`module.py`](../src/forze_http/execution/deps/module.py) :63.
  - **Routed clients:**
    [`routed_client_base.py`](../src/forze/application/contracts/tenancy/routed_client_base.py)
    (`startup` :117, `_create_client` :174).
  - **Settings toggles:** [`forze_postgres/settings.py`](../src/forze_postgres/settings.py)
    :49–60; [`forze_redis/settings.py`](../src/forze_redis/settings.py) :54;
    [`forze_mongo/settings.py`](../src/forze_mongo/settings.py) :65;
    [`forze_rabbitmq/settings.py`](../src/forze_rabbitmq/settings.py) :52;
    [`forze_neo4j/settings.py`](../src/forze_neo4j/settings.py) :51.
  - **Precedents for refusing in code:** the Temporal API key without TLS
    ([`value_objects.py`](../src/forze_temporal/kernel/client/value_objects.py) :80–82), and the
    sandbox daemon over plaintext to another host
    ([`client.py`](../src/forze_sandbox/container/kernel/client.py) :132–148).
  - **Ingress:** [`edge.py`](../src/forze_fastapi/middlewares/edge.py) (`SecureHeaders` :103,
    `EdgeGuardMiddleware` :320); [`address.py`](../src/forze_fastapi/middlewares/address.py)
    (`TrustedProxies` :45, `client_address` :192).
  - **RFCs:** [RFC 0061](0061-production-posture.md), [RFC 0096](0096-edge-guard.md),
    [RFC 0022](0022-sensitive-egress-gate.md),
    [RFC 0024](0024-outbound-oauth-acquisition.md),
    [RFC 0009](0009-external-identity-authz-integration.md); and in this set
    [RFC 0098](0098-cryptographic-resilience-program.md),
    [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md),
    [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md),
    [RFC 0109](0109-post-quantum-tokens-in-the-identity-plane.md),
    [RFC 0112](0112-post-quantum-key-exchange-evidence-per-transport-leg.md).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document F3 §4
  (TLS 1.3, certificate and hostname verification, pools binding the policy, the adapter census,
  the sidecar statement, probes) and F4 F-06 (its classical part), adopted with RFCs 0098–0116.

---

## 1. Summary

A production deployment states its transport floor once, on its posture:

```python
posture = ProductionPosture(
    settings=settings,
    environment="env",
    non_production={"dev", "test"},
    transport=TransportPolicy(enforce=True),        # TLS ≥ 1.2, chain and hostname verified
    exempt=(Exempt(target="http_service:ledger", reason="mesh sidecar terminates TLS"),),
)
```

Every client forze builds then describes its leg before it opens a socket. A Postgres pool reads
its DSN's `sslmode` (or `PGSSLMODE`). A Redis client reads `rediss://` and its `ssl_cert_reqs`.
An HTTP service reads its base URL and whether forze built its transport. A routed tenant does the
same with the tenant's own credentials when its client is built. The guard judges the description:
plaintext, verification off, a floor below the policy's, or "cannot tell" are findings. In report
mode, the default in this RFC, each finding is a warning, logged once per target. In enforce mode
in production, each one refuses that client with `core.transport.refused`, naming the target and
rule and never a value. At startup that refuses the boot; for a routed tenant it refuses that
tenant's calls.

A plaintext leg to a sidecar on loopback or a Unix socket is allowed in production only when the
deployment declares it, saying who can reach the socket and how the sidecar is attested. Inbound,
the same idea applies in reverse: the app says where TLS ends, and requests that did not arrive
over TLS by that declaration are refused.

## 2. Motivation

- **TLS is off by default everywhere.** Every settings-level TLS toggle defaults to `False`:
  - Postgres `ssl` (`settings.py:49`);
  - Redis `ssl` (`:54`);
  - Mongo `tls` (`:65`);
  - RabbitMQ `ssl` (`:52`);
  - Neo4j `ssl` (`:51`);
  - ClickHouse `secure` (`:51`);
  - Meilisearch `ssl` (`:25`);
  - Temporal `tls` (`value_objects.py:51`);
  - Kafka `security_protocol = "PLAINTEXT"` (`value_objects.py:25`).

  A deployment that forgets a flag runs in plaintext, and nothing in production stops it.
- **Verification can be switched off where no check looks.** Several drivers accept "verification
  off" flags through the DSN or URL:
  - redis-py `ssl_cert_reqs` and `ssl_check_hostname`;
  - aiormq `no_verify_ssl`;
  - pymongo `tlsInsecure`, `tlsAllowInvalidCertificates` and `tlsAllowInvalidHostnames` (the
    validators of the locked pymongo 4.20.0);
  - Neo4j `+ssc`;
  - libpq `sslmode=require`, or `prefer`, which is libpq's default.

  None of these is read or reported.
- **The one posture rule that looks at transport cannot judge it.** `RequireHttps` accepts only the
  literal `https` scheme (`posture.py:367–375`). Pointed at a correctly secured `rediss://`,
  `amqps://`, `neo4j+s://`, `mongodb+srv://` or `postgresql://…?sslmode=verify-full` field, it
  *refuses* it. It also cannot see a DSN that lives in a tenant secret rather than in settings.
- **One package reports a plaintext finding.** `forze_http` does, for a static service that sends
  a credential or declared-sensitive data over non-loopback `http` (`module.py:63`). No other
  integration reports a transport posture finding.
- **The package's threat is real here.** Passive recording of TLS traffic is the threat the shared
  model names first. A database or KMS leg in plaintext gives a recording everything, with no
  cryptanalysis at all. The post-quantum question (RFC 0112) only matters once the classical floor
  holds.

## 3. Current state

**Transport census.** These rows are taken from the census in the F3 fact file, with forze's own
lines re-checked for the knobs cited. Knob kinds:
- **typed:** forze exposes a field;
- **passthrough:** only a DSN, URL, keyword arguments or the environment;
- **none:** only the driver's default.

| Package (leg) | Driver / TLS stack | Client created at | Knob today |
|---|---|---|---|
| `forze_http` | httpx, Python `ssl` | `kernel/client/client.py:390`; per tenant `routed_client.py:88` | passthrough: `HttpClient.initialize(transport=…)` (:353), which neither the lifecycle step (`pool.py:47`) nor the routed client passes |
| `forze_identity` (OIDC, builtin IdPs) | httpx; PyJWT `PyJWKClient` (urllib) | `oidc/discovery.py:182`, `oidc/introspection.py:338`, `oidc/whoami.py:230`, `builtin/idp/_exchange.py:40`, `builtin/idp/vk/verifier.py:81`, `oidc/keys.py:90` | passthrough: httpx `transport=` on some legs |
| `forze_kits` (OAuth acquisition) | via `forze_http` | `integrations/secrets/oauth_client.py:336` | inherits `forze_http` |
| `forze_inference/http` | httpx | `http/kernel/client.py:150`; one client per endpoint, each opened by its own lifecycle step through `InferenceHttpStartupHook` (`http/execution/lifecycle/pool.py:62`): generation (`:84`), embeddings (`:118`) and rerank (`:151`) | passthrough: `transport`, `transport_factory` |
| `forze_postgres`, `forze_cli` | psycopg 3 over its bundled libpq (`psycopg[binary]`; libpq 18 in the lock) | `kernel/client/client.py:595`; `schema.py:355`; outside any pool: the rotation target's verification connection `adapters/rotation_target.py:256` and the durable wake listener `adapters/durable/wakes.py:65` | typed in settings (`ssl` → `sslmode=verify-full`, `settings.py:93`); otherwise the DSN or `PG*` env |
| `forze_mongo` | pymongo `AsyncMongoClient`, Python `ssl` | `kernel/client/client.py:345`; the rotation target's verification client `adapters/rotation_target.py:230` | typed in settings (`tls`); otherwise URI options |
| `forze_redis`, `forze_socketio` backplane | redis-py, Python `ssl` | `kernel/client/client.py:151`; `server.py:52` | typed in settings (`ssl` → `rediss`); otherwise URL query. One client per URL: forze builds no cluster or sentinel client |
| `forze_kms/aws`, `forze_s3`, `forze_sqs`, `forze_inference/sagemaker` | aiobotocore over aiohttp | `aws/kernel/client/client.py:175`; `kernel/client/client.py:257`; `:517`; `sagemaker/kernel/client.py:166`; a storage's own client (`S3StorageConfig.client`, `execution/deps/configs/__init__.py:92`), opened by its own startup step (`execution/lifecycle/pool.py:77`); a `DeferredS3Client`'s per-credential rebuild, at runtime (`kernel/client/deferred_client.py:735`) | optional `endpoint_url` |
| `forze_kms/gcp`, `forze_firestore` | gRPC C-core | `gcp/kernel/client/client.py:116`; `kernel/client/client.py:181` | optional `endpoint` (KMS); none (Firestore) |
| `forze_kms/yc` | yandexcloud SDK, gRPC | `yc/kernel/client/client.py:107` | `endpoint` only |
| `forze_vault` | hvac over requests | `kernel/client/client.py:194` | typed: `url`, `verify` |
| `forze_rabbitmq` | aio-pika / aiormq, Python `ssl` | `kernel/client/client.py:158` | typed in settings (`ssl` → `amqps`); otherwise the DSN query |
| `forze_kafka` | aiokafka, Python `ssl` | `kernel/client/client.py:69,78`; consumers `:205`, `:271` | typed: `security_protocol`, default `PLAINTEXT` |
| `forze_gcs`, `forze_bigquery` | gcloud-aio over aiohttp | `kernel/client/client.py:139`; `:86` | none typed |
| `forze_clickhouse` | clickhouse-connect | `kernel/client/client.py:82` | typed: `secure` |
| `forze_meilisearch` | meilisearch-python-sdk (httpx) | `kernel/client/client.py:55` | typed in settings: `ssl` |
| `forze_neo4j` | neo4j driver | `kernel/client/client.py:117` | typed in settings (`ssl` → `+s`); otherwise the URI |
| `forze_duckdb` | in-process; httpfs, iceberg and ducklake extensions (native TLS) | `kernel/client/client.py:488` | typed: `use_ssl`, lake `ca_cert_file` |
| `forze_temporal` | temporalio Rust core | `kernel/client/client.py:176` | typed: `tls: bool \| TLSConfig` |
| `forze_inngest` | inngest SDK | `kernel/client/client.py:32` | none |
| `forze_sandbox/container` | httpx; `asyncio.open_connection` | `container/kernel/client.py:227` | refuses non-loopback `tcp://` and `http://` (:132–148) |
| core OTLP exporter | opentelemetry-exporter-otlp-proto-http | `base/telemetry/bootstrap.py:436,459` | none (`OTEL_EXPORTER_OTLP_*` env) |
| `forze_sqlite`, `forze_localfs`, `forze_kms/local` | local files | — | no network leg |
| `forze_mock`, `forze_dst`, `forze_load` | dev and test tools | — | not production legs |

**Posture.** RFC 0061 is complete. Its rules read paths into the application's settings:
- `RequireSet`, `RequireHttps`, `DevValue` and `LoopbackHost`;
- `DEFAULT_RULES` is only the `_dev_only` marker (`posture.py:221`);
- `Exempt(target, reason)` requires a non-blank reason (`:228`).

**Module findings.** These reach the posture through `PostureAware.posture_findings()`, which the
registry reads from modules and providers when it freezes (`registry.py:148–156`, `:366–373`). The
runtime enforces them at construction (`runtime.py:341–346`).

**What is evaluated, and when.** Everything is evaluated at wiring and at build. There is no
runtime notion of production after boot. RFC 0061 §4 excludes a runtime guard. Its row 19 parks
the routed-HTTP case "demand-gated": escalating it "would hand the posture to the routed client
when a tenant's client is built". This RFC is that demand.

**Where endpoints live.** For most drivers the DSN or URL is not on the deps module. It is on the
lifecycle hook: `PostgresStartupHook.dsn` (`forze_postgres/execution/lifecycle/pool.py:29`), or
`PostgresLifecycleModule.dsn` (`lifecycle/module.py:46`). For a routed client it is in each
tenant's secret, read at `_create_client` (`routed_client_base.py:174–177`). A wiring-time check
over deps modules cannot see these legs. The client's creation can.

**Python's default client context already meets a classical floor.** On 3.14.8 with OpenSSL 3.5.9,
`ssl.create_default_context()` yields:
- `minimum_version = TLSv1_2`;
- `verify_mode = CERT_REQUIRED`;
- `check_hostname = True`.

httpx's default uses the same context over certifi (`httpx/_config.py:40`). Since Python 3.13 the
default context also verifies strictly: a test CA without an Authority Key Identifier is refused.
That showed up while probing for RFC 0112, and §6 depends on it.

**Inbound.**
- `EdgeGuardMiddleware` (RFC 0096) does not control TLS:
  - it sends no HSTS;
  - it does not check the scheme or TLS;
  - its `origins` accept `http` (`edge.py:174–208`).
- RFC 0096 §8 puts HSTS and HTTPS redirects out of scope because "they belong where TLS ends".
- The trusted-proxy walk takes `X-Forwarded-For` from the right, over trusted hops only
  (`address.py:1–8`).
- No header or credential size cap exists.
- Socket.IO and MCP are ASGI apps of their own: `build_socketio_asgi_app`, and FastMCP's
  `streamable_http_app()`.

### The package's claims, checked

| Claim (F3 §4, F4 F-06) | Verdict |
|---|---|
| The adapter table's "no cleartext fallback", "no redis:// downgrade" | **Requirements, not today.** Every settings-level TLS toggle defaults to off; several drivers take verification-off flags in the DSN. |
| "Verify libpq vs async driver" (Postgres) | psycopg 3 over the libpq bundled in `psycopg[binary]`, not asyncpg. TLS is libpq's, with the wheel's own OpenSSL. |
| "Identify actual librdkafka/aiokafka/AMQP TLS backend" | aiokafka and aio-pika/aiormq, both on Python `ssl`. No librdkafka. |
| "REST vs gRPC C-core" | REST over aiohttp for GCS and BigQuery; gRPC C-core for Firestore and GCP KMS; gRPC for YC KMS. |
| The census covers every client | Missing legs: the `forze_identity` OIDC and builtin IdP legs, `forze_inference/sagemaker`, and the core OTLP exporter. `forze_localfs` and `forze_kms/local` have no network leg. |
| "Use … production posture enforcement" / HTTPS-only checks | The posture exists; `RequireHttps` is scheme-literal and does not fit non-HTTP TLS (above). |
| Ingress "assurance contract" | Not present; the edge guard is not a TLS control, and RFC 0096 placed HSTS where TLS ends. |

## 4. Goals / Non-goals

**Goals**

- In production, every outbound network leg forze opens is encrypted with TLS, with the peer's
  chain and hostname verified. Otherwise the deployment declares why not, in a reviewed line.
- **One policy, judged per driver.** A deployment states the floor once. Each driver's semantics
  (`sslmode`, `rediss`, `+ssc`, `tlsInsecure`) are read by code that knows them.
- No socket opens on a leg before the guard has judged it. That covers health probes, readiness
  probes and startup checks.
- Routed tenants are judged with their own endpoints, every time a tenant's client is built.
- Report first, enforce second, so adoption can be measured before it refuses anything.
- Inbound: the app's TLS arrival is declared and checked, forwarded headers are believed only from
  trusted hops, and credential headers are capped.

**Non-goals**

- **Not post-quantum.** Group selection, negotiation evidence and PQ authentication are RFC 0112.
  This RFC stands without it.
- **Not a TLS implementation or a global default.** No `ssl` module defaults are changed, no
  monkeypatching. Drivers keep their own TLS stacks.
- **Not a per-request check.** It runs once per client, pool or tenant client. A per-request check
  would cost on every call for a fact that does not change between calls. The one per-call step is
  §5.2's check of an HTTP destination outside the admitted base URLs, a URL parse that opens
  nothing.
- **Not a rewrite of the deployment's DSNs.** The adapter fills in a policy value the leg leaves
  unset. It never overrides a weaker value the deployment wrote; it reports it.
- **Not credential-conditional.** The floor applies whether or not a leg carries a credential.
  Data on the leg matters as much as the password, and a floor on the leg needs no list of the
  ways a credential can travel.

## 5. Design

### 5.1 The policy and the leg

```python
# forze/application/contracts/transport/  (proposal)

class TlsFloor(StrEnum):
    TLS1_2 = "1.2"
    TLS1_3 = "1.3"


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class LocalLeg:
    """A plaintext leg to a sidecar on this machine, declared and reviewed."""

    target: str                               # the leg it covers, as TransportLeg.target
    channel: Literal["loopback", "unix"]
    reachable_by: str                         # who can open the socket: "the pod's containers"
    attested_by: str                          # how the peer is known: "image digest pinned in the pod spec"
    # __attrs_post_init__: every string non-blank, as Exempt's reason (posture.py:228)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class TransportPolicy:
    enforce: bool = False                     # report mode until the deployment opts in (row 7)
    min_tls: TlsFloor = TlsFloor.TLS1_2       # row 3
    ca_file: str | None = None                # trust anchors for policy-built contexts; None = the leg's driver default
    local: tuple[LocalLeg, ...] = ()

    def client_context(self, *, driver_cafile: str | None) -> ssl.SSLContext:
        """A new client context per call: create_default_context(cafile=ca_file or driver_cafile),
        then only tightened — CERT_REQUIRED, check_hostname, minimum_version from min_tls. Each
        leg passes its driver's own default anchors (httpx: certifi.where(); a driver that uses
        the system store: None), so adopting the policy changes no trust anchors. Never cached
        across legs, never a process-wide default."""


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class TransportLeg:
    """What one leg will do on the wire, read from its effective settings. Carries no secret,
    no userinfo, no path, no query string."""

    target: str                               # what Exempt and LocalLeg match (row 11)
    kind: str                                 # "http", "database", "cache", "broker", "kms", … (RFC 0112 scopes by it)
    host: str | None
    channel: Literal["tcp", "loopback", "unix"]
    encrypted: bool | None                    # None: cannot tell
    verifies_chain: bool | None
    verifies_hostname: bool | None
    min_tls: TlsFloor | None                  # effective floor if known
    stack: str                                # "python-ssl", "libpq", "grpc-core", "rust-core", "duckdb", …
    policy_context: bool                      # the handshake runs on TransportPolicy.client_context()
    proxied: bool = False                     # the first hop is an egress proxy (§5.4, Proxies)
```

These live in `forze.application.contracts.transport`. Every sibling kernel reads them, and so
does the runtime. Contracts is the lowest application layer that both may import, and the module
imports nothing from `execution` (`pyproject.toml` import-linter layers). The loopback predicate
`is_loopback_host` (`cleartext.py:16`) moves here, so the guard and `forze_http` answer the
question one way. `forze_http` keeps re-exporting it.

`policy_context` and `stack` are facts this RFC records and does not judge. RFC 0112 reads them to
decide whether evidence is possible.

### 5.2 The guard: one decision, made where a client is created

```python
@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class TransportGuard:
    policy: TransportPolicy = TransportPolicy()
    production: bool = False                  # the posture's is_production; False without a posture
    exempt: frozenset[str] = frozenset()      # the posture's Exempt targets

    def findings(self, leg: TransportLeg) -> tuple[str, ...]:
        """Rule names this leg breaks, carrying no value. Pure."""

    def admit(self, leg: TransportLeg) -> None:
        """Return, warn, or refuse.

        Refuses with configuration, code core.transport.refused, only when the policy enforces,
        the deployment is production, and the target is not exempt. Otherwise each finding is
        logged once per target per process, under transport.leg.below_floor."""
```

**Binding.** At construction, the runtime builds one guard from its posture:
- `policy = posture.transport`;
- `production = posture.is_production`;
- `exempt` is the set of the posture's `Exempt` targets.

The runtime binds the guard on the frozen deps its scopes resolve from, as `TransportGuardDepKey`
(proposal), beside `inventory_guard` (`runtime.py:386–388`). Without a posture, the default guard
reports and never refuses. A client used outside a runtime gets the default guard too.

**Where `admit` is called.** Before any I/O, at every site that connects or initializes a client.
Most sites take one of three shapes, and the rest are the fourth:

1. **Static clients, at lifecycle startup.** Each startup hook resolves the guard and passes it to
   its client's `initialize(…, transport_guard=guard)`, a name apart from httpx's own `transport`.
   The client builds its `TransportLeg` through its package's adapter, calls `admit`, and only then
   creates its pool or session. Startup runs before
   the runtime serves, so an enforce-mode refusal here refuses the boot.
2. **Routed tenants, when a tenant's client is built.** `RoutedTenantClientBase` receives the guard
   when its lifecycle step starts it (`startup`, `:117`). `_create_client` (`:174`) then calls a new
   `transport_leg(creds)` between `resolve_credentials` and `initialize_client`, and admits what it
   returns. The base's default returns `None`, so its twenty or so subclasses need no change before
   their package's phase lands its adapter, and the guard records `None` under its own rule,
   `transport not judged` (§5.3). A refusal fails that tenant's call with `core.transport.refused`.
   It logs the tenant id without the endpoint. Other tenants are unaffected. The refusal is not
   cached: the next call re-resolves, so a tenant whose secret is corrected recovers without a
   restart.
3. **`forze_http` static services, at startup.** A shared `HttpClient` serves several services,
   each with its own `base_url`. The client cannot judge them in `initialize`. `HttpDepsModule`
   becomes a `LifecycleContributor` (`posture.py:87`) and contributes one startup step. The step
   admits a leg per static service. Each leg's target is `http_service:<name>`, the existing
   finding's target.
4. **Every other connect site.** A connection opened outside a pool or a startup hook takes the
   guard too, resolved from `TransportGuardDepKey`: the Postgres and Mongo rotation targets'
   verification connections, the Postgres durable wake listener, a `DeferredS3Client`'s
   per-credential rebuild, the VK verifier's client, and the Kafka consumers. Each builds its leg through its
   package's adapter from the settings it connects with, and admits it before connecting. A new
   connect site in a judged package joins this list in the PR that adds it.

**HTTP destinations past the base URL.** `HttpClient.request` and `stream` send an absolute URL as
given (`client.py:463–464`, `_merge_url` :31–32). With `follow_redirects=True`, which is off by
default ([`value_objects.py`](../src/forze_http/kernel/client/value_objects.py) :40), httpx follows a
redirect to any origin. The transport and its context are client-wide, so every `https`
destination is verified as the admitted legs are; only the scheme and the host change per call. A
guarded client therefore registers an httpx `request` event hook, which httpx runs before every
hop, redirects included (httpx 0.28.1 `_client.py:1691`):
- a destination under a base URL already admitted (`_is_under`, `client.py:234`) needs no new
  decision;
- any other destination is a leg of its own, built from its scheme and host and the client's
  transport facts, under the client's own target (row 11), and admitted before the hop connects.

So an absolute `http://` URL, or a redirect to one, is `plaintext transport`, refused under enforce
in production unless that target is exempt. `send` is already held to its base URL and never
follows a redirect (`client.py:559`, `:577`). The check costs a URL parse per hop, and the transport
is not judged again.

**No I/O before the decision (row 6).** A refused client never opens a socket. Its `health()`
reports not ready without connecting. Steps that depend on its pool, such as Postgres schema checks
and catalog warmup, never run. That is what "probes never send credentials before the policy check"
means in this RFC. RFC 0112's handshake probe follows the same rule, and adds the rule that no
application bytes are sent.

### 5.3 Judging a leg

`findings` returns zero or more of these rule names:

| Condition | Rule |
|---|---|
| `channel == "tcp"` and `encrypted is False` | `plaintext transport` |
| `channel != "tcp"`, not encrypted, no `LocalLeg` for the target, in production (outside it a local plaintext leg is silent, row 10) | `local leg undeclared` |
| a `LocalLeg` names the target, but its `channel` is not the leg's (a `tcp` leg never matches) | `declared local leg does not match` |
| `verifies_chain is False` | `certificate verification off` |
| `verifies_hostname is False` | `hostname verification off` |
| `min_tls` known and below `policy.min_tls` | `TLS floor below policy` |
| on a tcp leg not known to be plaintext (`encrypted is not False`), any of `encrypted`, `verifies_chain`, `verifies_hostname` or `min_tls` is `None` | `transport security undetermined` |
| a routed client whose `transport_leg` returns `None` (no adapter yet) | `transport not judged` |

**Locality** comes from the host string, not from DNS:
- a Unix socket path;
- the literal `localhost`;
- a loopback address.

This is the predicate `forze_http` already uses. A leg can name a host that resolves to loopback,
and that leg is `tcp`, because a config cannot know what a name resolves to.

**Undetermined is a finding.** A finding is not a pass, and the leg must state its facts. It is
undetermined when the deployment injects an httpx transport forze did not build, or when a library's
TLS state cannot be read from its config. An unknown TLS floor counts too. An adapter records the
floor its driver applies when the leg sets none (Python's default context gives TLS 1.2, §3), so
`min_tls=None` means nobody can say, and `TLS floor below policy` cannot fire on it. Undetermined is
refused in production under enforce, like any other finding. The ways out are the policy-built
context, the driver's typed flags, or an `Exempt` with a reason.

**Not judged is a finding too.** A routed client in a package whose adapter has not shipped is
reported in report mode, and refused under enforce in production unless its target is exempt: a
leg the guard cannot see is not a pass. A static client in such a package does not call the guard
before its phase at all, so enforce covers the judged packages only, and the transport page lists
them per release.

**Ambient inputs.** The adapter reads the environment variables its library reads. Examples are
`PGSSLMODE` and the `PG*` family, `OTEL_EXPORTER_OTLP_*`, and the emulator-host variables the
Google client libraries honour. It judges the leg the library will actually open. A leg in an
emulator mode is a development leg. It passes outside production, and in production it is refused
unless exempted.

**Split legs.** forze judges only the first hop, the one it opens. A pooler (PgBouncer), an
egress proxy or a mesh sidecar has its own upstream leg. forze cannot see that leg, so the
deployment states it. A local first hop is a `LocalLeg` whose `attested_by` names the upstream
arrangement, and a remote one is a normal leg to the proxy. The docs say this plainly (§7). Without
it, a green guard reads as end-to-end.

### 5.4 Capability adapters, per driver group

Each package gets `kernel/transport.py` (proposal), with two functions:
- `leg(…) -> TransportLeg`, which is pure and does no I/O;
- where the driver accepts it, `apply(policy, …)`. This fills in what the policy asks for and the
  leg leaves unset (row 14). For example, `ssl_min_protocol_version=TLSv1.3` when `min_tls` is 1.3,
  or `sslrootcert` from `ca_file`.

There is no shared adapter protocol. Each adapter is called by its own client, and a protocol would
have one call site per implementation.

| Group | Facts the adapter reads | Context from the policy? | Phase |
|---|---|---|---|
| httpx legs: `forze_http`, `forze_inference/http`, `forze_identity` httpx legs, `forze_kits` via `forze_http` | the base URL scheme; whether the transport was built by forze | yes: given the guard and no injected transport, `HttpClient.initialize` (and `InferenceHttpClient.initialize`, per endpoint client) builds `httpx.AsyncHTTPTransport(verify=policy.client_context())` and the environment's proxy mounts (below); the routed client does the same per tenant | P1 |
| `PyJWKClient` (identity key sets) | URL scheme | yes: `ssl_context=` | P1 |
| psycopg / libpq (`forze_postgres`, `forze_cli`) | effective `sslmode` (DSN first, then `PGSSLMODE`, default `prefer`); `host` as a socket directory; `ssl_min_protocol_version` | no (libpq's TLS); policy values filled in as conninfo parameters, only where neither the DSN nor a `PG*` variable sets them, since a conninfo value beats the variable | P1 |
| pymongo | `tls`/`ssl`, `mongodb+srv`; `tlsInsecure`, `tlsAllowInvalidCertificates`, `tlsAllowInvalidHostnames`. The options are client-wide, so one leg covers every replica-set member, and a routed tenant's URI is its own leg | no (options only) | P1 |
| redis-py (`forze_redis`, Socket.IO backplane) | `rediss`/`unix` scheme; `ssl_cert_reqs`, `ssl_check_hostname`, `ssl_min_version`; either `ssl_include_verify_flags` or `ssl_exclude_verify_flags` in the URL makes `verifies_chain` undetermined | no (options only) | P1 |
| aiobotocore (`forze_kms/aws`) | endpoint scheme, or the regional default (https) | yes: `AioConfig(connector_args={"ssl_context": …})` | P1 |
| gRPC (`forze_kms/gcp`, `forze_kms/yc`, `forze_firestore`) | channel credentials; emulator variables | no | P1 (KMS), P3 (Firestore) |
| hvac / requests (`forze_vault`) | `url` scheme; `verify` | through the session forze builds, to be confirmed | P1 |
| aiobotocore (`forze_s3`, `forze_sqs`, `forze_inference/sagemaker`) | as the AWS KMS row | yes | P2 |
| aio-pika / aiormq (`forze_rabbitmq`) | `amqps`; `no_verify_ssl`, `cafile` | yes: `ssl_context=` | P2 |
| aiokafka (`forze_kafka`) | `security_protocol`; the bootstrap and every discovered broker share the one context | yes: `ssl_context=` | P2 |
| gcloud-aio over aiohttp (`forze_gcs`, `forze_bigquery`) | API root scheme; emulator variables | through a forze-built session, to be confirmed | P2 (GCS), P3 (BigQuery) |
| clickhouse-connect | `secure`; `verify` | no (options only) | P3 |
| meilisearch-python-sdk | URL scheme | yes: `verify=` takes an `SSLContext` | P3 |
| neo4j | `+s`, `+ssc`, plain schemes | yes: `ssl_context=` with the plain schemes | P3 |
| duckdb extensions | `use_ssl`; lake URIs; secret settings | no | P3 |
| temporalio | `tls` (bool or `TLSConfig`) | no (Rust core) | P3 |
| inngest SDK, OTLP exporter | endpoint scheme from config or env | not established | P3 |
| `forze_sandbox/container` | `unix://`, `tcp://`, `http://`, `https://` | default context (`client.py:342`) | P3 (reports; it already refuses remote plaintext) |

The "context from the policy" column records whether the handshake can run on a context forze
built. This RFC needs it only where the policy asks for a CA file or a TLS 1.3 floor that the
driver's default does not give. Without such a request, no handshake changes in P1 (row 14). RFC
0112 needs the same column for group enforcement.

**Proxies.** httpx reads environment proxies only when no `transport` is passed
(`allow_env_proxies = trust_env and transport is None`, httpx 0.28.1 `_client.py:1399`). A
policy-built transport alone would therefore send a leg behind an egress proxy direct. So where
forze builds the transport, it also builds the proxy mounts httpx would have built from the same
environment (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY`), each an
`AsyncHTTPTransport(verify=policy_context, proxy=…)`. The route never changes, and an https
origin's handshake still runs on the policy context, end to end through the proxy's CONNECT
tunnel. The leg records `proxied=True`, and its first hop is the proxy (§5.3, split legs).

### 5.5 Pools bind the policy

A pooled connection carries:
- the policy it was judged under;
- the credentials and endpoint it was built from;
- for routed pools, the tenant.

**Routed pools.** The access fingerprint already covers every credential field, the tenant's
endpoint included, and its CA bundle where the secret carries one (`routed_client_base.py:42–51`).
A changed endpoint or CA rebuilds the tenant's client when the fingerprint is next re-evaluated,
which is on the secret store's rotation signal (`evict_tenant`) or after `fingerprint_ttl`, and at
no other time. The evicted
client drains after its in-flight scopes only with `guarded=True`; unguarded, it is disposed at
once (`:53–55`). Every rebuild runs `admit` again (§5.2), so the new client is judged against the
endpoint it actually uses.

**The policy.** It is read from the posture at boot and does not change for the life of the
process, so every client, routed or static, is judged under the only policy there is, and a policy
change is a redeploy. A digest of the effective leg policy in the routed fingerprint matters only
once something changes a policy at runtime. RFC 0108's security epoch is the likely source of one,
so the digest is demand-gated on it, and lands with RFC 0112's group requirement in the same
digest.

### 5.6 Report, then enforce

- **P1 ships `enforce=False` as the default.** Every finding is a warning, logged once per target,
  in production too. Upgrading forze then refuses nothing that boots today. The same warnings tell
  a deployment what enforcing would refuse. The docs route deployments through a staging boot in
  report mode first, as RFC 0061 routes them through `check_wiring` in CI.
- **`enforce=True`** refuses in production only. Outside production, findings stay warnings: a
  laptop on `redis://localhost` is not a finding at all, and a laptop on a remote plaintext host is
  a warning.
- **Making enforcement the default** for new deployments is a release decision, not this RFC's
  (row 8; shared model §7).

`forze_http`'s existing finding stays as it is: a credential over plaintext, refused at wiring in
production (`module.py:63`). The new floor uses the same target, so an existing
`Exempt("http_service:…")` keeps matching both.

### 5.7 Inbound: where TLS ends

```python
@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Direct:
    """The ASGI server terminates TLS."""
    hsts_max_age: int | None = None           # seconds; Strict-Transport-Security sent only here


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class Gateway:
    """A proxy terminates TLS and forwards to this app."""
    trusted: TrustedProxies                   # address.py:45 — the same hops the client-address walk trusts
    proto_header: str = "X-Forwarded-Proto"


class InboundTransportGuard:                  # ASGI middleware (proposal)
    termination: Direct | Gateway
    max_credential_bytes: int                 # over Authorization, Cookie, Sec-WebSocket-Protocol
```

**Scheme.**
- Under `Direct`, the scheme is the ASGI scope's (`https` or `wss`).
- Under `Gateway`, the scheme is read from `proto_header` only when the immediate peer is a
  trusted hop. The rightmost value set by that hop counts, as in `client_address`.
- Every other forwarded header is ignored.

**Refusal.** A request that did not arrive over TLS by its declaration is refused before routing.
So is a request whose credential headers exceed the cap: 431, rendered through the app's
`ErrorRendering` as the edge guard renders its refusals.

**HSTS** is sent only under `Direct`. That follows RFC 0096 §8's rule that it belongs where TLS
ends. Under `Gateway` it is the gateway's header, and the docs say so.

**Where it runs.** The middleware wraps any ASGI app: the FastAPI app, the Socket.IO ASGI app
(`build_socketio_asgi_app`) and MCP's streamable HTTP app. One contract covers all three, without
widening the edge guard, which RFC 0096 scoped to browser-facing apps.

**Home.** `forze_fastapi/middlewares/transport.py` (proposal), beside `TrustedProxies`. The app
wraps each ASGI app with it, so `forze_socketio` and `forze_mcp` import nothing new; the import
contract keeps both from importing `forze_fastapi` (`pyproject.toml:1131–1166`). A Socket.IO- or
MCP-only deployment installs the `fastapi` extra to use it.

**Production.** How the middleware learns whether the deployment is production is row 18: from the
runtime's posture through the lifespan, or from a flag.

### Alternatives considered

- **A posture path rule, `RequireTls(fields=…, schemes=…)`.** It needs no driver code. But a
  scheme does not decide transport security:
  - `postgresql://` with `sslmode=prefer` may be plaintext;
  - `rediss://?ssl_cert_reqs=none` does not verify;
  - `mongodb+srv://…&tlsInsecure=true` does not either.

  Routed DSNs also live in secrets, not settings. A rule that cannot see the leg approves it.
- **A module finding per integration at wiring, as `forze_http` does.** It needs no runtime piece.
  But most DSNs live on lifecycle hooks or in tenant secrets (§3). A wiring-only check covers the
  minority of legs and gives a false green for the rest. Wiring stays the place for what it can
  see: `forze_http` keeps its finding.
- **A credential-conditional floor** (refuse only legs that carry a secret). That is today's
  `forze_http` rule, and it stays for what it covers. As the floor it would leave out legs that
  carry data and no credential, and it would have to recognise every way a credential can travel.
  A floor on the leg needs no model of what it carries, so it is simpler and stricter.
- **Rewriting DSNs to `verify-full`.** It is friendlier on day one, and silently changes trust
  anchors and failure modes. A rewrite the deployment did not write is a decision forze should not
  make. Filling in only what is absent, and reporting the rest, keeps the deployment's DSN
  authoritative.
- **Loopback always exempt, as `forze_http` and the sandbox client treat it.** That is right for a
  laptop. In production, loopback is the sidecar case, and "who can reach it and how it is
  attested" is exactly what the reviewer of that deployment needs written down.

## 6. Tests

Mapped to the F4 **Transport** gate's classical part, and to its rule that a skip is reported, not
passed.

- **Leg derivation, per adapter (unit).** A table of settings → `TransportLeg` per driver:
  - schemes;
  - every verification-off flag in §5.4;
  - `PGSSLMODE` set and unset;
  - socket directories and Unix URLs;
  - emulator variables;
  - an injected httpx transport, which yields undetermined;
  - with `HTTPS_PROXY` set, the forze-built transport still routes through the proxy, and the leg
    is `proxied`;
  - a plaintext tcp leg gives `plaintext transport` alone, never undetermined.

  Sockets are patched to raise, so a derivation that touches the network fails.
- **Guard matrix (unit).** Every rule × report and enforce × production and not × exempt and not.
  Also:
  - a `LocalLeg` with a blank field is refused at construction;
  - a declared local leg on a tcp host refuses, and so does one declared `unix` over a loopback
    leg;
  - a verified tcp leg whose `min_tls` is `None` is undetermined;
  - undetermined refuses under enforce;
  - a routed subclass without an adapter is `transport not judged`: a warning in report mode,
    refused under enforce in production, admitted when exempt.
- **No values (unit).** A password and a host are planted in a DSN. The refusal message, its
  details and the captured log are asserted not to contain either. This is RFC 0061's no-values
  leg.
- **Real TLS peers, the Transport gate.** `tests/support/tls_peer.py` (proposal) is an in-process
  asyncio TLS server on 127.0.0.1. Its PKI is generated per session and carries Authority and
  Subject Key Identifiers, which Python ≥3.13's strict default verification requires (§3). Peers:
  - **good:** connects;
  - **wrong hostname:** handshake refused, and the peer receives zero application bytes;
  - **untrusted CA:** refused, zero application bytes;
  - **TLS 1.2 only:** connects under the default floor, and is refused under `min_tls=TLS1_3`;
  - **plaintext:** in enforce and production the guard refuses first, and the peer's accept count
    is zero.

  Each request carries a canary credential, and every negative peer asserts it never received it.
  Context-accepting drivers run against these in-process peers, phase by phase: httpx and
  PyJWKClient in P1, aio-pika, aiokafka and aiobotocore in P2. Option-driven drivers use their
  options: redis-py with `rediss` and the CA, pymongo with `tls` and `tlsCAFile`.
- **Integration (Docker).** A Postgres container with `ssl=on` and the generated PKI:
  - `verify-full` passes;
  - `require` is reported as `certificate verification off`;
  - a wrong `host` fails the handshake before authentication.

  Redis and Mongo get the same with TLS-enabled containers.
- **Routed (unit, with a recording peer):**
  - a tenant whose secret names a plaintext endpoint is refused, and only that tenant;
  - correcting the secret recovers on next access;
  - an endpoint change picked up by `evict_tenant` rebuilds the client and admits it again;
  - with `guarded=True`, the old client closes after its last scope.
- **No connection before the decision.** A refused client's `health()` and its dependent startup
  steps open no socket. Each fourth-shape site of §5.2 admits before connecting, with sockets
  patched to raise.
- **HTTP destinations (unit, recording peer).** On a client whose services are all https, an
  absolute `http` URL through `request` or `stream`, and a followed redirect to one, give
  `plaintext transport` under the client's target. Under enforce in production each is refused
  before the peer accepts. A URL under an admitted base URL, an exempt service's included, is not
  judged again.
- **Inbound (unit, ASGI):**
  - `Direct` with an `http` scope is refused;
  - `Gateway` with the proto header from an untrusted peer is ignored, so the request is refused;
  - from a trusted hop it passes;
  - HSTS is present only under `Direct`;
  - a credential header over the cap gives 431 before the app sees the request;
  - the Socket.IO and MCP ASGI apps are wrapped and behave the same.
- **Not tested:** that every option of every driver's TLS stack does what its documentation says.
  One real handshake per driver group covers the adapter's reading, not the library's
  implementation.

## 7. Docs

- **[Production posture](../pages/docs/running-in-prod/production-posture.md).** A transport
  section:
  - the floor;
  - report then enforce;
  - leg targets and `Exempt`;
  - `LocalLeg`, with its two required statements;
  - the sentence that matters: **a green guard covers the first hop only.**
- **A new running-in-prod page, `transport-security.md`.** The §5.4 table as a reference:
  - what each driver's adapter reads;
  - which verification-off flags it recognises;
  - how to make each leg pass with the existing toggles (`ssl=True`, `rediss`, `tls`, `+s`), and
    which trust roots each one verifies against. For Postgres, `ssl=True` sets
    `sslmode=verify-full`, which verifies against libpq's `sslrootcert`: `~/.postgresql/root.crt`
    unless set, a CA file named by `PGSSLROOTCERT` or the conninfo, `system` for the platform's
    store on libpq ≥16, or the policy's `ca_file` (§5.4);
  - the SDK-internal credential legs of §8, which the guard does not judge.
- **Each integration page** (postgres, mongo, redis, http, kms, vault, rabbitmq, kafka, s3, sqs,
  gcs, …) gains one line linking to its row.
- **[FastAPI](../pages/docs/integrations/fastapi.md), [Socket.IO](../pages/docs/integrations/socketio.md)
  and [MCP](../pages/docs/integrations/mcp.md).** The inbound guard: `Direct` against `Gateway`,
  why HSTS is sent only under `Direct`, and the credential cap.
- **`CHANGELOG.md`**, per phase. P1's entry says report mode refuses nothing.

## 8. Out of scope

- **Post-quantum key exchange, group selection and negotiation evidence.** RFC 0112 owns them.
- **Client certificates (mTLS).** Drivers keep their own settings, such as Temporal's `TLSConfig`
  and S3's `client_cert`. The floor is about verifying the server. Demand-gated as a policy field.
- **Revocation checking (OCSP, CRL) and certificate pinning.** Neither is part of a default
  verified handshake. Each needs its own failure policy. Demand-gated.
- **A policy that changes at runtime.** §5.5 binds pools so a change would drain them. Producing
  one belongs to RFC 0108.
- **Reauthenticating realtime connections on a policy or principal change.** RFC 0109 (tokens) and
  RFC 0108 (epochs) own it.
- **The dev and test tools** (`forze_mock`, `forze_dst`, `forze_load`). They never run as a
  production leg. The mock server already warns off loopback.
- **A finding for `AuthnCookieCarrier(secure=False)`.** The default is `secure=True`, and
  `SameSite=None` already requires it (`cookies.py:86`, `:99–103`). Demand-gated.
- **The Socket.IO in-band `auth` payload.** It arrives inside the Engine.IO stream, not in a header,
  so the header cap does not reach it. Demand-gated.
- **Upstream legs of proxies and poolers.** The deployment's; §5.3 says how they are stated.
- **Credential legs an SDK opens on its own.** gcloud-aio and google-auth fetch OAuth tokens from
  Google's token endpoints; botocore calls AWS STS and reads the instance-metadata and
  container-credential endpoints, which are link-local `http` by design. forze neither opens these
  connections nor holds their settings, so no adapter can describe them, and row 1's floor covers
  the legs forze opens. The transport page lists them, so a green guard is not read as covering
  them. Designed if an SDK lets forze hand it a context for them.
- **Where DuckDB extensions come from.** Which extension binaries a deployment may load is a
  supply-chain question for the release and distribution tooling. The download leg itself is a
  DuckDB leg, judged in P3.
- **Temporal's workflow codec and history, and Inngest's webhook verification.** One is at-rest
  protection and the other is message authenticity. RFC 0103 and the existing webhook verifiers
  own them. This RFC covers only the SDKs' network legs.
- **End-to-end claims for inference and the sandbox.** A model provider sees the prompt in
  plaintext by design. The floor protects the leg, and RFC 0022's egress gate governs what leaves.
  The docs say this rather than implying more.

## 9. Risks

- **Enforcing refuses a deployment that boots today.** That is intended, and it is still a break.
  Mitigation: report mode is the default, and the warnings name every target enforce would refuse.
  The enforce default is a separate release decision.
- **False confidence.** The guard judges configuration, not the wire. A green report means "every
  leg is configured to encrypt and verify". It does not mean "every byte was protected". RFC 0112
  adds evidence from the wire, and the docs frame the two that way.
- **Adapters drift from the libraries.** An adapter misreads a flag, or a library adds a new
  verification-off spelling. Mitigation: one real handshake per driver group in the suite. The leg
  derivation tables are pinned to the locked versions, and a dependency bump runs them.
- **A policy-built httpx transport bypasses an egress proxy.** httpx drops environment proxies
  once a transport is passed. Mitigation: forze carries them into its own mounts (§5.4), and a
  test pins that a leg behind `HTTPS_PROXY` still goes through the proxy.
- **Undetermined frustrates custom transports.** A deployment injecting its own httpx transport
  gets a finding until it uses the policy-built one or exempts it. Accepted: the alternative is
  approving what forze cannot see.
- **`LocalLeg` statements become boilerplate.** Required non-blank fields and the locality check
  are the floor. Beyond that the statement is the reviewer's to read, like `Exempt`'s reason.
- **Per-tenant refusals surface late.** A tenant's first call fails, not the boot. Accepted: the
  endpoint does not exist until then. The refusal names the tenant in the log, and the guard
  re-checks on every build, so a fix applies without a restart.

## 10. Unresolved questions

- **When enforcement becomes the default for new deployments.** That is a release decision (row 8),
  settled with report-mode data from real deployments.
- **How the inbound guard learns production.** From the runtime's posture through the lifespan the
  app already runs, or from an explicit flag (row 18). Settled in P4.
- **The default credential header cap** (row 19). It must admit [RFC 0109](0109-post-quantum-tokens-in-the-identity-plane.md)'s
  `max_token_bytes` (8,192, its §5.4) plus `"Bearer "`, so at least 8,199 bytes. Measured compact
  JWTs with forze's claims are 4,878 B for ML-DSA-65 and 6,636 B for ML-DSA-87 (0109 §2). Settled
  with RFC 0109.
- **Whether `TransportPolicy` later folds into RFC 0100's `CryptoPolicy`** as the classical floor of
  the transport requirement (row 24). Settled when RFC 0100's policy shape is built.
- **Context reachability for hvac and gcloud-aio** (§5.4, "to be confirmed"). Settled per driver
  in its phase by a real handshake. Until then, a leg needing a policy-built context there is
  undetermined.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | In production, every outbound network leg forze opens is TLS with the peer's chain and hostname verified. The exceptions are a leg the posture exempts by target with a reason, and a plaintext loopback or Unix leg declared by a `LocalLeg`. Credential legs an SDK opens internally (Google's OAuth token endpoints, AWS STS, instance-metadata and container-credential endpoints) are outside any adapter's view, and are listed rather than judged (§8). The floor does not depend on whether the leg carries a credential. Locked because RFC 0112's evidence and RFC 0100's transport requirement are layered on this floor; a credential-conditional floor would leave data legs outside both. |
| 2 | `LOCKED` | Transport security is judged per driver by a capability adapter in the sibling package, from the leg's effective settings, never by a scheme-literal posture rule. `RequireHttps` stays as it is, for https URL fields. A scheme does not decide TLS (`sslmode=prefer`, `ssl_cert_reqs=none`, `tlsInsecure`), and routed DSNs live outside settings. |
| 3 | `ASSUMED` | The default floor is TLS 1.2, Python's default client floor (verified on 3.14.8). Policy-built contexts do not cap the maximum, so TLS 1.3 is negotiated whenever the peer offers it, and `min_tls=TLS1_3` is one field. Managed databases and brokers still terminate 1.2. Revisit when NIST IR 8547's "TLS 1.3 by 2030-01-02" applies to a deployment, or when RFC 0112's strict legs (which pin 1.3) become a default. |
| 4 | `ASSUMED` | `TlsFloor`, `TransportPolicy`, `LocalLeg`, `TransportLeg` and `TransportGuard` live in a new `forze.application.contracts.transport`. Sibling kernels and the runtime both read them, and contracts is the lowest application layer; the module imports nothing from `execution`. `is_loopback_host` moves there, re-exported by `forze_http`. |
| 5 | `ASSUMED` | The guard runs at every site that connects or initializes a client: lifecycle startup for static clients, `RoutedTenantClientBase._create_client` for tenants, a startup step contributed by `HttpDepsModule` for static HTTP services, and each other connect site (§5.2's fourth shape: rotation-target verification, the durable wake listener, S3's per-credential rebuild, the VK verifier, Kafka consumers). It never runs per request. This departs from RFC 0061 §4 and row 19's wiring-only rule, only for legs that exist only after boot, and it is still one check per pool. |
| 6 | `ASSUMED` | Nothing opens a socket on a leg before `admit` returns. A refused client's `health()` reports not ready without connecting, and steps depending on its pool do not run. This is the "probes never send credentials before the policy check" rule; RFC 0112's probe inherits it. |
| 7 | `ASSUMED` | `TransportPolicy.enforce` defaults to `False`: findings are warnings, logged once per target, in production too. `enforce=True` refuses only in production, which is the posture's `is_production`, so an unset environment is production. Upgrading forze must not refuse a deployment that boots today; the warnings are the adoption report. **Amended by row 27.** |
| 8 | `OPEN` | When `enforce` becomes the default for new deployments. This is a release decision under the shared model §7, not an implementation one. Settled by the maintainers with report-mode data from deployments. |
| 9 | `ASSUMED` | Refusals carry `configuration` with code `core.transport.refused` (proposal), naming the target and the rule names, never a host, DSN or value. At startup it refuses the boot. For a routed tenant it fails that tenant's call, logs the tenant id without the endpoint, and is not cached, so a corrected secret recovers on next access. |
| 10 | `ASSUMED` | A plaintext loopback or Unix leg in production needs a `LocalLeg(target, channel, reachable_by, attested_by)`, every field non-blank. A declared local leg whose `channel` is not the leg's, a tcp host included, is refused, so a Unix-socket statement never admits a loopback TCP leg. Outside production, loopback plaintext is silent, as `forze_http` treats it today. The sidecar statement is what a reviewer of that deployment needs; an unconditional loopback exemption hides it. |
| 11 | `ASSUMED` | There is one exemption mechanism, the posture's `Exempt(target, reason)`. A target starts with a namespace that names its package, which is what RFC 0112's `component_prefix` selects. A declared HTTP service's leg, static or tenant-routed (one routed client per service, [`factories.py`](../src/forze_http/execution/deps/factories.py) :64), is `http_service:<name>`, the existing finding's target, so present exemptions keep matching. Every other target is `<package>:<lifecycle step id or routed client name>`, `forze_http`'s client-level legs included (§5.2's destinations past a base URL, and a routed client the app registers itself). **Amended by row 28.** |
| 12 | `ASSUMED` | Facts the adapter cannot establish, the TLS floor among them, are `transport security undetermined`, a finding refused under enforce in production; a leg already known to be plaintext is `plaintext transport` instead. Examples are an injected httpx transport, or a library whose TLS state its config does not show. A routed client with no adapter yet (`transport_leg` returns `None`, the base's default) is `transport not judged`, refused the same way. Neither is ever a pass. |
| 13 | `ASSUMED` | Policy-built contexts start from `ssl.create_default_context()` and only tighten it. A new object is built per leg. No `ssl` module default is changed, nothing is monkeypatched, and no undocumented symbol is used. |
| 14 | `ASSUMED` | An adapter fills in only what the leg leaves unset and the policy asks for: a CA file, a TLS 1.3 floor, and, with RFC 0112, a group list. A value counts as set when the DSN, URL or a variable the library reads (`PG*`) sets it. A weaker value the deployment wrote is reported, never overridden. Without such a request the driver's default handshake is left alone, so P1 changes no handshake. Trust anchors change only when `ca_file` is set. Where forze builds an httpx transport, it carries the environment's proxies into it, so a leg's route never changes. **Amended by rows 29 and 35.** |
| 15 | `ASSUMED` | A changed tenant endpoint or CA rebuilds the tenant's client when the fingerprint is re-evaluated (the rotation signal or `fingerprint_ttl`), and the rebuild is admitted again; the old client drains only with `guarded=True`. The policy is read at boot and fixed for the process, so a policy digest in the fingerprint is demand-gated on a runtime policy change (RFC 0108). |
| 16 | `ASSUMED` | An adapter reads the environment variables its library reads (`PGSSLMODE`, `OTEL_EXPORTER_OTLP_*`, emulator hosts), and judges the leg the library will open. An emulator-mode leg is a development leg, refused in production unless exempted. |
| 17 | `ASSUMED` | Inbound: `InboundTransportGuard` (proposal) is an ASGI middleware for the FastAPI, Socket.IO and MCP apps. The termination is declared as `Direct` or `Gateway(trusted)`. The scheme comes from the ASGI scope, or from the proto header set by a trusted hop only. HSTS is sent only under `Direct`, keeping RFC 0096 §8's rule. Credential headers over the cap get 431. A separate middleware keeps the edge guard scoped to browser-facing apps, as RFC 0096 drew it. It lives in `forze_fastapi.middlewares` and the app applies it, since `forze_socketio` and `forze_mcp` may not import `forze_fastapi`. |
| 18 | `OPEN` | How the inbound guard learns whether the deployment is production: from the runtime's posture through the app's lifespan, or from an explicit flag. Settled in P4 by whichever the FastAPI and MCP lifespans can reach without a second source of truth. |
| 19 | `OPEN` | The default `max_credential_bytes`. It must admit RFC 0109's `max_token_bytes` (8,192) plus `"Bearer "`, at least 8,199 bytes (measured: an ML-DSA-65 compact JWT with forze's claims is 4,878 B, an ML-DSA-87 one 6,636 B), and stay under the ASGI server's own header limit. Settled with RFC 0109. |
| 20 | `ASSUMED` | `forze_http`'s existing credential-over-plaintext module finding is unchanged and still refuses at wiring in production. The transport floor adds to it under the same target. |
| 21 | `ASSUMED` | The classical floor lives on `ProductionPosture.transport`, and this RFC does not depend on RFC 0100. Its refusals are `WiringFinding`-shaped and go through the posture machinery, and RFC 0112 maps transport into `CryptoEvidence`. |
| 22 | `ASSUMED` | Phases follow driver groups, HTTP, databases and KMS first, as F4 F-06 orders them. Brokers and storage follow, then analytics, search and workflow, then inbound. |
| 23 | `ASSUMED` | `forze_mock`, `forze_dst` and `forze_load` report no legs. `forze_sqlite`, `forze_localfs` and `forze_kms/local` open no network leg. Neither group is judged. |
| 24 | `OPEN` | Whether `TransportPolicy` later folds into RFC 0100's `CryptoPolicy` as the transport requirement's classical floor, or stays a posture field beside it. Split out of row 21. Settled when RFC 0100's policy shape is built, by whether one home removes a second source of truth without making the floor depend on a crypto policy being wired. **Settled by row 32.** |
| 25 | `ASSUMED` | A guarded HTTP client judges every destination outside its admitted base URLs before the hop connects, through an httpx `request` event hook that also runs on each followed redirect. Such a destination is a leg built from its scheme and host and the client's transport facts, under the client's own target. A destination under an admitted base URL is not judged again, and `send` stays held to its base URL. This is a URL parse per hop, not a per-request judgment of the transport. |
| 26 | `ASSUMED` | **`TransportGuardDepKey` is bound by the runtime alone, from its posture; a guard the application registers is a configuration error.** Without a posture nothing is bound, and `transport_guard_of` returns `DEFAULT_TRANSPORT_GUARD`, which reports and never refuses. The posture stays the one source of the floor (row 21). Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-900 (Unit 76). |
| 27 | `ASSUMED` | **A finding is logged once per target and rule, exempt targets included.** An exemption stops the refusal, not the finding, and once per target would hide a second rule on the same target. Amends row 7. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-902 (Unit 76). |
| 28 | `ASSUMED` | **A client initialized outside a lifecycle step is judged under `<package>:<ClassName>`, and each other connect site has a fixed name under its package.** Examples are `forze_postgres:PostgresClient`, `forze_postgres:rotation_verify`, `forze_cli:schema` and `forze_identity:jwks`. A routed client's target is `<package>:<ClassName>` unless `transport_target` names one. Amends row 11. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-905 (Unit 76). **Amended by rows 34 and 40.** |
| 29 | `ASSUMED` | **Where the policy asks for a context and no transport is injected, an httpx client takes it as `verify`, which keeps the environment's proxies.** httpx builds its own transport and proxy mounts from it, so forze builds no transport and copies no mounts, and a leg's route never changes. Amends row 14. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-909 (Unit 76). |
| 30 | `ASSUMED` | **A Postgres leg under `sslmode=require` is reported with its hostname check off and its chain undetermined.** libpq verifies the chain under `require` when a root certificate file is present, which a leg read without I/O cannot know, so `require` is never a pass either way. Amends §6: "`require` is reported as `certificate verification off`". Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-915 (Unit 76). |
| 31 | `ASSUMED` | **The AWS KMS leg takes no policy context until a real handshake establishes a mechanism for one.** Under aiobotocore 2.25.1 a `connector_args` `ssl_context` raises `ValueError`, because aiobotocore also passes `ssl=`, so the leg says `policy_context=False` and a TLS 1.3 policy floor is `TLS floor below policy`. The P2 aiobotocore packages inherit the question. Amends §5.4's aiobotocore row, which says `AioConfig(connector_args={"ssl_context": …})`. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-922 (Unit 76). |
| 32 | `ASSUMED` | **`TransportPolicy` stays on `ProductionPosture.transport`; RFC 0112 maps transport into `CryptoEvidence` without moving the floor.** RFC 0100's `CryptoPolicy` shares no field with it and is wired through `CryptoDepsModule(required_crypto=…)`, which defaults to `None`. Folding the floor in would remove no second source of truth and would make the floor depend on a crypto policy being wired. Settles row 24. Accepted by the maintainer on 2026-12-07; see EXECUTION-LOG.md D-925 (Unit 76). |
| 33 | `ASSUMED` | **A Kafka leg is always a network leg, its host the first bootstrap server: the client reaches every broker the cluster advertises, so a loopback bootstrap is not local and no `LocalLeg` covers it.** Amends §5.4's aiokafka row. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1501 (Unit 89). |
| 34 | `ASSUMED` | **Each consumer a Kafka client creates is judged before it connects, under the client's target, by the latest guard the client was given; a pooled consumer is not judged again.** Extends row 28. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1502 (Unit 89). |
| 35 | `ASSUMED` | **A RabbitMQ leg takes the policy's context only where its `amqps` URL sets no TLS option but `no_verify_ssl=0`.** aiormq ignores them all once handed a context, so a URL that sets another keeps its own, and a TLS 1.3 policy floor is a finding there. Amends §5.4's aio-pika row and row 14. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1503 (Unit 89). |
| 36 | `ASSUMED` | **The S3, SQS and SageMaker legs take no policy context (row 31).** Their chain and hostname are verified unless botocore's `ca_bundle`, or else `REQUESTS_CA_BUNDLE`, is set but empty; a shared config file that cannot be read leaves both undetermined. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1504 (Unit 89). |
| 37 | `ASSUMED` | **A SageMaker `AioConfig` naming its own `http_session_cls` leaves the leg's chain and hostname undetermined.** Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1505 (Unit 89). |
| 38 | `ASSUMED` | **gcloud-aio takes forze's context through an `aiohttp` session forze builds, passes as `session` and closes; its token requests share it, still unjudged.** An emulator leg takes none. Settles §10's gcloud-aio context reachability and §5.4's "to be confirmed". Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1506 (Unit 89). |
| 39 | `ASSUMED` | **The Socket.IO backplane is judged on each connect, under `forze_socketio:FanoutRedisManager`, by a copy of the Redis reader kept identical to it (the import contracts keep `forze_socketio` from `forze_redis`).** `realtime_gateway_lifecycle_step` binds the runtime's guard and judges the leg at startup; without it the backplane reports only. Valkey and Sentinel URLs are undetermined. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1507 (Unit 89). |
| 40 | `ASSUMED` | **Each client a `DeferredS3Client` builds for a credential set is judged when it is built, under `forze_s3:DeferredS3Client`, by the guard of the scope whose call asked for it.** Extends row 28. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1509 (Unit 89). |

## 12. Phasing

- **P1, execution-ready:**
  - **Core:** the core value objects; the `ProductionPosture.transport` field; the runtime binding
    the guard; report mode; the routed base's `transport_leg` hook, defaulting to `transport not
    judged`.
  - **HTTP:** the httpx legs, including `HttpClient.initialize` and the routed client building a
    policy transport with the environment's proxy mounts when the policy asks for one; the
    destination hook (§5.2, row 25); the VK verifier's client; `PyJWKClient`; the
    `HttpDepsModule` startup step.
  - **Databases:** Postgres (with `forze_cli`, the rotation target's verification and the durable
    wake listener), Mongo (with its rotation target's verification), Redis.
  - **KMS:** AWS, GCP, YC, and Vault.
  - **Tests and docs:** the unit suites, the TLS peer harness, the Postgres, Redis and Mongo
    integration legs, the posture docs section, and the transport page.
- **P2:**
  - **Brokers:** RabbitMQ, Kafka (its consumers included), SQS.
  - **Storage:** S3 (its per-credential rebuild included), GCS.
  - **Also:** the Socket.IO backplane, through the Redis adapter; SageMaker. Each with its leg in
    the TLS peer harness.
- **P3:**
  - **Analytics, search and workflow:** BigQuery, Firestore, ClickHouse, Meilisearch, Neo4j,
    DuckDB, Temporal, Inngest.
  - **Also:** the OTLP exporter; the sandbox client's report.
- **P4:** `InboundTransportGuard` (§5.7). Rows 18 and 19 are settled here.
- **Release decision, not a phase:** making `enforce=True` the default (row 8).
- **Demand-gated:** the policy digest in routed fingerprints, when RFC 0108 changes a policy at
  runtime (row 15).
