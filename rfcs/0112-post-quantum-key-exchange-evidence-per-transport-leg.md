# RFC 0112 — Post-quantum key exchange evidence per transport leg

- **Status:** 🚧 In progress — P1 shipped (#1137): report-mode evidence per leg on every
  supported runtime, from probes of context-accepting legs and httpx's per-response reads, renewed
  by the `crypto.transport_reprobe` step. Strict enforcement (P2) works only on Python 3.15 linked
  against OpenSSL ≥3.5, and is opt-in per leg kind.
- **Scope:** Evidence, per outbound TLS leg, of which key-exchange group protected it, and
  enforcement of a hybrid group where the runtime and the driver allow it. It builds on RFC 0111's
  classical floor.
  - **Two statuses per leg:**
    - **hybrid key exchange**, which protects confidentiality against recording now and decrypting
      later;
    - **post-quantum authentication**, which concerns the certificate chain and the handshake
      signature.

    A third pair of facts is handled separately: resumption and 0-RTT.
  - **Where evidence comes from:** only a completed, verified TLS 1.3 handshake on a context whose
    group list forze explicitly restricted to permitted hybrid groups. A configured string never
    becomes `pass`, and neither do `get_groups()`, an OpenSSL version or response timing.
  - **Where evidence is recorded:** findings go into RFC 0100's `CryptoEvidence` and
    `CryptoFinding` with purpose `transport`, and refusals into RFC 0111's guard.
  - **The context:** RFC 0111's `TransportPolicy.client_context()` gains a group list.
    `TransportGuard` learns each leg's key-exchange requirement from RFC 0100's policy.
  - **What is not touched:** no new port and no change to any driver's TLS stack.
  - **Drivers that return `unknown`:** those whose handshake does not run on an `SSLContext` forze
    can hand them, namely libpq, gRPC C-core, the Temporal Rust core, the DuckDB extensions,
    redis-py, pymongo and clickhouse-connect. A strict policy refuses them, unless the deployment
    exempts a declared local gateway leg.

  Not covered: inbound TLS (forze does not terminate it), PQ certificate issuance, and changes to
  the deployment's runtime images, which are a coordination dependency.
- **Related:**
  - **RFCs:**
    [RFC 0111](0111-tls-on-every-outbound-leg-in-the-production-posture.md) (the floor, the leg,
    the guard);
    [RFC 0100](0100-purpose-scoped-suites-key-identities-and-crypto-assurance-in-the-production-posture.md)
    (purposes, suites, requirements, evidence, findings, presets);
    [RFC 0099](0099-crypto-call-site-census-and-inventory-export.md) (the inventory that exports
    evidence); [RFC 0098](0098-cryptographic-resilience-program.md) (the program and its release
    gates); [RFC 0108](0108-security-epoch-an-anti-rollback-floor-for-crypto-policy.md);
    [RFC 0101](0101-native-ml-kem-and-ml-dsa-primitives-and-the-cryptography-floor.md).
  - **Code:** [`client.py`](../src/forze_http/kernel/client/client.py) (`initialize`
    :347–353, where the httpx transport is injected);
    [AWS `key_management.py`](../src/forze_kms/aws/adapters/key_management.py) (:61–62,
    `GenerateDataKey`); [GCP `key_management.py`](../src/forze_kms/gcp/adapters/key_management.py)
    (:3, :63); [`value_objects.py`](../src/forze/application/contracts/crypto/value_objects.py)
    (`DataKey` :34); [`posture.py`](../src/forze/application/execution/posture.py);
    [`ci.yml`](../.github/workflows/ci.yml) :293 (the 3.13, 3.14 and 3.15 matrix).
  - **External:** [Python 3.15 `ssl`](https://docs.python.org/3.15/library/ssl.html) (seen
    2026-12-05); [RFC 10024](https://www.rfc-editor.org/rfc/rfc10024.html) (Standards Track,
    August 2026); [NIST IR 8547](https://csrc.nist.gov/pubs/ir/8547/final) (final, 2026-10-27).
- **Origin:** An outside proposal package on cryptographic resilience (2026-12-04), document F3
  §4, document F4 F-06 (its post-quantum part) with the F4 Transport gate, and the shared model §5
  runtime gate, adopted with RFCs 0098–0116.

---

## 1. Summary

Every TLS leg RFC 0111 admits gets a key-exchange finding. On Python 3.15 with OpenSSL ≥3.5, for a
driver that accepts forze's `SSLContext`, forze restricts the context's groups:
`set_groups("X25519MLKEM768")`. It then completes one probe handshake to the leg's endpoint on that
same context, sending no application bytes. That handshake is the evidence:
- it verified the chain and hostname;
- it negotiated a group from an enforced, hybrid-only list;
- `.group()` names the group.

The driver's own connections use the same context. Against a peer that cannot do the group, every
one of them fails at the handshake, before a credential is written.

The other legs report `unknown`, never `pass`, and say why. That covers 3.13 and 3.14, which can
neither name a hybrid group nor observe one, a driver with its own TLS stack, and a proxied leg. In
report mode, the first phase, nothing is refused. Each leg's finding is logged and exported, so a
deployment learns which legs would pass before it turns strict on. In strict mode, opt-in and on
3.15 only, a leg whose requirement is unmet is refused like any RFC 0111 finding.

PQ authentication is a separate status, and with classical certificate chains it reports `fail`.
No preset folds the two together.

## 2. Motivation

- **Key material crosses KMS legs.** AWS `GenerateDataKey` returns the plaintext data key over the
  KMS leg (`key_management.py:61–62`). The GCP adapter mints the data key locally and sends it over
  the KMS leg to be wrapped (`key_management.py:3`, `:63`). Every unwrap returns plaintext. AWS KMS
  `Encapsulate` returns a plaintext `SharedSecret`. So envelope encryption at rest protects nothing
  against an adversary who recorded the KMS leg, if that leg's key exchange is later broken. NIST
  IR 8547 (final, 2026-10-27) deprecates quantum-vulnerable key establishment after 2030 and
  disallows it after 2035. Data with a long retention life is exposed now, not in 2035.
- **The default negotiates hybrid groups silently, and falls back silently.** OpenSSL 3.5 builds
  offer X25519MLKEM768 by default. Against a classical-only peer they settle on X25519 and give no
  signal. A probe for this RFC, on 3.15.2 with OpenSSL 3.5.9, reproduced this through httpx 0.28.1
  (the transport `forze_http` uses). The default client against a classical-only server negotiated
  `x25519` and sent its `Authorization` header. The same client with `set_groups("X25519MLKEM768")`
  failed the handshake (`NO_SUITABLE_KEY_SHARE`), and the server received no application bytes.
- **Configuration is not evidence.** `SSLContext.get_groups()` returns the groups the build
  implements, not the ones configured. Its output was identical before and after `set_groups()`.
  The OpenSSL version says only what is possible. So the evidence this RFC can produce is narrow,
  and claiming more would be the "static quantum-safe badge" the shared model warns against.

## 3. Current state

**No group handling anywhere in `src/`.** A search for `set_groups`, `set_ecdh_curve`, `.group()`
and `session_reused` finds nothing. Only two call sites build an `SSLContext`:
- DuckDB's CA check (`forze_duckdb/kernel/client/routed_client.py:422`);
- the sandbox client (`forze_sandbox/container/kernel/client.py:343`).

Both use default groups. There is no evidence model either: RFC 0100 adds `CryptoEvidence`.

**Runtimes.** The interpreters below were run, each with its `ssl.OPENSSL_VERSION`. The sources are
`uv python list` and the system interpreter.

| Interpreter | `_ssl` linked OpenSSL | `set_groups` / `get_groups` / `.group()` | Can restrict groups to |
|---|---|---|---|
| CPython 3.13.5 (uv build) | 3.0.16 | no / no / no | one classical curve (`set_ecdh_curve`); no PQ at all |
| CPython 3.13.12 (uv download) | 3.5.5 | no / no / no | one classical curve |
| CPython 3.14.8 (uv), 3.14.10 (system) | 3.5.9 | no / no / no | one classical curve |
| CPython 3.15.2 (uv) | 3.5.9 | **yes / yes / yes** | any OpenSSL group list, hybrids included |

- **What 3.15 adds.** `SSLSocket.group()` and `SSLObject.group()` need OpenSSL 3.2+, and
  `get_groups()` needs 3.5+. 3.15 also adds `server_sigalg()` and `client_sigalg()`, which need
  OpenSSL 3.5.
- **3.13 and 3.14.** `set_ecdh_curve("X25519MLKEM768")` raises `ValueError: unknown elliptic curve
  name`. `set_ecdh_curve("prime256v1")` does restrict a client: the probe saw `secp256r1`,
  although the docs say it does not apply to clients.
- **The bundled cryptography library.** pyca bundles its own OpenSSL (4.0.3 or 4.1.1), which never
  matches `_ssl`. Transport evidence must name `_ssl`'s.
- **Support and CI.** forze supports 3.15 since 0.25.0. CI runs all three versions (`ci.yml:293`).
  Python 3.15 was released on 2026-10-09.

**Handshake probes.** Upstream probes on 127.0.0.1 over TLS 1.3 used raw sockets and `openssl
s_server`/`s_client`. This RFC added the httpx rows.

| Server | Client | Result |
|---|---|---|
| 3.15, default groups | 3.15 default | X25519MLKEM768, seen by both sides |
| 3.15, default groups | 3.15 `set_groups("SecP384r1MLKEM1024")` | **fails**: not in OpenSSL 3.5's default group list |
| 3.15, default groups | 3.13.5 (OpenSSL 3.0.16) default | x25519 |
| 3.15 `set_groups("X25519MLKEM768")` | 3.13.5 default | refused: `NO_SUITABLE_KEY_SHARE` |
| `s_server -groups X25519` | 3.15 `set_groups("X25519MLKEM768")` | **handshake fails before any application data** |
| `s_server -groups X25519` | 3.15 default | **silently X25519** |
| 3.15 hybrid-capable | httpx, default context | `X25519MLKEM768`, read from the response's `network_stream` → `get_extra_info("ssl_object").group()`; `server_sigalg() = ecdsa_secp256r1_sha256` |
| 3.15 `set_groups("X25519")` | httpx, default context | `x25519`; the server received the `Authorization` header |
| 3.15 `set_groups("X25519")` | httpx, `verify=` a context with `set_groups("X25519MLKEM768")` | handshake failure; the server received no application bytes |

**Which drivers accept a context forze builds.** This was read from the locked libraries'
signatures. "Accepts a context" means the handshake would run on an `SSLContext` forze built, so
`set_groups` on 3.15 reaches it.

| Stack | Accepts forze's `SSLContext` | Where |
|---|---|---|
| httpx (`forze_http`, `forze_inference/http`, identity httpx legs, Meilisearch SDK) | yes | `AsyncHTTPTransport(verify=ctx)`; Meilisearch `verify: bool \| SSLContext` |
| PyJWT `PyJWKClient` | yes | `ssl_context=` |
| aiobotocore (`forze_kms/aws`, `forze_s3`, `forze_sqs`, SageMaker) | yes | `AioConfig(connector_args={"ssl_context": …})` |
| aio-pika (`forze_rabbitmq`) | yes | `connect_robust(ssl_context=…)` |
| aiokafka (`forze_kafka`) | yes | `ssl_context=` |
| neo4j 6.4.1 | yes | `ssl_context=` with the plain `bolt`/`neo4j` schemes |
| gcloud-aio over aiohttp (`forze_gcs`, `forze_bigquery`) | through a forze-built session | not confirmed |
| hvac over requests (`forze_vault`) | through an adapter mounted on the session forze builds | not confirmed |
| redis-py 8.1.0 | **no**: options only (`ssl_ca_certs`, `ssl_min_version`, …) | — |
| pymongo 4.20.0 | **no**: options only (`tls*`) | — |
| clickhouse-connect 1.12.0 | **no**: `verify`, `ca_cert`, `tls_mode` | — |
| psycopg / bundled libpq 18 | **no**: libpq's own TLS and OpenSSL | — |
| gRPC C-core (`forze_firestore`, `forze_kms/gcp`, `forze_kms/yc`) | **no** | — |
| temporalio (Rust core) | **no**: `TLSConfig` takes roots and a client certificate | — |
| DuckDB extensions | **no** | — |
| inngest SDK, OTLP exporter | not established | — |

So the three databases RFC 0111 puts first, Postgres, Mongo and Redis, cannot give key-exchange
evidence on any runtime today.

### The package's claims, checked

| Claim (F3 §4, shared model §3) | Verdict |
|---|---|
| X25519MLKEM768 normally, "SecP384r1MLKEM1024 where compatible" | **Partial.** RFC 10024 marks X25519MLKEM768 *Recommended: Y*, and SecP256r1MLKEM768 and SecP384r1MLKEM1024 *Recommended: N*. SecP384r1MLKEM1024 is not in OpenSSL 3.5's default list, and a client offering only it failed against a default 3.15 server. A high profile that *requires* it fails against default peers. |
| "Python 3.15 introduces `SSLContext.set_groups()` and socket `.group()`; confirm exact API and OpenSSL" | Confirmed (above). `get_groups()` is not evidence of configuration. |
| "Python 3.13/3.14 lack that standardized interface" | Confirmed. They can restrict to one classical curve only, and cannot observe the group. uv's 3.13.5 build has no PQ at all (OpenSSL 3.0.16). |
| "PyCA wheel backend may differ from `_ssl`" | Confirmed: 4.0.3/4.1.1 against 3.0.16, 3.5.5 or 3.5.9. |
| "If explicit PQ-only group list is enforced … evidence can follow from successful verified handshake" | Confirmed, including through httpx with a custom context. The default configuration falls back silently. |
| "For HTTPX custom SSLContext, inspect transport internals and prove handshake before sending secrets" | httpx 0.28 takes the context as `verify=`; the negotiated group is readable per response through httpcore's `network_stream` extension. The injection point exists in `HttpClient.initialize` (:353), and RFC 0111 P1 wires it. |
| Kafka "librdkafka/aiokafka" | forze uses aiokafka, Python `ssl`, which accepts a context. librdkafka is not a forze dependency. |
| "Do not rely on response-time telemetry as sole enforcement" | Adopted: enforcement is the context's group list, not an after-the-fact check. |

## 4. Goals / Non-goals

**Goals**

- Every admitted TLS leg reports a key-exchange status: `pass`, `fail`, `unknown` or
  `not_applicable`. Each status comes with the facts behind it and the reason it is not `pass`.
- `pass` is reachable only by an enforced, verified handshake, and is never inferred.
- Key exchange and authentication are separate statuses, with resumption and 0-RTT handled on
  their own terms.
- Strict enforcement where Python 3.15 makes it possible. Honest `unknown` everywhere else.
- No probe and no connection writes application bytes before the leg's status is settled under a
  strict policy.
- One evidence model: RFC 0100's. One refusal path: RFC 0111's guard and the posture machinery.

**Non-goals**

- **Not a TLS stack.** No ctypes into OpenSSL on 3.13 or 3.14, no undocumented symbols, no global
  monkeypatching. A runtime that cannot enforce reports `unknown`.
- **Not inbound evidence.** TLS ends at the ASGI server or the gateway (RFC 0111 §5.7). forze sees
  no handshake there.
- **Not PQ certificates.** Issuing ML-DSA chains is the CA's and the deployment's. This RFC reports
  what the peer presented.
- **Not a claim about the future.** A hybrid group protects confidentiality against a future
  adversary only as long as at least one of its components holds. That is the claim a hybrid
  makes, and the docs make it in those words.

## 5. Design

### 5.1 Statuses per leg

| Status | Question | Can be `pass` when |
|---|---|---|
| `transport.kex` | Was this leg's key exchange a permitted hybrid group? | §5.2's rule holds |
| `transport.auth` | Did the peer authenticate with post-quantum signatures? | the handshake signature and every chain signature up to the trust anchor are ML-DSA (RFC 9881 identifiers). Demand-gated (§12, P3) |

Resumption and 0-RTT are limitations on a `kex` observation (§5.6), not statuses of their own.

A hybrid handshake over a classical chain is `kex: pass` and `auth: fail`. The httpx probe above
is exactly that: X25519MLKEM768 with `ecdsa_secp256r1_sha256`. RFC 0100's assurance model states
the same: TLS with hybrid key exchange and a classical certificate passes establishment and fails
strict PQ authentication.

### 5.2 What counts as `kex` evidence

`transport.kex` is `pass` only when all of the following hold for one handshake:

1. It ran on an `SSLContext` forze built for this leg, with `set_groups()` called with permitted
   hybrid groups only and no classical group in the list.
2. It completed with the certificate chain and the hostname verified, which is RFC 0111's floor.
3. It was TLS 1.3 (`version() == "TLSv1.3"`).
4. It was not resumed (`session_reused is False`).
5. If `.group()` was observed, the group is in the permitted list.

Each of the following yields at most `unknown`, never `pass`:
- a configured string;
- `get_groups()`;
- the linked OpenSSL version;
- an unenforced handshake that happened to negotiate a hybrid group;
- a probe of the endpoint with forze's context while the driver uses its own stack;
- response timing.

`fail` is reserved for observed facts, in report mode and strict alike:
- a verified TLS 1.3 handshake that negotiated a group outside the permitted list (a report-mode
  httpx leg that saw `x25519`): the record names the group, which RFC 0100 judges
  `suite_not_permitted`;
- a TLS 1.2 handshake: `verification="failed"`, judged `verification_failed`;
- an enforced probe the peer refused (`NO_SUITABLE_KEY_SHARE`): `verification="failed"` and no
  negotiated suite, which RFC 0100 judges `verification_failed`. The peer accepts no permitted
  group, so the leg's own handshakes cannot meet the requirement either.

**Every other non-pass state is `unknown`,** expressed with one of RFC 0100's closed `Limitation`
codes, any of which caps the finding at `unknown`:
- `not_enforced`: a handshake was observed, but not on an enforced hybrid-only list. That is a
  report-mode leg whose probe the endpoint accepted, or an unenforced handshake that happened to
  negotiate a hybrid group.
- `unobservable`: forze cannot see the handshake the leg's bytes take. That is a driver with its
  own TLS stack, a proxied leg, the upstream of a `LocalLeg` gateway, or a runtime that can neither
  set nor read groups (3.13, 3.14, or OpenSSL below 3.5).
- `not_verified`: something claims a group, but no completed, verified, unresumed TLS 1.3
  handshake confirms it. That is a configured string, `get_groups()`, the OpenSSL version,
  response timing, or a resumed session.

The cause stays readable without a fourth code: `implementation` names the stack,
`provider_version` the runtime, and `parameters["route"]` is `"proxied"` or `"local_gateway"` where
one applies.

`not_applicable` covers the legs RFC 0111 does not judge: they emit no transport record, so no
transport finding is made about them. A leg declared by a `LocalLeg` has no key exchange of its
own to judge on the local hop, so its one record describes the upstream: `unknown`,
`unobservable`.

The evidence record is RFC 0100's `CryptoEvidence`, filled as follows:

```python
CryptoEvidence(
    component="forze_kms:awskms_lifecycle",    # RFC 0111's TransportLeg.target, which already names the package
    purpose=CryptoPurpose.TRANSPORT,
    scope=CryptoScope.DEPLOYMENT,              # RFC 0100's path class; mapping below
    implementation="python-ssl",               # TransportLeg.stack
    provider_version="CPython 3.15.2; OpenSSL 3.5.9 29 Sep 2026",   # ssl.OPENSSL_VERSION, never pyca's
    configured_suite="x25519mlkem768",         # the enforced list, as suite ids; None when unenforced
    negotiated_suite="x25519mlkem768",         # from .group(); None when not observed
    level=EvidenceLevel.NEGOTIATED,            # observed on the live handshake
    verification="passed",                     # chain and hostname, TLS 1.3, not resumed
    observed_at=…, expires_at=…,               # row 12
    limitations=frozenset(),                   # empty on pass and on an observed fail; else {"not_enforced"}, {"unobservable"} or {"not_verified"}
    synthetic=False,                           # True only from forze_mock
)
```

**Scope per leg.** RFC 0100 defines no `CryptoScope` per leg kind, and this RFC adds none:

- every leg is `CryptoScope.DEPLOYMENT`;
- except a tenant-routed pool's leg, which is `CryptoScope.TENANT_STORAGE`;
- in every case `component` is the leg's `TransportLeg.target`, which RFC 0111 row 11 starts with
  a namespace naming the package (`forze_kms:…`, or `http_service:…` for a declared HTTP
  service), so RFC 0100's ledger, keyed by `(component, purpose)`, holds one record per target,
  folded from every source that observes it (below).

The record carries the leg target, never a tenant id, a credential or a URL path.

**Observations that share a target fold into one record.** RFC 0100's ledger holds one record
per `(component, purpose)`, and several sources can observe one target:
- each tenant client of a routed client;
- a leg's readiness probe and its per-response reads, in report mode (§5.5);
- each origin (scheme, host, port) past a base URL that RFC 0111 §5.2 puts under one client
  target.

So the guard keeps each source's latest observation in memory, keyed by source and never
exported. On every new observation it refolds all of them into the target's record, and the
least favourable fact wins:
- `verification` is `failed` if any source's was;
- `limitations` is the union of theirs;
- an expired observation stays in the fold, as `verification="not_run"` with limitation
  `not_verified`, until its source records again or goes away. A tenant client goes away when
  the routed client evicts it
  ([`routed_client.py`](../src/forze_http/kernel/client/routed_client.py) :39,
  `max_cached_tenants`; `evict_tenant` :101). A source that stopped handshaking therefore caps
  the record at `unknown` instead of dropping out of it;
- `negotiated_suite` is `None` once two sources are held, and `observed_suites` counts each
  source's negotiated suite, so RFC 0100 judges every one;
- `parameters` counts the sources by outcome: `sources_failed`, `sources_limited` (a limitation
  and no failure) and `sources_clean`;
- `expires_at` is the earliest among the unexpired observations.

One failing source therefore fails the target's finding, and one limited source caps it at
`unknown`; the counts say how many. An accepted probe never hides a classical group a response
observed: that failure stays in the fold until it expires. The guard tracks at most 256 origins
per client target (proposal); past that it adds none, and the record carries `not_verified`.
Refusals stay per tenant, at the guard, when that tenant's client is built (§5.6).

### 5.3 Runtime capability

| Runtime | Report mode | Strict mode |
|---|---|---|
| 3.15 with OpenSSL ≥3.5 | probe with an enforced hybrid-only context (§5.5), giving `fail` or `unknown` (`not_enforced`) per leg; `pass` needs strict | enforced contexts on the real connections; legs not `pass` are refused |
| 3.13 / 3.14 with OpenSSL ≥3.5 | `unknown`, limitation `unobservable`; the OpenSSL version is recorded as "opportunistic" | every strict leg is refused with `transport security undetermined`; strict mode is refused at startup on this runtime (row 3) |
| any with OpenSSL <3.5 | `unknown`, limitation `unobservable`; on 3.15 an observed classical group is `fail` | as above |

Capability is detected by operation, not by version string. The adapter calls `set_groups` on a
scratch context and catches the failure; a version check would trust a label. A distribution
build of 3.15 against an older OpenSSL then reports what it can actually do.

**The deployment's runtime images** decide which row applies. Shipping Python 3.15 linked to
OpenSSL ≥3.5 is a coordination dependency outside this repository (shared model §5, gate G1).
forze's part is to report the row in every evidence record, so the per-leg negotiation report that
gate asks for exists.

### 5.4 Driver capability: a context forze can reach, or `unknown`

RFC 0111's `TransportLeg.policy_context` and `stack` record whether the handshake runs on a context
forze built. The capability adapter of each driver that accepts a context (§3 table) passes
`TransportPolicy.client_context(groups=…)` when the leg has a key-exchange requirement. The new
keyword works like this:

```python
def client_context(self, *, driver_cafile: str | None, groups: Sequence[str] | None = None) -> ssl.SSLContext:
    """…RFC 0111's context, and when groups is given: set_groups(":".join(openssl_names(groups))),
    minimum_version = TLSv1_3. Raises configuration when this runtime cannot set groups — callers
    check capability first (§5.3)."""
```

A driver that does not accept a context gets `unknown` with limitation `unobservable`. RFC 0111
row 14 rules out the alternatives: no option in the driver's own stack is read as evidence, and no
global default is changed. Under a strict policy, such a leg has two ways forward:

1. Move to a driver or path that accepts a context, where one exists.
2. Route through a local gateway. The first hop becomes a loopback or Unix leg declared by RFC
   0111's `LocalLeg`, whose `attested_by` names the gateway and how its upstream group list is
   enforced. That upstream leg is outside forze's view, so its finding stays `unknown`, and a
   strict policy refuses it unless the posture exempts its target with a reason. The vetted gateway
   *is* the reviewed exemption. forze never turns a declaration into a `pass`.

### 5.5 The probe handshake

For a leg with a reachable context on a capable runtime, the adapter performs one probe when the
client or tenant client is created. The probe runs after RFC 0111's `admit`, and under strict
before the driver's first connection (below). Its steps:

1. It opens TCP to the leg's host and port. That is the address the driver will use, from the same
   settings RFC 0111 read.
2. It wraps the socket with **the same `SSLContext` object** the driver will use, with
   `server_hostname` set to the leg's host.
3. It completes the handshake, then reads `version()`, `group()`, `session_reused` and
   `server_sigalg()`.
4. It closes the connection. **It writes no application bytes.**

The probe's handshake is the evidence. The driver's connections carry the same enforcement, so a
connection that would negotiate otherwise fails at the handshake. One probe per pool, renewed as
row 12 says, is enough, and a probe per connection would cost a handshake for a fact the
enforcement already guarantees.

**Bounded, and blocking only under strict.** The probe's TCP connect and handshake share one
bound, `probe_timeout` (proposal, 5 seconds by default), apart from the driver's own timeouts.
- **In report mode** the probe is a background task the guard owns, cancelled at shutdown. Client
  creation never waits for it, and the driver may connect first, since report mode changes no
  handshake. A probe that times out or cannot connect records `unknown`, limitation
  `not_verified`, with `verification="not_run"`. It logs once, raises nothing and never holds up
  startup.
- **Under strict** (§5.6), client creation waits for the probe, within the same bound, before the
  driver's first connection, because only a `pass` admits the leg. A probe that times out or
  cannot connect is `unknown`, refused by §5.6's rules. For a routed tenant the refusal is not
  cached (RFC 0111 row 9).

**Client certificates.** The probe presents whatever client certificate is loaded on that context.
Where a driver hands its certificate to the peer some other way, a peer that requires one refuses
the probe; that leg is `unknown`, `unobservable`, never `fail`.

**In report mode** the driver keeps its default context. RFC 0111 row 14 says no handshake changes
in report mode, and this RFC does not break that. The probe then uses a separate enforced
hybrid-only context, and records whether the endpoint *accepts* the permitted groups. An accepted
probe gives `unknown`, limitation `not_enforced`, with the negotiated group as the readiness fact.
A refused probe gives `fail` (§5.2), and is logged and refuses nothing. That is the per-leg report
a deployment needs before turning strict on.

**httpx legs** can also read the negotiated group per response:
`response.extensions["network_stream"].get_extra_info("ssl_object").group()`. In report mode the
group read this way gives an observed `fail` when a leg actually negotiated a classical group. In
strict mode it is a cross-check. This is telemetry and never the enforcement. A response on a
pooled connection is not a new handshake, so reading it renews no evidence (row 12). The probe
and the responses are separate sources of the leg's record (§5.2), so a probe the endpoint
accepts later never replaces a classical group a response observed.

**A proxied leg** is reported `unknown` with limitation `unobservable`. That covers httpx with
environment proxies and an aiobotocore proxy setting. The probe opens TCP to the endpoint
directly, so it cannot follow the driver's route, and the leg it would measure is not the leg the
bytes take. A strict leg keeps its proxy: where forze builds the httpx transport, RFC 0111 §5.4
carries the environment's proxies into it, so its connections take the proxy, on the enforced
context through the CONNECT tunnel, and never go direct. Its status stays `unknown`, so a strict
policy refuses it unless the posture exempts its target. The proxy as a declared first hop (RFC
0111 §5.3) is the reviewed way through. Proxy support in the probe is demand-gated.

**The probe sends no credentials, by construction.** It writes no application bytes: no HTTP
request, no SASL exchange, no database startup packet. A peer that rejects the enforced groups ends
the handshake before the driver ever connects.

### 5.6 Strict legs

A leg is strict when RFC 0100's policy puts a transport requirement on it and marks
`unknown` as refused for that path. A requirement selects legs by RFC 0100's `component_prefix`
over `TransportLeg.target`: `None` covers every leg, `"forze_postgres:"` every Postgres leg,
`"http_service:"` every declared HTTP service's leg, static or tenant-routed, and a full target
one leg. The namespaces are RFC 0111 row 11's: `forze_http`'s client-level legs (destinations past
a base URL, a routed client the app registers itself) are `"forze_http:"`, so all of its legs take
two requirements. RFC 0100 has no selector by leg kind, and this RFC adds none; a kind that spans
packages is one requirement per namespace.

**A requirement binds per transport.** RFC 0111's static services share one `HttpClient`
([`factories.py`](../src/forze_http/execution/deps/factories.py) :57–60), and one transport holds
one context. That context cannot enforce two group lists, and merging them would let a service
negotiate a group outside its own requirement. So each static service that a strict requirement
selects gets its own client and transport, holding that requirement's list; the services no
strict requirement selects keep the shared client. A tenant-routed service already has its own
client (RFC 0111 row 11). A requirement on `"forze_http:"` sets the shared client's own context,
so every service still on it handshakes under that list too, and its evidence says so.

A strict leg on a capable runtime gets:

- **An enforced group list.** Permitted hybrid suites only (§5.7), set on the real connections'
  context.
- **TLS 1.3 as its floor.** Its evidence is defined for TLS 1.3 handshakes, and a TLS 1.2 handshake
  is a `fail`. This overrides RFC 0111's 1.2 default for that leg only.
- **No resumption.** forze never hands a saved session to a strict context, and a probe or
  observation that reports `session_reused` is not evidence (§5.2 (4), `not_verified`). RFC 0111
  records the stack of every other leg. A stack that might resume on its own reports `unknown`,
  `unobservable`, under strict.
- **No 0-RTT.** Python's `ssl` module has no early-data API, checked on 3.15.2, so `_ssl` legs
  cannot send 0-RTT data: `not_applicable`. On other stacks 0-RTT is unknown, and those legs are
  already `unknown` by §5.4.
- **A refusal on anything but `pass`.** RFC 0111's guard refuses such a leg with
  `core.transport.refused` and the rule `key exchange requirement unmet`, naming the target only.
  For a routed tenant this happens when its client is built.

**Strict follows RFC 0111's gate.** A strict requirement takes effect only where RFC 0111's guard
refuses: in production, with `TransportPolicy.enforce=True`, for a target not exempt. Elsewhere the
leg is handled as in report mode, with no enforced group list and nothing refused, so RFC 0111 row
14's "no handshake change unless the policy asks" holds.

**Strict without a capable runtime is refused at startup,** under the same gate. It would refuse
every leg anyway, and the refusal names the runtime: "strict transport key exchange needs Python
≥3.15 with OpenSSL ≥3.5". This is better than a runtime that boots and refuses each call.

### 5.7 Suites, groups and presets

Transport suite ids are RFC 0100's names, catalogued in its P1 with the common classical groups,
so an observed catalogued classical group is judged `suite_not_permitted`. A group outside the
catalogue (X448, secp521r1, an ffdhe group) is `unknown_suite`, which no preset permits; a
release adds a group by giving it a code. The mapping to
OpenSSL group names is a closed table in code, and an unknown id is refused (RFC 0100):

| Suite id | OpenSSL group | RFC 10024 | In OpenSSL 3.5 defaults |
|---|---|---|---|
| `x25519mlkem768` | `X25519MLKEM768` | Recommended: Y | yes |
| `secp256r1mlkem768` | `SecP256r1MLKEM768` | Recommended: N | — (not checked) |
| `secp384r1mlkem1024` | `SecP384r1MLKEM1024` | Recommended: N | **no** |
| `x25519`, `secp256r1`, `secp384r1` | classical | — | yes; never permitted by a hybrid requirement |

RFC 0100 owns the presets. This RFC proposes their transport content:
- **`PQ_STANDARD`:** permits `x25519mlkem768`.
- **`PQ_HIGH`:** permits `x25519mlkem768` and `secp384r1mlkem1024`, and requires neither alone. A
  leg may narrow to `secp384r1mlkem1024` by naming its target, once its report-mode probe shows the
  peer accepts it. A preset that required it everywhere would fail against default peers (§3).
- **`COMPATIBLE`:** reports and refuses nothing.

No preset requires `transport.auth` (row 13).

### 5.8 What is not transport evidence

- **AWS SigV4** is an HMAC-SHA256 request signature: RFC 0100 purpose `mac`. Its secret key never
  crosses the wire, it gives no confidentiality, and it neither satisfies nor weakens a transport
  requirement. A KMS leg's confidentiality is its TLS key exchange, as for any other leg.
- **Payload encryption above TLS**, such as an encrypted outbox payload, protects what it covers
  whatever the leg. It does not make the leg's other bytes (headers, credentials, query text)
  confidential, and it is not evidence for `transport.kex`.

### 5.9 Where findings go, and pools

**Where the parts go.**
- **Evidence:** runtime records go to RFC 0100's evidence ledger (`CryptoEvidenceLedgerPort.record`,
  which caps each at `evidence_ttl`); this RFC is its first runtime reporter.
- **Findings:** each requirement's `CryptoFinding` surfaces through RFC 0100's use of the posture
  machinery.
- **Connection-time refusals:** go through RFC 0111's guard.
- **Export:** RFC 0099's inventory exports evidence with the same rules: no secrets, and no tenant
  id that forze holds. A leg target, like a route name, goes out as the application wrote it
  (RFC 0099 §5.6).

**How the guard learns requirements.** `TransportGuard` learns each leg's key-exchange requirement
from `CryptoPolicyDepKey` when one is bound. When none is bound, there is no requirement, and
evidence is still recorded in report mode.

**Pools.** The policy, and with it each leg's group requirement, is fixed for the process (RFC 0111
§5.5). The leg's group requirement joins RFC 0111's routed-pool policy digest when that digest
lands, demand-gated on a runtime policy change (RFC 0108). Evidence lifetime follows row 12:
renewed on each newly completed, verified handshake the driver reports, and re-probed after half
of `evidence_ttl` without one, so a healthy strict leg's evidence never expires. For httpx the
signal is httpcore's `trace` request extension, whose `connection.start_tls.complete` event fires
once per new TLS connection (httpcore 1.0.9 `_async/connection.py:155`); elsewhere it is a
driver's connection hook where one exists. A response served on a pooled connection renews
nothing. Connections that already exist on an enforced context stay bound by it, so expiry never
needs to break them.

**What runs the re-probe.** One `BackgroundLoopControl` (`execution/background/loop.py:39`),
owned by `TransportGuard` and run by a `crypto.transport_reprobe` lifecycle step: started at
startup, stopped at shutdown. It ticks every quarter of `evidence_ttl` and re-probes each
deployment-scoped leg whose last recorded handshake is older than half of it. The cost is at
most one handshake per leg per 7.5 minutes at the default TTL, and none for a leg that keeps
opening connections. A tenant-routed pool's leg is not re-probed: an idle tenant's evidence ages
into `expired`, and its next new connection, on the same enforced context, records fresh
evidence. So probe cost grows with legs, never with tenants.

### Alternatives considered

- **Infer `pass` from OpenSSL ≥3.5 and default groups.** Most handshakes would indeed be hybrid. But
  OpenSSL falls back silently, and an inference cannot tell the two cases apart. That is the exact
  failure the shared model's "unknown is not pass" invariant exists to stop.
- **ctypes into `SSL_CTX_set1_groups_list` on 3.13 and 3.14.** It would give enforcement two
  releases early. It relies on undocumented symbols of whatever OpenSSL `_ssl` linked, and it breaks
  on a distribution build. It is exactly the "native symbols" path F3 rules out. 3.15 is out now.
- **Probe per connection.** It is the strongest observation. But it doubles every handshake, for a
  fact the enforced context already guarantees per connection. One probe per pool plus enforcement
  on every connection gives the same guarantee.
- **Measure the endpoint with forze's context and credit the driver.** That would let a deployment
  turn strict on with redis-py, pymongo and libpq. It records what the endpoint can do, not what the
  driver negotiates, so it stays a readiness fact on an `unknown` finding.
- **One combined "PQ transport" status.** Simpler to show. It hides that certificate chains are
  classical everywhere today, so a combined status would either always fail or quietly ignore
  authentication.

## 6. Tests

Mapped to the F4 **Transport**, **Load** and **Dependency/runtime** gates. The hybrid legs need
3.15 and run on the CI 3.15 leg (`ci.yml:293`). On 3.13 and 3.14 they are skipped, and a skip is
reported as a skip, not a pass.

- **TLS peers (3.15, in-process).** These use RFC 0111's `tests/support/tls_peer.py`, with group
  control added. Each case runs once per context-accepting driver in phase (httpx and
  `PyJWKClient` in P1; aiobotocore, aio-pika and aiokafka in P2):
  - **hybrid only** (`set_groups("X25519MLKEM768")`): the strict client gives `pass`, with
    `negotiated_suite` recorded;
  - **classical only** (`set_groups("X25519")`): the strict client's handshake fails, and the peer
    received zero application bytes and never the canary credential. The report-mode client
    records `fail` (its probe was refused) and connects;
  - **TLS 1.2 only:** strict refused; report records `fail`;
  - **wrong hostname** and **untrusted CA:** refused by RFC 0111's floor before any status;
  - **`SecP384r1MLKEM1024`-only client against a default server:** fails, which pins the preset
    rule in §5.7.
- **Actual group.** `negotiated_suite` equals the peer's `group()` on every passing case. An
  enforced list with two hybrids against a peer offering one records the one.
- **No secret on a negative peer.** Each request carries a canary credential. Every negative peer
  asserts it never received the canary, and in strict mode that it never received any bytes after
  the handshake.
- **Resumption.** A peer issues tickets, and a client deliberately reusing a session is observed as
  `session_reused`. Its observation is not evidence, and a strict context never reuses.
- **Proxy split legs.** An httpx leg with an environment proxy is `unknown`, limitation
  `unobservable`, with `route: "proxied"`; under strict its connections still reach the peer through
  the proxy, never direct, and it is refused unless exempted. A `LocalLeg` first hop to a local
  TLS-terminating gateway is recorded once, for its upstream: `unknown`, `unobservable`, until it is
  exempted.
- **Limitations cap.** A report-mode record with a hybrid `negotiated_suite`, `verification` passed
  and `not_enforced` is `unknown`, never `pass`; each of the three codes is asserted on the leg
  that produces it.
- **Evidence lifetime.** On a fake clock, a strict leg with steady new handshakes keeps current
  evidence past `evidence_ttl`; an idle one is re-probed at half of it; one whose re-probe fails
  ages into `unknown`. A leg serving many responses over one pooled connection is re-probed at
  half of `evidence_ttl`, not renewed by its responses.
- **Probe bound.** A peer accepts TCP and never answers the ClientHello. In report mode the client
  is created at once, and the leg records `unknown`, `not_verified`, within `probe_timeout`. Under
  strict, creation is refused within the bound.
- **Folded record.** Two tenants of one routed client, one `pass` and one refused probe, give one
  record for the target: `verification` failed, `sources_failed` 1 and `sources_clean` 1, and no
  tenant id. With the order of the observations reversed, the record is the same. When one
  tenant's observation expires and the other records again, the record is `unknown`,
  `not_verified`, until the first records again or is evicted. In report mode a response that
  negotiated `x25519` and a later accepted probe give `fail` until the response's observation
  expires. Two origins under one client target, one refused probe and one accepted, give `fail`.
- **Per-transport lists.** Two static services under strict requirements with different lists
  handshake on two contexts, each offering only its own list, and a service under no requirement
  keeps the shared client.
- **Selection.** A requirement with `component_prefix="http_service:"` selects a static and a
  tenant-routed HTTP service's leg, and an existing `Exempt("http_service:<name>")` still exempts
  both RFC 0111's floor and the module finding.
- **Gate.** A strict requirement with RFC 0111's `enforce=False`, or outside production, changes no
  handshake and refuses nothing.
- **Runtime capability (all three versions).** On 3.13 and 3.14: `unknown`, limitation
  `unobservable`, and strict mode is refused at startup with the runtime named. A
  monkeypatched context whose `set_groups` raises is detected by operation.
- **Driver capability.** For redis-py, pymongo, psycopg and the gRPC clients: `unknown`, limitation
  `unobservable`, and refused under strict unless exempted.
- **Evidence shape.** `provider_version` names `_ssl`'s OpenSSL, not pyca's. Records carry no
  tenant id, credential or path. `synthetic=True` appears only from `forze_mock`, and a strict
  policy refuses synthetic evidence (RFC 0100).
- **Load (perf, measure only).** A `tests/perf` benchmark of handshake latency and connections per
  second, classical against `X25519MLKEM768`, on 3.15. p50, p95 and p99 are recorded, and no
  threshold is set until a baseline exists (F4 performance baseline).
- **Not tested:** live cloud endpoints' group support. That is the report-mode output in a real
  deployment, not a unit fact, and a scheduled job with real credentials is RFC 0098's Cross-provider
  gate.

## 7. Docs

- **The transport page from RFC 0111** (`running-in-prod/transport-security.md`) gains a
  post-quantum section with:
  - the two statuses;
  - the evidence rule in one sentence ("only an enforced, verified handshake");
  - the runtime table;
  - the driver table, with the plain statement that Postgres, Mongo and Redis legs report `unknown`
    today;
  - the local-gateway path and why it is an exemption.
- **Wording that must hold:**
  - "hybrid key exchange protects this leg's confidentiality against a recording, as long as one of
    its components holds";
  - "the certificate chain is classical";
  - never "quantum-proof" or "quantum-safe transport".

  An ML-KEM implementation is not FIPS validation. The page says so if it mentions FIPS at all.
- **[Encryption matrix](../pages/docs/reference/encryption-matrix.md).** A note that a data key
  crosses the KMS leg, so that leg's key exchange belongs to the at-rest story.
- **The [KMS](../pages/docs/integrations/kms.md) page** gets one paragraph on the same point, per
  backend.
- **`CHANGELOG.md`**, per phase.

## 8. Out of scope

- **Inbound TLS evidence.** forze does not terminate TLS. A gateway's own report is the
  deployment's.
- **`transport.auth` evaluation beyond the handshake signature.** Reading the verified chain's
  signature algorithms and requiring ML-DSA chains is P3, demand-gated. It waits until a deployment
  has an ML-DSA chain to verify. Whether `_ssl` with OpenSSL 3.5 verifies one is a P3 probe, not an
  assumption.
- **Group enforcement for drivers with their own TLS stacks.** libpq, gRPC C-core, the Temporal
  Rust core and DuckDB stay `unknown` until a stack exposes group selection. Then the leg moves to
  the context path, a per-driver change.
- **Proxy-aware probing.** Demand-gated (§5.5).
- **Pure ML-KEM groups** (draft-ietf-tls-mlkem, in the RFC Editor queue). They are not an RFC.
  Hybrids are what RFC 10024 standardizes.
- **Runtime images and their OpenSSL builds.** The deployment's runtime images are a coordination
  dependency, not work in this repository.

## 9. Risks

- **Read as "forze is quantum-safe".** The status is per leg, per handshake, and says nothing
  about authentication. Mitigation: two statuses, no aggregate score (RFC 0100), and the §7
  wording.
- **Strict refuses the databases.** Postgres, Mongo and Redis legs are `unknown` on every runtime.
  A deployment that turns strict on for `database` legs refuses them all. That is intended, because
  nothing can show their group, and it is still a surprise. Mitigation: report mode shows it
  first. The docs name the local-gateway exemption as the path, with the reason that its upstream
  stays unverified by forze.
- **Probe cost and noise.** One extra handshake per pool and tenant client, and in report mode one
  per leg at startup. Accepted. The probe is one handshake with no application bytes; the Load gate
  measures it.
- **Probe and driver disagree.** A load balancer may route the probe and the driver to different
  backends. Under enforcement that is harmless, since a backend without the group fails at the
  handshake. In report mode the readiness fact can be stale, and `expires_at` bounds that.
- **3.15-only enforcement narrows who can be strict.** Accepted: a strict claim on a runtime that
  cannot enforce would be false.
- **Silent capability loss.** A redeploy onto an image with an older OpenSSL turns strict legs
  into startup refusals, and report-mode legs into `unknown`, which is the fail-closed direction.
  The capability probe is by operation, so a mislabelled build is caught.

## 10. Unresolved questions

- **Whether any preset requires `transport.auth`** (row 13). Settled by RFC 0100, once an ML-DSA
  chain can be verified on `_ssl` (P3).
- **Context reachability for gcloud-aio, hvac, the inngest SDK and the OTLP exporter** (row 14).
  Settled per driver by a handshake test in its phase; unconfirmed means `unknown`.
- **When strict transport becomes a default for new deployments** (row 15). A release decision.
- **Whether `secp256r1mlkem768` belongs in `PQ_STANDARD`** (row 20). Settled with RFC 0100 by
  whether any target deployment's peer needs it.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | `transport.kex` is `pass` only from one TLS 1.3 handshake that completed, verified chain and hostname, was not resumed, and ran on a context whose group list forze set to permitted hybrid groups only; an observed group must also be permitted. Nothing else can make a leg `pass`: no configured string, `get_groups()` output, OpenSSL version, unenforced handshake, endpoint-only probe or response timing; each of those records a `Limitation`, which RFC 0100 row 37 caps at `unknown`. Locked because RFC 0100's presets and the inventory treat `pass` as proof, and OpenSSL 3.5 falls back to classical silently. |
| 2 | `LOCKED` | Hybrid key exchange (`transport.kex`) and post-quantum authentication (`transport.auth`) are separate statuses, never combined. A hybrid handshake over a classical chain is `kex: pass` and `auth: fail`. Locked because RFC 0100's requirements address them separately, and chains are classical everywhere today. |
| 3 | `ASSUMED` | Strict enforcement is available only where `SSLContext.set_groups` works, which means Python 3.15 linked to OpenSSL ≥3.5, detected by operation. On 3.13 and 3.14 the status is `unknown`, limitation `unobservable`, and strict mode is refused at startup with the runtime named. No ctypes, no undocumented symbols, no global monkeypatching. |
| 4 | `ASSUMED` | A driver whose handshake does not run on a context forze built reports `unknown` (limitation `unobservable`). That covers libpq, gRPC C-core, the Temporal Rust core, DuckDB, redis-py, pymongo and clickhouse-connect. A strict policy refuses it, unless the posture exempts its target. The intended case for an exemption is a local gateway leg declared by RFC 0111's `LocalLeg`. A declaration is never turned into `pass`. |
| 5 | `ASSUMED` | Evidence comes from one probe handshake per pool or tenant client, renewed as row 12 says. The probe uses the same `SSLContext` object the driver will use, after RFC 0111's `admit` (and under strict before the driver's first connection, row 21), and writes no application bytes. httpx legs also read `.group()` per response as telemetry, never as enforcement. A probe per connection would double handshakes for a fact the enforced context already guarantees. |
| 6 | `ASSUMED` | Strict legs pin TLS 1.3, are never handed a saved session, and treat a `session_reused` observation as non-evidence. `_ssl` legs cannot send 0-RTT (no early-data API in the `ssl` module, checked on 3.15.2), so 0-RTT is `not_applicable` there; on any other stack it is unknown. |
| 7 | `ASSUMED` | Report mode leaves the driver's default handshake alone, keeping RFC 0111 row 14, and probes with a separate enforced hybrid-only context to record whether the endpoint accepts the permitted groups. An accepted probe is `unknown`, limitation `not_enforced`, with the negotiated group as the readiness fact; a refused probe is an observed `fail`. Neither refuses anything in report mode. Every non-pass state other than an observed `fail` is `unknown` with one of RFC 0100's `Limitation` codes (`not_enforced`, `unobservable`, `not_verified`), which cap the finding at `unknown`. |
| 8 | `ASSUMED` | Proposed transport content for RFC 0100's presets: `PQ_STANDARD` permits `x25519mlkem768`; `PQ_HIGH` permits `x25519mlkem768` and `secp384r1mlkem1024` and requires neither alone; `COMPATIBLE` refuses nothing. A leg may narrow to `secp384r1mlkem1024` by target once its probe shows the peer accepts it. Requiring it by preset would fail against default peers: it is *Recommended: N* and absent from OpenSSL 3.5's defaults. |
| 9 | `ASSUMED` | Suite ids map to OpenSSL group names through a closed table in code. Unknown ids are refused, and classical groups are never in a hybrid requirement's enforced list. |
| 10 | `ASSUMED` | Evidence names the TLS stack that ran the handshake and, for `_ssl`, `ssl.OPENSSL_VERSION`. The OpenSSL bundled with pyca never appears in transport evidence, because it never matches `_ssl`'s. |
| 11 | `ASSUMED` | An evidence record carries the leg target, never a tenant id, credential or URL path, as RFC 0099's export rules require. Every source that observes a target shares its one record: a routed client's tenant clients, a leg's probe and its per-response reads, and each origin under one client target. The record is refolded on every new observation so the least favourable fact wins (any failure fails it, any limitation caps it), with counts per outcome in `parameters`. An expired observation stays in the fold as `not_verified` until its source records again or goes away (§5.2). Its target's HTTP namespace follows RFC 0111 row 11 (`http_service:` for a declared service), and a requirement selects by it (§5.6). |
| 12 | `ASSUMED` | A leg's evidence is re-recorded only on a newly completed, verified handshake the driver reports (for httpx, httpcore's `trace` event `connection.start_tls.complete`; elsewhere a driver's connection hook where one exists); a response on a pooled connection renews nothing. A leg with no recorded handshake for half of RFC 0100's `evidence_ttl` is re-probed on the same context, with no application bytes, by one `BackgroundLoopControl` the `TransportGuard` owns (deployment-scoped legs only; an idle tenant-routed leg ages into `expired` and renews on its next connection). A healthy strict leg's evidence therefore never expires, while a leg that stops completing handshakes ages into `unknown`/`expired` within one TTL. RFC 0100 row 20's 15-minute cap stays. Connections on an enforced context stay bound by it, so expiry never has to break them. **Amended by rows 26, 27 and 33.** |
| 13 | `OPEN` | Whether any RFC 0100 preset ever requires `transport.auth`. Settled by RFC 0100 once an ML-DSA chain can be verified on `_ssl` (a P3 probe) and a deployment has one to verify. Until then no preset requires it. |
| 14 | `OPEN` | Whether gcloud-aio (through a forze-built aiohttp session), hvac (through an adapter on forze's requests session), the inngest SDK and the OTLP exporter can carry forze's context. Settled per driver by a real handshake test in its phase. An unconfirmed driver is `unknown`. |
| 15 | `OPEN` | When strict transport key exchange becomes a default for new deployments. This is a release decision under the shared model §7, taken after report-mode data from the deployments' runtime images. |
| 16 | `ASSUMED` | One evidence model and one refusal path. Records are RFC 0100's `CryptoEvidence` with purpose `transport`, recorded in its evidence ledger. Findings go through RFC 0100's posture integration. Connection-time refusals go through RFC 0111's guard with `core.transport.refused` and the rule `key exchange requirement unmet`, so a strict requirement refuses only where that guard does: in production, with `enforce=True`, for a target not exempt. The requirement comes from `CryptoPolicyDepKey` when bound. |
| 17 | `ASSUMED` | AWS SigV4 is classified as RFC 0100 purpose `mac`, not transport. It neither satisfies nor weakens a transport requirement, and a KMS leg's confidentiality is judged by its TLS key exchange like any other leg's. |
| 18 | `ASSUMED` | Proxied legs report `unknown` (limitation `unobservable`), because the probe cannot follow the driver's route. A strict leg keeps its proxy, carried into the forze-built transport by RFC 0111 §5.4, so it never connects direct, and it stays refused unless exempted. A proxy becomes judgeable as a declared first hop. Proxy-aware probing is demand-gated. |
| 19 | `ASSUMED` | A leg's group requirement joins RFC 0111's routed-pool policy digest when that digest lands, demand-gated on a runtime policy change (RFC 0108); until then the requirement, like the policy, is fixed for the process. |
| 20 | `OPEN` | Whether `secp256r1mlkem768` (*Recommended: N* in RFC 10024, not checked against OpenSSL 3.5's defaults) joins `PQ_STANDARD`. RFC 0100 row 35 owns the preset; settled there by a deployment whose peers need a P-256 hybrid. Until then no preset permits it. |
| 21 | `ASSUMED` | The probe's connect and handshake share one bound, `probe_timeout` (proposal, 5 seconds), apart from the driver's timeouts. In report mode it runs in the background: client creation never waits, and a timed-out or unreachable probe records `unknown`, limitation `not_verified`, raising nothing. Under strict, creation waits for it within the bound, and a probe that does not complete is `unknown`, refused by §5.6. |
| 22 | `ASSUMED` | A group list binds per transport. Each static HTTP service a strict requirement selects gets its own client and transport with that requirement's list; the rest keep the shared client, and two requirements are never merged into one context. A requirement on `"forze_http:"` sets the shared client's context, so every service still on it handshakes under that list (§5.6). |
| 23 | `ASSUMED` | **Transport key-exchange evidence is recorded only where the runtime binds a guard (a posture, RFC 0111 row 26) and a ledger (a crypto policy, RFC 0100 row 52).** Without either, nothing is probed or recorded. Amends §5.9. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1150 (Unit 82). |
| 24 | `ASSUMED` | **Until a real handshake establishes a context mechanism for aiobotocore (RFC 0111 row 31), the AWS KMS leg reports `unknown`, limitation `unobservable`, and is not probed.** Vault's hvac leg, unconfirmed under row 14, reports the same. Amends §12 P1's list. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1151 (Unit 82). |
| 25 | `ASSUMED` | **`TransportLeg.accepts_context` says whether the driver's handshake can run on a context forze builds; only such a leg is probed.** `TransportLeg.port` is the port the probe opens. Amends §5.4 and §5.5. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1152 (Unit 82). **Amended by row 35.** |
| 26 | `ASSUMED` | **In report mode each probe runs in a daemon thread of its own and is never cancelled.** `probe_timeout` bounds its connect and handshake, not the name lookup before them. Shutdown stops the loop and waits for probes in flight within one `PROBE_TIMEOUT` (5 seconds), then returns, leaving a probe still running to its thread. The idle re-probe loop is a runtime lifecycle step, `crypto.transport_reprobe`, added with the guard's evidence. Amends §5.5 and row 12. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1153 and D-1166 (Unit 82). |
| 27 | `ASSUMED` | **In report mode each source is renewed by its own age: a probe is re-probed, and an unobservable record re-recorded, at half `evidence_ttl`; a tenant-routed source is not.** httpx reports each new connection once, as of the first response the client observes on it. That time follows the handshake by the response's latency, or by longer for a connection opened before the client held a guard that records evidence; reading the handshake's own time is P2. Amends row 12 for P1. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1154 (Unit 82). |
| 28 | `ASSUMED` | **An observation of a fresh TLS 1.3 handshake forze did not hold to a group list carries `not_enforced` whatever group it names; an observed classical group still fails a hybrid requirement by suite.** A resumed handshake is `not_run`, `not_verified`, and one below TLS 1.3 is `failed` with no limitation. Amends §5.2's record sketch. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1155 and D-1166 (Unit 82). |
| 29 | `ASSUMED` | **RFC 0099's inventory exports the transport records a ledger holds at freeze; the command's own freeze holds none, and a live export waits for RFC 0099 P3.** Amends §12 P1's export clause. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1159 (Unit 82). |
| 30 | `ASSUMED` | **A report-mode probe records `fail` only for a handshake refusal meaning no shared group or no TLS 1.3.** A verification failure, any other error, or a context that cannot be built records `unknown`, `not_verified`. Amends §5.5. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1160 (Unit 82). |
| 31 | `ASSUMED` | **The re-probe step is best effort and stays out of `requires_long_running`, so a SERVERLESS runtime keeps it.** P2 revisits it: there, an enforced leg refuses on an expired record, and on a frozen host its record will expire between invocations. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1162 (Unit 82). |
| 32 | `ASSUMED` | **A client's connections to one origin are folded by outcome: no later handshake hides a weaker one observed within the evidence TTL.** Amends §5.2, where "keeps each source's latest observation" let a later handshake hide a weaker one. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1163 (Unit 82). |
| 33 | `ASSUMED` | **A record lapses with its first live source, and renewal folds it again then, tenant targets included, so an expired source reads `not_verified` and its target stays visible.** Amends row 12. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1164 (Unit 82). |
| 34 | `ASSUMED` | **A probe's context starts from the leg driver's own default context, unless the policy names a CA file.** Amends §5.4. Accepted by the maintainer on 2026-12-08; see EXECUTION-LOG.md D-1165 (Unit 82). |
| 35 | `ASSUMED` | **A leg says `accepts_context=False` where a probe's context would not be the client's: verification off, an anchor of the client's own beside the policy's `ca_file`, or an emulator.** Extends row 25. Accepted by the maintainer on 2026-12-10; see EXECUTION-LOG.md D-1508 (Unit 89). |

## 12. Phasing

Every phase depends on RFC 0111 P1, for the leg, the guard and the policy-built contexts. P1 also
depends on RFC 0100 P1: the evidence types, the transport suite ids, the `Limitation` codes and the
evidence ledger port, which this RFC's P1 is the first runtime reporter to write to. Both ship in
release A, and P2 in release B (RFC 0098).

- **P1, report mode, all runtimes.**
  - **Recording:** the evidence record, written to RFC 0100's ledger with row 12's renewal and
    idle re-probe and §5.2's fold; the runtime capability probe; `client_context(groups=…)`.
  - **Probes and telemetry:** the readiness probe for context-accepting legs in RFC 0111's P1
    groups (httpx legs, `PyJWKClient`, aiobotocore for AWS KMS); the httpx per-response
    observation.
  - **`unknown` legs:** the libpq, pymongo, redis-py and gRPC legs, with limitations.
  - **Export:** through RFC 0099's inventory.
  - **Tests and docs:** the TLS-peer group tests on 3.15, the perf benchmark, the docs section.
  - Refuses nothing.
- **P2, strict, opt-in, Python 3.15 only.**
  - **Enforcement:** enforced group lists on real connections for strict legs, one transport per
    list (row 22); TLS 1.3 pinning; no session reuse.
  - **Refusals:** the guard's `key exchange requirement unmet`; strict mode refused at startup on
    an incapable runtime.
  - **More drivers:** aio-pika, aiokafka and aiobotocore storage and queue legs join as RFC 0111 P2
    lands them.
- **P3, demand-gated.**
  - **Authentication:** `transport.auth` from the verified chain's signature algorithms, starting
    with a probe of whether `_ssl` verifies an ML-DSA chain.
  - **Exception expiry:** classical-only exceptions expire through RFC 0100's `legacy allowed
    until`.
  - **Later additions:** proxy-aware probing; drivers whose stacks gain group selection.
- **Coordination, not a phase.** The deployment's runtime images must carry Python 3.15 linked to
  OpenSSL ≥3.5 for P2 to apply. Making strict a default is a release decision (row 15).
