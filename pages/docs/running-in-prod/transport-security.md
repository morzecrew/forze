---
title: Transport security
icon: lucide/lock
summary: What the transport floor reads from each driver, which settings turn verification off, and how each leg passes
---

Per-driver reference for the [transport floor](production-posture.md#transport-floor): what each
leg is read from, the settings it treats as verification off, and how to make it pass.

## What is judged

| Package | Legs | Target when initialized outside a step |
|---------|------|----------------------------------------|
| `forze_postgres` | pools, tenant pools, rotation checks, durable wake listeners | `forze_postgres:PostgresClient`, `forze_postgres:rotation_verify`, `forze_postgres:durable_wakes` |
| `forze_cli` | `forze schema` | `forze_cli:schema` |
| `forze_mongo` | clients, tenant clients, rotation checks | `forze_mongo:MongoClient`, `forze_mongo:rotation_verify` |
| `forze_redis` | clients, tenant clients | `forze_redis:RedisClient` |
| `forze_http` | services, tenant services, and each request or redirect that leaves its base URL | `http_service:<name>`, `forze_http:HttpClient`, `forze_http:RoutedHttpClient` |
| `forze_inference` | HTTP model endpoints, tenant endpoints; SageMaker runtime clients, tenant clients | `forze_inference:InferenceHttpClient`, `forze_inference:SageMakerRuntimeClient` |
| `forze_identity` | OIDC discovery, JWKS, token introspection, whoami, code exchange, VK profile lookups | `forze_identity:<component>`, such as `forze_identity:jwks` |
| `forze_kms` | AWS, GCP and Yandex Cloud KMS clients | `forze_kms:AwsKmsClient`, `forze_kms:GcpKmsClient`, `forze_kms:YcKmsClient` |
| `forze_vault` | the Vault client | `forze_vault:VaultClient` |
| `forze_rabbitmq` | clients, tenant clients | `forze_rabbitmq:RabbitMQClient` |
| `forze_kafka` | clients, tenant clients, and each consumer a client creates | `forze_kafka:KafkaClient` |
| `forze_sqs` | clients, tenant clients | `forze_sqs:SQSClient` |
| `forze_s3` | clients, tenant clients, a storage's own client, each client a `DeferredS3Client` builds for a credential set | `forze_s3:S3Client`, `forze_s3:DeferredS3Client` |
| `forze_gcs` | clients, tenant clients | `forze_gcs:GCSClient` |
| `forze_socketio` | the Redis backplane, each time it connects | `forze_socketio:FanoutRedisManager` |
| `forze_fastapi` | each inbound request that did not arrive over TLS, through `InboundTransportGuard` ([FastAPI](../integrations/fastapi.md#refuse-requests-that-did-not-arrive-over-tls)) | `forze_fastapi:InboundTransportGuard` |

A tenant-routed client in any other package reports `transport not judged`. A static client in
another package is not judged yet, so `enforce` covers the packages above only.

A client that is already open, such as one a test or an earlier step opened, is judged again by
the guard each later `initialize` brings: the call raises where that guard refuses the open leg.
An `HttpClient` opened, or a `RoutedHttpClient` started, before the runtime, with no HTTP lifecycle
step to do it, takes the runtime's guard when its static services are judged. An `HttpClient` not
open yet then opens under that guard, unless the call that opens it brings one of its own.
A tenant-routed client handed a new guard, or a target in place of its class's, drops the tenant
clients it built under the one before, so each is built again, and judged, under the new one.

A rotation's pending connection is judged before the password changes, by the guard its client was
admitted with, read through any client that wraps it, and by the guard of the scope the rotation
runs in. Either one refusing halts the run.

## Postgres

- **Read from:** the connection string, then the `PGHOST`, `PGHOSTADDR`, `PGSSLMODE`,
  `PGSSLROOTCERT`, `PGSSLMINPROTOCOLVERSION` and `PGGSSENCMODE` environment variables, as libpq
  reads them. `sslmode` is `prefer` when neither sets it, or `verify-full` when `sslrootcert` is
  `system` on libpq 16 and later, which then refuses a weaker `sslmode`. A `service` (or
  `PGSERVICE`) can set any of them from a file forze does not read, so those settings are
  undetermined. A host the file may set to a Unix socket leaves the whole leg undetermined:
  libpq ignores `sslmode` over a socket. Give every host a `hostaddr`, or name a network host,
  to keep it TCP.
- **GSSAPI:** libpq uses GSSAPI encryption in preference to TLS, whatever `sslmode` says, unless
  `gssencmode` is `disable`. Where it is not, by its setting or by libpq's default (`prefer` in
  most builds with GSSAPI, `disable` in psycopg's binary one), whether the leg is TLS is
  undetermined, and the TLS `sslmode` asks for is still judged: a declared local leg with
  `sslmode=require` is refused for its unverified hostname. Set `gssencmode=disable` to rely
  on TLS.
- **Verification off:** `disable` is plaintext. `allow` and `prefer` may fall back to plaintext
  and verify nothing. `require` checks no hostname, and verifies the chain only when a root
  certificate happens to be present. `verify-ca` checks no hostname.
- **Passes with:** `sslmode=verify-full`. `PostgresSettings(ssl=True)` appends it.
- **Trust roots:** libpq's `sslrootcert`: `~/.postgresql/root.crt` unless set, a CA file named by
  `PGSSLROOTCERT` or the connection string, or `system` for the platform's store on libpq 16 and
  later.
- **TLS floor:** `ssl_min_protocol_version`, TLS 1.2 by default on libpq 14 and later.
- **Policy fills:** `ca_file` sets `sslrootcert`, and a TLS 1.3 floor sets
  `ssl_min_protocol_version=TLSv1.3`, each only where the string and environment leave it unset.
- A Unix socket path, an abstract socket (`@`), or no host at all is a local leg. In a host
  list, each host is read with its own `hostaddr` entry, and a list that mixes a Unix socket
  with a network host is judged as plaintext, since no one `LocalLeg` covers both. An empty
  value in the string counts as set, so libpq does not read its variable. A connection string
  that does not parse is refused with `postgres_dsn_invalid`, without its text.

## MongoDB

- **Read from:** the connection string. `tls` (or `ssl`) is on by default for `mongodb+srv` and off
  otherwise. Without `tls`, a TLS file option such as `tlsCAFile`, or a TLS flag set to `false`,
  turns it on, as pymongo reads it. A boolean counts only as exactly `true` or `false`: pymongo
  drops any other spelling, `TRUE` included, so the leg is undetermined. An SRV name is never
  resolved.
- **Verification off:** `tlsInsecure`, `tlsAllowInvalidCertificates`, `tlsAllowInvalidHostnames`.
- **Passes with:** `tls=true`, or a `mongodb+srv` string.
- **Trust roots:** the system's store, or only `tlsCAFile` when it is set.
- **TLS floor:** TLS 1.2, and pymongo has no option to raise it, so a TLS 1.3 policy floor is a
  `TLS floor below policy` finding.
- **Policy fills:** `ca_file` sets `tlsCAFile` on a TLS leg that sets none.
- A loopback or Unix socket seed is a local leg only with `directConnection=true` or
  `loadBalanced=true`. Without either, pymongo goes on to the members the seed's replica set
  names, wherever they are, so the leg is read as a network leg and a `LocalLeg` does not cover
  it. Whether TLS wraps a Unix socket is undetermined.

## Redis

- **Read from:** the URL and the client options beside it; the URL's options win, as redis-py
  applies them. `redis://` is plaintext, `rediss://` is TLS, `unix://` is a local leg.
- **Verification off:** `ssl_cert_reqs=none` turns off the chain and the hostname check;
  `ssl_check_hostname=false` turns off the hostname check. `ssl_include_verify_flags` or
  `ssl_exclude_verify_flags` make the chain undetermined.
- **Passes with:** `rediss://`.
- **Trust roots:** the system's store, plus `ssl_ca_certs`, `ssl_ca_path` or `ssl_ca_data`.
- **TLS floor:** `ssl_min_version`, TLS 1.2 by default.
- **Policy fills:** `ca_file` sets `ssl_ca_certs`, which adds to the system's store, and a TLS 1.3
  floor sets `ssl_min_version`, each only where the URL leaves it unset.

## HTTP, identity providers and served models

- **Targets:** a static service, and a tenant service with its own `secret_ref_for_tenant`, under
  `http_service:<name>`. A tenant service on the shared `RoutedHttpClient`, and a request or
  redirect that leaves an admitted base URL, under the client's own target.
- **Read from:** the URL's scheme, and whether an environment proxy (`HTTPS_PROXY` and the like)
  carried it when the client was built, which httpx keeps. A request or redirect that leaves an
  admitted base URL is judged as its own leg, and so is a served-model request to another
  scheme, host or port.
- **Scope guards:** a verifier or service factory that two runtimes share hands each runtime a
  verifier or tenant client under that runtime's own guard.
- **Undetermined:** an `https` leg over an httpx transport you injected, which forze did not build.
- **Code exchange:** `exchange_authorization_code` (VK, Telegram) is a function your handler
  calls, not a client a step opens. Pass it `transport_guard=transport_guard_of(ctx.deps)`;
  without it the token endpoint's leg is reported, never refused.
- **Passes with:** `https://`.
- **Trust roots:** what httpx trusts, `SSL_CERT_FILE` or `SSL_CERT_DIR` and then certifi's
  bundle, for httpx legs; the system's store for JWKS fetches. A policy-built context keeps
  them unless the policy names a `ca_file`.
- **Policy fills:** `ca_file` or a TLS 1.3 floor builds the verifying context for each client
  forze builds. Environment proxies still apply.

## KMS

- **AWS:** the endpoint passed to the client, else the one botocore configures:
  `AWS_ENDPOINT_URL_KMS`, `AWS_ENDPOINT_URL`, then the active profile's `services` section and
  `endpoint_url` in the shared config file, unless `ignore_configured_endpoint_urls` is set. Else
  the regional `https` endpoint. A config file that cannot be read leaves the leg undetermined.
  Its hostname check cannot be read from aiobotocore's settings, so the leg is undetermined, and
  so is its chain behind an environment proxy.
- **GCP:** an emulator endpoint (loopback, `unix:`, or any with `allow_insecure_emulator=True`) is
  plaintext: a local leg on loopback or a socket, a `plaintext transport` finding otherwise. Every
  other endpoint is gRPC's TLS, chain and hostname verified against gRPC's roots.
- **Yandex Cloud:** the SDK's secure gRPC channels to `api.cloud.yandex.net` or the configured
  endpoint, chain and hostname verified.
- **TLS floor:** TLS 1.2. None of these clients takes a policy `ca_file` or a TLS 1.3 floor, so
  a TLS 1.3 policy floor is a `TLS floor below policy` finding on each.

## Vault

- **Read from:** `VaultConfig.url` and `VaultConfig.verify`. `http://` on loopback is a local leg.
- **Verification off:** `verify=False` turns off the chain and the hostname check.
- **Passes with:** an `https://` URL and `verify` left `True` or set to a CA bundle path.
- **Trust roots:** requests' bundle (certifi's, or `REQUESTS_CA_BUNDLE`), or the bundle `verify`
  names.
- **TLS floor:** TLS 1.2. No policy context reaches the client, so under a TLS 1.3 policy floor
  the leg's floor is undetermined.
- **Policy fills:** `ca_file` becomes `verify` where it is left `True` and requests reads no
  `REQUESTS_CA_BUNDLE` or `CURL_CA_BUNDLE` for the URL; it ignores both for a loopback Vault.

## RabbitMQ

- **Read from:** the URL. `amqp://` is plaintext and `amqps://` is TLS.
- **Verification off:** `no_verify_ssl` set to anything but `0` turns off the chain and the
  hostname check.
- **Passes with:** `amqps://`.
- **Trust roots:** the system's store, or `cafile`, `capath` or `cadata` in the URL.
- **TLS floor:** TLS 1.2.
- **Policy fills:** `ca_file` or a TLS 1.3 floor builds the verifying context the connection runs
  on, only where the URL sets no TLS option (`cafile`, `capath`, `cadata`, `certfile`, `keyfile`,
  or `no_verify_ssl` other than `0`): aiormq ignores them all once it is handed a context. A URL
  that sets one keeps its own context, so under a TLS 1.3 policy floor it is a
  `TLS floor below policy` finding. `no_verify_ssl=0` asks for verification, which the policy's
  context does too, so it does not opt out.

## Kafka

- **Read from:** `KafkaConfig.security_protocol`. `SSL` and `SASL_SSL` are TLS, `PLAINTEXT` and
  `SASL_PLAINTEXT` are plaintext. The first bootstrap server names the leg's host.
- **Always a network leg:** the client goes on to every broker the cluster advertises, so a
  loopback bootstrap is not a local leg and a `LocalLeg` does not cover it.
- **Passes with:** `SSL` or `SASL_SSL`, which always verify the chain and the hostname.
- **Trust roots:** `ssl_cafile`, else the policy's `ca_file`, else the system's store. The
  bootstrap and every broker it discovers share one context.
- **TLS floor:** TLS 1.2, or the policy's TLS 1.3 floor.
- **Consumers:** each consumer a client creates is judged before it connects, under the client's
  target, by the latest guard the client was given. A consumer the client already holds connects
  nothing new and is not judged again.

## S3, SQS and SageMaker

- **Read from:** the endpoint. For SageMaker, the one passed to the client, else the one botocore
  configures (`AWS_ENDPOINT_URL_SAGEMAKER_RUNTIME`, `AWS_ENDPOINT_URL`, the shared config file),
  else the regional `https` endpoint, as for [AWS KMS](#kms).
- **Verification off:** `AWS_CA_BUNDLE`, the profile's `ca_bundle` or `REQUESTS_CA_BUNDLE` set but
  empty, which botocore reads as `verify=False`. A shared config file that cannot be read leaves
  the chain and the hostname undetermined, and so does a SageMaker `AioConfig` naming its own
  `http_session_cls`.
- **Passes with:** an `https` endpoint. forze's HTTP session verifies its chain and hostname,
  directly and through a proxy alike.
- **Proxied:** for a client given `proxies`, a proxy that mapping names for the endpoint's scheme
  (`{}` names none); for a client given none, an environment proxy.
- **Trust roots:** botocore's bundle, or the file `AWS_CA_BUNDLE` or `ca_bundle` names.
- **TLS floor:** TLS 1.2. No policy context reaches aiobotocore, so the policy's `ca_file` is not
  used (set `AWS_CA_BUNDLE`), and a TLS 1.3 policy floor is a `TLS floor below policy` finding.
- **Credentials at runtime:** a `DeferredS3Client` judges each client it builds for a credential
  set, under `forze_s3:DeferredS3Client`, with the guard of the scope that asked for it.

## Google Cloud Storage

- **Read from:** the API root, `https://www.googleapis.com` unless `STORAGE_EMULATOR_HOST`
  replaces it.
- **Verification off:** an emulator, which is reached without TLS verification (a loopback host,
  or any host under `allow_insecure_emulator=True`). Over `http` on loopback it is a local leg.
- **Passes with:** the default root, or an `https` emulator host reached with verification.
- **Trust roots:** the system's store.
- **Policy fills:** `ca_file` or a TLS 1.3 floor builds the verifying context of the HTTP session
  the storage client runs on, so token and signing requests take it too. The session reads no
  proxy from the environment, and closes with the client.

## Socket.IO backplane

- **Read from:** the Redis URL and the backplane's `redis_options`, as for [Redis](#redis). A
  Valkey or Sentinel URL is undetermined. A Sentinel URL is never a local leg, even on loopback:
  the backplane connects to the master the Sentinel names.
- **When:** each time the backplane connects, which python-socketio does on first use and after a
  lost connection. `realtime_gateway_lifecycle_step` binds the runtime's guard and judges the leg
  at startup, so a refused backplane stops the boot. Without that step the backplane reports and
  never refuses.
- **Not judged:** a `client_manager` passed to `build_socketio_server` in place of `redis_url`.
- **Policy fills:** as for Redis, into the backplane's Redis options, only where neither the URL
  nor `redis_options` sets them.

## Post-quantum key exchange

Each leg can also report which key-exchange group protected it. By default this reports and
refuses nothing; [strict key exchange](#strict-key-exchange) holds a leg to hybrid groups and
refuses one that does not negotiate them.

- **Two statuses, never combined.** `transport.kex` asks whether the leg's key exchange was a
  permitted hybrid group. `transport.auth` asks whether the peer authenticated with post-quantum
  signatures, and is not evaluated: the certificate chain is classical. A hybrid handshake over
  a classical chain is `kex: pass` and `auth: fail`.
- **The evidence rule.** Only an enforced, verified handshake can make a leg `pass`: TLS 1.3,
  chain and hostname verified, not resumed, on a context forze held to permitted hybrid groups.
  Outside strict key exchange a leg's own handshakes are not held to a group list, so no leg
  passes.
- **What it means.** Hybrid key exchange protects this leg's confidentiality against a recording,
  as long as one of its components holds. It says nothing about who the peer is.
- **When it is recorded.** With a production posture and a crypto policy
  (`CryptoDepsModule(required_crypto=...)`), the runtime records one `transport` record per leg
  target in the evidence ledger, for the policy's `evidence_ttl`, and logs each finding that
  does not pass once, as `transport.kex.finding`. Without a crypto policy nothing is probed or
  recorded. A tenant-routed pool's tenants share their target's record, with no tenant id in it.

| Runtime | What a leg records |
|---------|--------------------|
| Python 3.15 with OpenSSL 3.5 or later | A leg whose driver takes a context forze builds is probed: one handshake on a separate context held to hybrid groups, then closed, with no application bytes written. An accepted probe is `unknown` (`not_enforced`), with the group as the readiness fact. A refused one, or a TLS 1.2 peer, is `fail`. A probe that times out (5 seconds), cannot connect or does not verify is `unknown` (`not_verified`). A probe trusts the policy's `ca_file`, else what the leg's client trusts. |
| Python 3.13 or 3.14 | `unknown` (`unobservable`): the runtime can neither hold nor read a group. Where its OpenSSL is 3.5 or later, the record's `parameters["runtime"]` is `opportunistic`: the handshake may well be hybrid, and nothing shows it. |
| Any runtime with OpenSSL before 3.5 | `unknown` (`unobservable`); on 3.15, a classical group an HTTP response shows is still `fail`. |

| Leg | Status |
|-----|--------|
| `forze_http`, `forze_inference`, `forze_identity` (OIDC discovery, JWKS and the rest) | Probed. Each new connection an `HttpClient` opens also reports the group it negotiated, so a classical group seen there fails the target even when the probe was accepted. A connection on an injected transport reports, and is never probed. |
| RabbitMQ, Kafka, Google Cloud Storage | Probed: aiormq, aiokafka and aiohttp take a context forze builds. Not probed where the client's handshake differs from the probe's: a RabbitMQ URL that turns off verification with `no_verify_ssl`, a CA file the URL or `ssl_cafile` names beside the policy's `ca_file`, a client certificate a RabbitMQ URL names beside it, a GCS emulator, or an open client judged again under a policy whose `ca_file` differs from the one it was opened with. Those are `unknown` (`unobservable`). |
| Postgres, MongoDB, Redis, the Socket.IO backplane | `unknown` (`unobservable`): libpq, pymongo and redis-py run their handshakes on contexts forze does not build. |
| AWS KMS, S3, SQS, SageMaker, Vault | `unknown` (`unobservable`): aiobotocore and hvac take no context from forze. |
| Google Cloud and Yandex Cloud KMS | `unknown` (`unobservable`): gRPC runs its own TLS stack. |
| A proxied leg | `unknown` (`unobservable`), with `parameters["route"]` set to `proxied`: a probe cannot follow the proxy. |
| A declared local leg | `unknown` (`unobservable`), with `parameters["route"]` set to `local_gateway`. |

A probed leg is probed again once its observation is half the TTL old. A tenant's leg is not:
once its observation is older than the TTL, its target's record reads `unknown` (`not_verified`)
until the pool builds the tenant's client again.

**The path for a leg forze cannot observe** is a local gateway: a sidecar or pooler on loopback
or a Unix socket, declared as a `LocalLeg` whose `attested_by` names the gateway and how its
upstream group list is enforced. The upstream leg stays outside forze's view, so its record stays
`unknown`. Accepting that is the exemption: forze never turns a declaration into a `pass`.

`forze crypto inventory` exports these records from a ledger it can read, judged under the policy.
A registry frozen by the command itself has observed nothing.

### Strict key exchange

A leg is strict where the transport guard refuses and the crypto policy enforces a `transport`
requirement on it: in production, with `TransportPolicy(enforce=True)`, for a target not exempt,
under a crypto policy in `enforce` mode, such as `PQ_STANDARD`, whose `transport` requirement
selects the target by its `component_prefix` and scope. Anywhere else the leg is handled as
above, and nothing changes in its handshake.

```python
from forze.application.contracts.crypto import PQ_STANDARD
from forze.application.contracts.transport import TransportPolicy
from forze.application.execution import CryptoDepsModule, Exempt, ProductionPosture

crypto = CryptoDepsModule(kms=kms, directory=directory, required_crypto=PQ_STANDARD)
posture = ProductionPosture(
    settings=settings,
    transport=TransportPolicy(enforce=True),
    exempt=(
        # Read at boot, before any leg connected; each leg is judged when its client is built.
        Exempt(target="crypto:transport.kex", reason="judged per leg by strict key exchange"),
    ),
)
```

- **The runtime.** Strict key exchange needs Python 3.15 or later linked against OpenSSL 3.5 or
  later. On any other runtime the runtime refuses to start, with code `core.transport.refused`
  and the runtime named. Run the crypto policy in `report` mode there.
- **The context.** A strict leg's client runs on a context forze builds and holds to the
  requirement's permitted hybrid groups, the ones every requirement selecting the target
  permits, with TLS 1.3 only and no session ticket asked for. A peer that offers none of those
  groups fails the handshake: the leg never falls back to a classical one.
- **The admission.** Before the client's first connection, forze completes one handshake on that
  same context, writes no application byte, and closes. Client creation waits for it for up to 5
  seconds, the name lookup included, on the calling thread. Only a handshake that is `pass`
  admits the leg. Anything else, a classical or TLS 1.2 peer, a certificate that does not verify,
  a timeout, is refused with code `core.transport.refused` and the rule
  `key exchange requirement unmet`, naming the target and never a host. A later client on the
  same context is admitted on that handshake while its record is fresh.
- **Renewal.** A deployment's strict leg is probed again, on its own context, once its
  observation is half the TTL old, so its record does not lapse while the process runs. A
  frozen serverless host can wake to a lapsed record: the next client it builds on that leg
  probes again before it connects.
- **Tenants.** A tenant-routed pool probes each tenant's client on that client's own context when
  it builds it. A refused tenant is not cached: its next call builds the client, and probes,
  again.
- **HTTP services.** An `HttpClient` runs on one context, and one client, per group list. Static
  services whose requirement permits other groups than the client's share a client held to their
  list, and the requests under their base URLs go through it. A request under a service's base
  URL that reaches it on another context, as a redirect another client follows, or a request
  under two services held to different lists, is judged under each service's target on the
  context that carries it, and refused where a service does not permit that context's list.
  A service declared after the client opened that needs a client no other service holds is
  refused while the environment's proxy settings differ from those the client opened with, since
  a client built then would route differently; close and open the client again.

| Leg | Under strict key exchange |
|-----|---------------------------|
| `forze_http`, `forze_inference`, `forze_identity` | Held and probed. An identity component reuses one context per target, so a client built per call does not probe again. An injected transport is refused. |
| RabbitMQ, Kafka, Google Cloud Storage | Held and probed. Refused where the driver builds its own context: a RabbitMQ URL with TLS query options, or a GCS emulator. |
| Postgres, MongoDB, Redis, the Socket.IO backplane | Refused: their drivers run handshakes on contexts forze does not build. |
| AWS KMS, S3, SQS, SageMaker, Vault | Refused: aiobotocore and hvac take no context from forze. |
| Google Cloud and Yandex Cloud KMS | Refused: gRPC runs its own TLS stack. |
| A proxied leg, a declared local leg | Refused: a probe cannot follow the proxy, nor see past the gateway. |

A refused leg is admitted by an `Exempt` that names its target, with the reason you accept it:
its record then stays `unknown`, and its key exchange is whatever its driver negotiates.

## What the guard does not see

- **The upstream leg of a pooler, egress proxy or sidecar.** forze judges the hop it opens;
  [the posture page](production-posture.md#transport-floor) shows how to state the rest.
- **Credential legs an SDK opens on its own.** botocore calls AWS STS and reads the instance
  metadata and container credential endpoints, which are link-local `http` by design.
  google-auth fetches tokens from Google's token endpoints, and the Yandex Cloud SDK exchanges
  credentials with its IAM endpoint. forze holds none of their settings.
- **The wire.** Each leg is judged from its configuration before it connects. Only the key
  exchange is observed on a connection, as
  [Post-quantum key exchange](#post-quantum-key-exchange) describes.
