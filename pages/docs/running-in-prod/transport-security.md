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
| `forze_inference` | HTTP model endpoints, tenant endpoints | `forze_inference:InferenceHttpClient` |
| `forze_identity` | OIDC discovery, JWKS, token introspection, whoami, code exchange, VK profile lookups | `forze_identity:<component>`, such as `forze_identity:jwks` |
| `forze_kms` | AWS, GCP and Yandex Cloud KMS clients | `forze_kms:AwsKmsClient`, `forze_kms:GcpKmsClient`, `forze_kms:YcKmsClient` |
| `forze_vault` | the Vault client | `forze_vault:VaultClient` |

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

## What the guard does not see

- **The upstream leg of a pooler, egress proxy or sidecar.** forze judges the hop it opens;
  [the posture page](production-posture.md#transport-floor) shows how to state the rest.
- **Credential legs an SDK opens on its own.** botocore calls AWS STS and reads the instance
  metadata and container credential endpoints, which are link-local `http` by design.
  google-auth fetches tokens from Google's token endpoints, and the Yandex Cloud SDK exchanges
  credentials with its IAM endpoint. forze holds none of their settings.
- **The wire.** Each leg is judged from its configuration before it connects; what a connection
  negotiated is not observed.
