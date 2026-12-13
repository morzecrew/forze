# Unit 89 · RFC 0111 P2 — brokers, storage, the Socket.IO backplane and SageMaker meet the transport floor (#1146)

Branch `feature/rfc0111-p2`, from `main` at `902889855`. This is §12's P2, one PR:

- **brokers:** `forze_rabbitmq` (aiormq), `forze_kafka` (aiokafka, each consumer a client
  creates included) and `forze_sqs` (aiobotocore);
- **storage:** `forze_s3`, meaning the client, the tenant client, a storage's own client, and each
  client a `DeferredS3Client` builds for a credential set; and `forze_gcs` (gcloud-aio over
  aiohttp);
- **also:** the Socket.IO Redis backplane (`FanoutRedisManager`) and SageMaker
  (`forze_inference.sagemaker`).

Each package gains a reader in `kernel/transport.py` (`_redis_transport.py` for the backplane).
Each client admits its leg before any I/O and judges an open client again under a later guard.
Each lifecycle step passes `<package>:<step id>`. Each routed client gains `transport_leg`, so none
of these packages reports `transport not judged` any more. Every leg sets `accepts_context` and
`port` (RFC 0112 row 25). Each leg runs against the TLS peer harness:

- a good peer under the policy's CA, or the client's own;
- a wrong hostname, an untrusted chain, and a TLS 1.2 peer under a TLS 1.3 floor, each failing
  before a byte is sent;
- a plaintext peer, refused before it accepts.

`transport-security.md` and seven integration pages say what each leg reads. Report mode stays the
default. P3, P4 and row 8 are not built.

**No check runs per message.** Kafka judges a consumer only when the client creates one; a pooled
consumer returns before the check. The backplane is judged when python-socketio connects or
reconnects. A `DeferredS3Client` judges a client only when a new credential set builds one. Nothing
on a publish, read or request path changed, so nothing was measured against `main`.

**Drift count: 0.** Ten entries, D-1500 to D-1509: two `discovery` and eight `spec-gap`.

## D-1500 — The TLS peer harness records the first bytes of a protocol other than HTTP

- **Touches:** §6, "the TLS peer harness"; §12 P2, "each with its leg in the TLS peer harness".
- **Built:**
  - `TlsPeer(raw=True)` (`tests/support/tls_peer.py`) records what a client sends after the
    handshake, then closes. AMQP, Kafka and RESP clients wait for a greeting that the HTTP peer
    never sends.
  - The canaries are:
    - aiormq's protocol header, `AMQP\x00\x00\t\x01`;
    - aiokafka's ApiVersions request, which names `aiokafka`;
    - redis-py's `HELLO`;
    - the AWS access key id and the GCS bearer token, carried in `Authorization` in HTTP mode.
- **Evidence:** `TestRealPeers` in `test_rabbitmq_transport_floor.py`,
  `test_kafka_transport_floor.py`, `test_aws_transport_floor.py`, `test_gcs_transport_floor.py`
  and `test_backplane_transport_floor.py`. Every negative mode records zero bytes.
- **Class:** `spec-gap`.
- **Proposed row:** none; test support only.

## D-1501 — A Kafka leg is a network leg named by its first bootstrap server

- **Touches:** §5.4's aiokafka row, "`security_protocol`; the bootstrap and every discovered
  broker share the one context"; row 10 (`ASSUMED`).
- **Built:**
  - `SSL` and `SASL_SSL` are TLS, chain and hostname verified. `PLAINTEXT` and `SASL_PLAINTEXT`
    are plaintext. Any other protocol is undetermined.
  - The first bootstrap server is the leg's host and port.
  - The channel is always `tcp`. The client goes on to every broker the cluster advertises,
    wherever it is, so a loopback bootstrap is not a local leg and a `LocalLeg` does not cover it.
    P1's MongoDB seed has the same shape (D-953).
  - The private `_tls_context` moves into `transport.context(config, policy)`. It trusts
    `ssl_cafile`, else the policy's `ca_file`, else the system's store. It takes the policy's
    TLS 1.3 floor where the policy asks for one. A CA file that cannot be loaded still raises
    `configuration`, naming whose file it was.
- **Evidence:** `test_kafka_transport_floor.py::TestTheLeg`,
  `::TestTheLeg::test_a_loopback_bootstrap_is_still_a_network_leg`, `::TestTheContext`.
- **Class:** `spec-gap`.
- **Proposed row:** "A Kafka leg is always a network leg, its host the first bootstrap server: the
  client reaches every broker the cluster advertises, so a loopback bootstrap is not local and no
  `LocalLeg` covers it. Amends §5.4's aiokafka row."

## D-1502 — Each Kafka consumer is judged under its client's target, by the latest guard

- **Touches:** §12 P2, "Kafka (its consumers included)"; row 28 (`ASSUMED`), "each other connect
  site has a fixed name under its package".
- **Built:**
  - `get_consumer` and `new_transient_consumer` admit the client's leg before a new consumer
    connects. A consumer shares its client's bootstrap servers and context, so its leg is the
    client's.
  - It is judged under the client's target, `forze_kafka:<step id>` or `forze_kafka:KafkaClient`,
    not a fixed name of its own. An exemption for the client covers its consumers, as P1 judges an
    HTTP request that leaves its base URL under the client's own target.
  - The guard is the latest one an `initialize` brought, so a step's guard judges the consumers of
    a client opened before it.
  - A consumer the client already pools connects nothing new and is not judged again.
- **Evidence:** `test_kafka_transport_floor.py::TestWhereItIsAdmitted::test_each_new_consumer_is_admitted_first`,
  `::test_a_refused_consumer_is_never_built`,
  `::test_a_later_guard_judges_the_consumers_from_then_on`.
- **Class:** `spec-gap`.
- **Proposed row:** "Each consumer a Kafka client creates is judged before it connects, under the
  client's target, by the latest guard the client was given; a pooled consumer is not judged
  again. Extends row 28."

## D-1503 — aiormq ignores a URL's TLS options once it is handed a context

- **Touches:** §5.4's aio-pika row, "`amqps`; `no_verify_ssl`, `cafile` | yes: `ssl_context=`";
  row 14 (`ASSUMED`), "an adapter fills in only what the leg leaves unset".
- **Built:**
  - aiormq reads `cafile`, `capath`, `cadata`, `certfile`, `keyfile` and `no_verify_ssl` only
    when it builds its own context. Handed one, it uses that context and drops all of them.
  - A policy context therefore reaches the connection only where an `amqps` URL sets none of
    them, `no_verify_ssl=0` aside: it asks for the verification the policy's context gives too.
    A URL that sets any other keeps aiormq's own context, so under a TLS 1.3 policy floor it is
    `TLS floor below policy`. Filling the floor alone would drop the URL's own CA or client
    certificate.
  - `no_verify_ssl` set to anything but `0` turns off the chain and the hostname check, as aiormq
    reads it.
  - The port comes from yarl's `explicit_port`, since `.port` reads 80 for an `amqp` URL with
    none.
- **Evidence:** aiormq 7.2.5 `connection.py:276` returns `self._ssl_context` before
  `:289`–`:407` read the URL's options.
  `test_rabbitmq_transport_floor.py::TestTheLeg::test_a_url_with_its_own_tls_options_keeps_the_driver_s_context`,
  `::TestTheContext::test_none_off_tls_or_where_the_url_sets_tls_options`,
  `::TestRealPeers::test_a_ca_file_the_url_names_verifies_a_good_peer`.
- **Class:** `discovery`.
- **Proposed row:** "A RabbitMQ leg takes the policy's context only where its `amqps` URL sets no
  TLS option but `no_verify_ssl=0`. aiormq ignores them all once handed a context, so a URL that
  sets another keeps its own, and a TLS 1.3 policy floor is a finding there. Amends §5.4's
  aio-pika row and row 14."

## D-1504 — The S3, SQS and SageMaker legs read verification from botocore's `verify`

- **Touches:** §5.4's aiobotocore row, "as the AWS KMS row | yes"; row 31 (`ASSUMED`), "the P2
  aiobotocore packages inherit the question".
- **Built:**
  - Row 31 holds: `policy_context=False` and `accepts_context=False`. A TLS 1.3 policy floor is
    `TLS floor below policy`, and the policy's `ca_file` is not used (`AWS_CA_BUNDLE` is).
  - Since #1121, forze's HTTP session verifies the chain and the hostname of every AWS endpoint,
    directly and through a proxy alike. Both facts are therefore `True`, except where botocore
    resolves `verify` to off.
  - botocore takes `ca_bundle` (`AWS_CA_BUNDLE`, or the profile's), else `REQUESTS_CA_BUNDLE`,
    else `True`, and reads a set but empty value as `verify=False`. A shared config file that
    cannot be read leaves both facts undetermined.
  - A client given `proxies` is proxied by what that mapping names for the scheme, `{}` naming
    none; the environment's proxy is read only for a client given no `proxies`.
    The SageMaker endpoint comes from the argument, else botocore's configured endpoint, else the
    regional `https` default, as for AWS KMS.
- **Observation, not changed:** P1's AWS KMS leg still says `verifies_hostname=None` and leaves its
  chain undetermined behind a proxy, which predates #1121's session. Out of this unit's scope.
- **Evidence:** `test_aws_transport_floor.py::TestTheEndpointReaders::test_an_empty_ca_bundle_turns_verification_off`,
  `::test_a_config_file_that_cannot_be_read_leaves_verification_undetermined`,
  `::TestRealPeers::test_verification_turned_off_is_refused_before_the_peer_accepts`,
  `::TestRealPeers::test_a_tls13_floor_is_refused_before_the_peer_accepts`.
- **Class:** `spec-gap`.
- **Proposed row:** "The S3, SQS and SageMaker legs take no policy context (row 31). Their chain
  and hostname are verified unless botocore's `ca_bundle`, or else `REQUESTS_CA_BUNDLE`, is set but
  empty; a shared config file that cannot be read leaves both undetermined."

## D-1505 — A SageMaker session class of the caller's own leaves verification undetermined

- **Touches:** §5.4's aiobotocore row; row 12 (`ASSUMED`).
- **Built:** a SageMaker `config` that is an `AioConfig` naming its own `http_session_cls` keeps
  it, as #1121 left it. forze cannot read what that class verifies, so the leg's chain and
  hostname are undetermined. S3 and SQS take no caller's config of that kind.
- **Evidence:** `test_aws_transport_floor.py::TestSageMaker::test_a_session_class_of_the_caller_s_own_leaves_verification_undetermined`.
- **Class:** `spec-gap`.
- **Proposed row:** "A SageMaker `AioConfig` naming its own `http_session_cls` leaves the leg's
  chain and hostname undetermined."

## D-1506 — gcloud-aio takes forze's context through a session forze builds and closes

- **Touches:** §5.4's gcloud-aio row, "through a forze-built session, to be confirmed"; §10,
  "Context reachability for hvac and gcloud-aio … settled per driver in its phase by a real
  handshake"; §9, "gcloud-aio and google-auth fetch OAuth tokens … forze neither opens these
  connections nor holds their settings"; row 16 (`ASSUMED`).
- **Built:**
  - Where the policy asks for a CA file or a TLS 1.3 floor, `GCSClient` builds an
    `aiohttp.ClientSession` on the policy's context and passes it to `Storage` as `session`. The
    session reads no proxy from the environment, as gcloud-aio's own does not.
  - gcloud-aio treats a session it is given as shared and never closes it, so the client closes it
    on `close`.
  - The `Token` that `Storage` builds shares that session. The token requests therefore run on the
    policy's context too. They are still not judged as a leg, so §9's sentence no longer holds for
    GCS where a context is asked for.
  - An emulator, reached without verification, takes no session. Over `http` on loopback it is a
    local leg.
  - The API root reads as the client reads it: `https://www.googleapis.com` unless
    `STORAGE_EMULATOR_HOST` replaces it.
  - A tenant's leg is read before its client is built. A plaintext emulator off loopback that
    `allow_insecure_emulator` does not name therefore raises before the tenant's key file is
    written.
  - `accepts_context` is `True` off an emulator: aiohttp's default context is
    `ssl.create_default_context()`, which is what the probe starts from.
- **Evidence:** a real handshake. Storage on forze's session sends the bearer canary to a peer that
  only the policy's CA verifies:
  `test_gcs_transport_floor.py::TestRealPeers::test_the_policy_ca_reaches_the_storage_client`.
  Without that session, gcloud-aio's own fails verification and sends nothing:
  `::test_without_the_policy_session_the_library_keeps_its_own_anchors`.
  gcloud-aio-storage 9.6.5 `storage.py:168`–`171` hands the session to the `Token`.
  `test_routed_gcs_client.py::test_routed_gcs_refuses_a_cleartext_emulator_before_writing_the_key_file`.
- **Class:** `discovery`.
- **Proposed row:** "gcloud-aio takes forze's context through an `aiohttp` session forze builds,
  passes as `session` and closes; its token requests share it, still unjudged. An emulator leg
  takes none. Settles §10's gcloud-aio context reachability and §5.4's 'to be confirmed'."

## D-1507 — The Socket.IO backplane is judged on each connect, through a copy of the Redis reader

- **Touches:** §12 P2, "the Socket.IO backplane, through the Redis adapter"; §5.4's redis-py row
  (`forze_redis`, Socket.IO backplane); row 2 (`LOCKED`); row 5 (`ASSUMED`); row 28 (`ASSUMED`).
- **Built:**
  - **The reader is a copy.** The import contract "Protect integration subpackages"
    (`pyproject.toml`) lets only `forze_cli` import `forze_redis`. `forze_socketio` therefore
    keeps a byte-identical copy of `forze_redis/kernel/transport.py` as `_redis_transport.py`, and
    a test fails when the two differ. The adapter still lives in the leg's own package, as row 2
    asks.
  - **Each connect is judged.** python-socketio connects lazily: its synchronous `_redis_connect`
    runs on first use and inside its reconnect loops, outside any lifecycle step.
    `FanoutRedisManager` overrides it to admit the leg first, under the fixed
    `forze_socketio:FanoutRedisManager`.
  - **The runtime's guard is bound at startup.** `realtime_gateway_lifecycle_step` binds it with
    `adopt_transport_guard`, which judges the leg at once, so a refused backplane stops the boot.
    A backplane whose server runs without that step reports and never refuses.
  - **A guard passed to the constructor judges the leg there.** python-socketio catches a failed
    connect, logs it and retries, so a refusal raised only on connect would never stop anything.
  - **Fills follow the Redis rules.** The policy's CA file and TLS 1.3 floor fill the Redis
    options only where neither the URL nor `redis_options` sets them.
  - **What stays undetermined:** a Valkey or Sentinel URL, which python-socketio also takes, and
    any URL when redis-py is not installed. The `socketio` extra does not bring redis-py.
  - **Not judged:** a `client_manager` the app passes in place of `redis_url`, since forze does
    not build it.
  - `FanoutRedisManager` takes python-socketio's positional arguments as before.
- **Evidence:** `test_backplane_transport_floor.py::test_the_reader_is_the_redis_package_s_own`,
  `::TestWhereItIsAdmitted::test_each_connect_is_admitted`,
  `::TestWhereItIsAdmitted::test_the_gateway_step_binds_the_runtime_s_guard`,
  `::TestWhereItIsAdmitted::test_a_guard_it_is_built_with_refuses_at_once`,
  `::TestRealPeers` (redis-py sends `HELLO` only to a verified peer). The Redis realtime
  integration suites (fan-out, multinode, broker restart, module) pass.
- **Class:** `spec-gap`.
- **Proposed row:** "The Socket.IO backplane is judged on each connect, under
  `forze_socketio:FanoutRedisManager`, by a copy of the Redis reader kept identical to it (the
  import contracts keep `forze_socketio` from `forze_redis`). `realtime_gateway_lifecycle_step`
  binds the runtime's guard and judges the leg at startup; without it the backplane reports only.
  Valkey and Sentinel URLs are undetermined."

## D-1508 — `accepts_context` is `False` where a probe's context would not be the driver's

- **Touches:** RFC 0112 row 25 (`ASSUMED`; D-1152), "whether the driver's handshake can run on a
  context forze builds"; RFC 0112 row 34 (`ASSUMED`), "a probe's context starts from the leg
  driver's own default context, unless the policy names a CA file".
- **Built:**
  - A probe's context trusts the policy's CA file alone where it names one. A leg whose client
    trusts another anchor beside it would be probed on a handshake the client never makes.
  - `accepts_context` is therefore `False` for:
    - a RabbitMQ URL with verification off;
    - a RabbitMQ URL that names `cafile`, `capath` or `cadata` beside a policy `ca_file`;
    - Kafka's `ssl_cafile` beside a policy `ca_file`;
    - a GCS emulator;
    - every aiobotocore leg (row 31);
    - the backplane, since redis-py takes no context.
  - Where it is `True`, `driver_default` rebuilds the context the driver builds itself:
    - aiormq's `ssl.create_default_context(Purpose.SERVER_AUTH, cafile=…, capath=…, cadata=…)`,
      with the URL's client certificate;
    - aiokafka's context from `ssl_cafile`;
    - aiohttp's default context.
- **Evidence:** `test_rabbitmq_transport_floor.py::TestTheLeg::test_the_driver_default_is_the_context_aiormq_builds`,
  `test_kafka_transport_floor.py::TestTheLeg::test_a_probe_cannot_trust_the_config_s_own_ca_beside_the_policy_s`,
  the `accepts_context` column of each `TestTheLeg` table.
- **Class:** `spec-gap`.
- **Proposed row:** RFC 0112, extending row 25: "A leg says `accepts_context=False` where a probe's
  context would not be the client's: verification off, an anchor of the client's own beside the
  policy's `ca_file`, or an emulator."

## D-1509 — Each client a `DeferredS3Client` builds is judged under a fixed name

- **Touches:** §12 P2, "S3 (its per-credential rebuild included)"; row 15 (`ASSUMED`); row 28
  (`ASSUMED`).
- **Built:**
  - A new credential set builds a new inner `S3Client` inside the scope of the call that asked
    for it, outside any lifecycle step. It is admitted then, under `forze_s3:DeferredS3Client`,
    by the guard of that call's scope (`transport_guard_of(ctx.deps)`), as P1 hands each scope
    its own guard (D-983).
  - A refused set builds no session, and the call raises.
  - A tenant client of `RoutedS3Client` is judged per build, as every routed client is.
- **Evidence:** `test_deferred_client.py::TestTransport::test_each_rebuild_is_judged_by_the_scope_s_guard`,
  `test_aws_transport_floor.py::TestWhereItIsAdmitted::test_a_tenant_endpoint_is_its_own_leg`.
- **Class:** `spec-gap`.
- **Proposed row:** "Each client a `DeferredS3Client` builds for a credential set is judged when it
  is built, under `forze_s3:DeferredS3Client`, by the guard of the scope whose call asked for it.
  Extends row 28."

## Close-out: `LOCKED` rows

- **RFC 0111 row 1, honored.** In production under enforce, each P2 leg is refused unless it is
  TLS with chain and hostname verified at the floor, its target is exempt, or it is a declared
  local leg. Each suite has `TestWhereItIsAdmitted`, `TestAnOpenClient` or
  `test_a_later_guard_judges_an_open_client_s_leg`, and `TestRealPeers`, where a plaintext peer
  is refused before it accepts.
  - A Kafka bootstrap on loopback is never local (D-1501), so no `LocalLeg` admits a cluster's
    remote brokers.
  - Two legs join P1's list of legs reported and never refused by design:
    - a backplane whose server runs without `realtime_gateway_lifecycle_step` (D-1507);
    - a `client_manager` the app builds itself, which forze does not open.
- **RFC 0111 row 2, honored.** Each leg is derived by an adapter in its own package from the
  effective settings, never by a scheme rule in the posture:
  - the URL and its options for aiormq;
  - `security_protocol` and `ssl_cafile` for aiokafka;
  - botocore's endpoint, `verify` and proxies for aiobotocore;
  - `STORAGE_EMULATOR_HOST` and `allow_insecure_emulator` for gcloud-aio;
  - the Redis URL and `redis_options` for the backplane, whose reader is a copy kept identical
    to `forze_redis`'s (D-1507).

  `RequireHttps` is untouched.
- **RFC 0112 rows 1 and 2, honored.** No evidence code changed. The new legs set only the facts
  the probe reads (`accepts_context`, `port`, `driver_default`), and the probe and the record's
  statuses are P1's.

**Rows followed as written:**

- rows 6 and 9: nothing connects before `admit`, and a refusal names the target and rules only;
- row 7: report mode is the default;
- row 13: each policy context is built new per leg from `client_context`;
- row 14: fills only where unset, with D-1503's aiormq exception;
- row 28: `<package>:<ClassName>` outside a step and `<package>:<step id>` in one;
- row 31: no context to aiobotocore.

Rows 8, 18 and 19 stay `OPEN`; P2 answers none of them.

## Close-out: drift total

**Drift count: 0.** Ten entries, D-1500 to D-1509: two `discovery` (D-1503, D-1506) and eight
`spec-gap`.

## Close-out: accepted rows

The maintainer accepted every row proposed by Unit 89 on 2026-12-10. They are RFC 0111 rows 33
to 40, for D-1501 to D-1507 and D-1509, and RFC 0112 row 35 for D-1508, which extends that RFC's
row 25. Rows 34 and 40 extend RFC 0111 row 28, and row 35 amends row 14. D-1500 proposed no row.

---
