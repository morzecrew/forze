# Unit 76 · RFC 0111 P1 — TLS on every outbound leg in the production posture (#1120)

Branch `feat/outbound-tls-floor`, PR #1120. §12's P1: `forze.application.contracts.transport`
(`TlsFloor`, `TransportPolicy`, `LocalLeg`, `TransportLeg`, `TransportGuard`),
`ProductionPosture.transport`, the runtime binding the guard under `TransportGuardDepKey`, report
mode, and the routed base's `transport_leg` hook defaulting to `transport not judged`. Adapters for
the httpx legs (`forze_http`, `forze_inference/http`, `forze_identity`), `PyJWKClient`, libpq
(`forze_postgres`, the rotation check, the durable wake listener, `forze schema`), pymongo,
redis-py, aiobotocore (AWS KMS), gRPC (GCP and Yandex Cloud KMS) and hvac (Vault). §6's TLS peer
harness in `tests/support/tls_peer.py`, the Postgres, MongoDB and Redis integration legs, §7's
posture section and the new `transport-security.md` page. Rows 1 and 2 (`LOCKED`) are honored;
twenty-three builds departed from them and were fixed on the branch to match (D-904, D-947 to
D-949, D-951 to D-956, D-978 to D-981, D-983 to D-985, D-988 to D-993), and no row was changed. Of the `OPEN` rows, row 24
is settled here (D-925); rows 8, 18 and 19 are left open, each with an entry saying why (D-926 to D-928).

**Drift count: 25.** Fifty-seven entries, D-900 to D-928, D-947 to D-959, D-978 to D-986 and D-988
to D-993 (D-930 to D-946 are Unit 77's, D-960 to D-977 Unit 78's): twenty-five `spec-gap`, seven
`discovery`, twenty-five `drift`. The first drift is the undetermined
rule skipping every loopback and Unix leg, so a local leg that is TLS with an unknown chain,
hostname check or floor met the floor, against rows 1 and 12; it was found in a pass over the guard
while writing this log and fixed on the branch (D-904). The other four were raised by a review of
the branch and fixed on it. The MongoDB reader split a connection string on the first `/` where
pymongo splits on the first `?`, so an SRV string's `tls=false` or `tlsInsecure=true` went unread
and was admitted (D-947), and a host with a port and a query failed to parse in report mode (D-948).
The libpq reader folded a host list into one channel, so a loopback first address hid a remote host
and a socket beside a remote host read as encrypted (D-949). A policy-built httpx context dropped
the `SSL_CERT_FILE` or `SSL_CERT_DIR` httpx trusts (D-950). Twenty more came after the PR opened.
A review of the PR found four: a client already open escaped a later step's guard (D-951), a
served-model path given as a full URL went anywhere (D-955), a rotation check behind a wrapping
client took the default guard (D-956), and Vault ignored the policy's CA file (D-957). A second
review of the branch found three: pymongo takes only exactly `true` or `false` (D-952), a MongoDB
seed that is not direct reaches the members it names (D-953), and `sslrootcert=system` makes
libpq's unset `sslmode` `verify-full` (D-954). A second review of the PR found seven: a destination
read the proxy environment at request time where httpx keeps the one it was built with (D-978), a
client opened before the runtime kept the default guard (D-979), a routed client kept tenant
clients built under a replaced guard (D-980), a rotation check let the client's default guard
outrank the scope's (D-981), a factory two scopes share kept one scope's guard (D-983), the AWS
reader skipped the profile's endpoint (D-984), and a host a service file may set read as TCP
(D-985). A third review of the PR found six: a local leg GSSAPI may carry lost the facts of the TLS
it asks for, which D-988 records as a correction of row 1's close-out, a false MongoDB topology
option read as set (D-989), a failed eviction left a guard change unfinished (D-990), a replaced
target kept its tenant clients (D-991), a routed client started early kept the default guard
(D-992), and a closed client dropped its services' guard (D-993). The discoveries are
libraries that do
not behave as §5.4 assumed: httpx keeps the environment's proxies when the context goes on the
client (D-909), pymongo opens a CA file when it validates options (D-919), redis-py adds a CA file
to the system's roots (D-921), aiobotocore refuses the `ssl_context` connector argument §5.4
names (D-922), and libpq prefers GSSAPI encryption to TLS whatever `sslmode` says (D-986), plus a
deptry gate (D-912) and the inference endpoint shape (D-924). One behaviour
change ships with P1: a Postgres connection string that does not parse is refused when the client
initializes, with `postgres_dsn_invalid` and without its text (D-915).

110 deliberate breaks ran against the committed branch, one per check. 106 failed a test. Four
survived. Three were branches of `HttpDepsModule` and `HttpClient` with no test (a custom
`HttpClientPort`, a service declared twice, the HTTP step's target); tests were added and each
break then failed one. The fourth, the Redis adapter's own scheme check, was redundant with
redis-py's `parse_url`, which raises for any other scheme, so the check was removed. The fix in
D-904 added one more break, which failed its test.

The review fixes added twenty breaks. Eleven failed a test at once. Nine survived: a loopback host
whose `hostaddr` a service file may set, and eight sites where a policy context could start from the
system store instead of httpx's default. Tests were added (`test(postgres): pin a service file's
hostaddr behind a loopback host`, `test(http): pin httpx's default as the base of each policy
context`) and each of the nine then failed one. The 54 earlier breaks of the HTTP, identity,
Postgres and MongoDB adapters ran again after the fixes: 51 failed a test, and three no longer
apply, since the code they broke was replaced by the per-host reading, whose own breaks are among
the twenty.

The fixes after the PR opened added 34 breaks: twelve for D-951, seven for D-952 to D-954, and
fifteen for D-955 to D-958. 33 failed a test. The one that survived passed the configured `verify`
to hvac in place of the filled one; hvac takes a session's `verify` over its own argument whenever
the session's is truthy, so with a CA file filled in the argument is never read.

The second review's fixes added 27 breaks. 24 failed a test at once. Three survived. Including the
default guard among the judging guards, which never refuses, showed that a guard equal to the
default but not the same object put its empty policy first; a test was added, it failed, and
`fix: let a guard equal to the default not outrank the scope's` compares guards by value. Dropping
the branch for a host a service file may set left only a DSN with an explicitly empty `hostaddr`
to tell it apart; a test was added (`test(postgres): pin an empty address under a service as
undetermined`) and the break then failed it. Judging a repeated guard twice is equivalent: the
same guard refuses the same leg, and logs each finding once per target and rule (D-902). With
guards compared by value, the two breaks that admit with the first guard alone survived a rerun of
all 27: the tests' client guard equalled the default and was dropped, leaving the scope's first. A
reporting client guard was added (`test: pin both guards on a pending credential the client also
guards`), and both breaks then failed it.

The third review's fixes added 16 breaks, and each failed a test.

## D-900 — The runtime binds the guard only from its posture

- **Touches:** row 5 (`ASSUMED`): the guard runs at every connect site; row 21 (`ASSUMED`): the
  floor lives on `ProductionPosture.transport`.
- **Built:** `ExecutionRuntime._with_transport_guard` binds one `TransportGuard` under
  `TransportGuardDepKey` from the posture's policy, `is_production` and exempt targets. Without a
  posture nothing is bound and `transport_guard_of` returns `DEFAULT_TRANSPORT_GUARD`, which
  reports and never refuses. A guard the application registers itself is refused, so the posture
  is the one source of the floor.
- **Evidence:** `src/forze/application/execution/runtime.py:402`;
  `test_transport_binding.py::TestTheRuntimeBinding::test_a_guard_the_application_registers_is_refused`,
  `::test_without_a_posture_nothing_is_bound`,
  `::test_the_guard_carries_the_posture_s_policy_production_and_exemptions`.
- **Class:** `spec-gap`: the RFC says the runtime binds it, not what happens to a key bound by
  someone else.
- **Proposed row:** new, `ASSUMED` — `TransportGuardDepKey` is bound by the runtime alone; a
  registered guard is a configuration error.

## D-901 — `admit_unjudged` names the leg no adapter describes

- **Touches:** row 12 (`ASSUMED`): a routed client with no adapter is `transport not judged`.
- **Built:** `TransportGuard.admit_unjudged(target)` decides the rule `transport not judged` the
  way `admit` decides a leg's findings. `RoutedTenantClientBase._create_client` calls it when
  `transport_leg` returns `None`.
- **Evidence:** `test_transport_binding.py::TestRoutedClients::test_a_client_without_an_adapter_is_not_judged`,
  `::test_without_an_adapter_enforce_refuses_and_an_exemption_admits`.
- **Class:** `spec-gap`: the row names the rule, not how a leg with no facts reaches the guard.
- **Proposed row:** none.

## D-902 — A finding is logged once per target and rule, exempt ones included

- **Touches:** row 7 (`ASSUMED`): "findings are warnings, logged once per target".
- **Built:** the guard logs `transport.leg.below_floor` once per `(target, rule)` in the process,
  with `exempt`, `enforce` and `production` beside it. An exempt target is logged too, since the
  exemption stops the refusal, not the finding.
- **Evidence:** `src/forze/application/contracts/transport/guard.py:28`;
  `test_transport_guard.py::TestTheDecision::test_only_enforce_in_production_without_an_exemption_refuses`;
  the break that skipped the de-duplication failed a test in `test_transport_guard.py`.
- **Class:** `spec-gap`: once per target would hide a second rule on the same target.
- **Proposed row:** amends row 7 — logged once per target and rule.

## D-903 — A local leg that may be plaintext needs a declaration in production

- **Touches:** row 10 (`ASSUMED`): a plaintext loopback or Unix leg needs a `LocalLeg`.
- **Built:** a loopback or Unix leg whose `encrypted` is not `True` is `local leg undeclared` in
  production without a matching `LocalLeg`, so `prefer` on a socket, whose encryption is unknown,
  is held to the declaration as plaintext is.
- **Evidence:** `test_transport_guard.py::TestFindings::test_a_local_leg_of_unknown_encryption_needs_a_declaration_too`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-904 — The undetermined rule skipped every local leg

- **Touches:** row 1 (`LOCKED`): every leg in production is TLS with chain and hostname
  verified, save an exemption or a declared plaintext local leg; row 12 (`ASSUMED`): an unknown
  fact is never a pass.
- **Built:** the first build applied `transport security undetermined` to tcp legs only, so a
  loopback `rediss` leg with a verify flag (chain unknown) had no finding at all. Fixed in
  `fix(core): find a local TLS leg with an unknown fact undetermined`: a local leg that is TLS is
  held to the same facts as any other, and only one that may be plaintext is left to the declaration
  (D-903). The Postgres integration leg on loopback now expects `sslmode=require` to report both its
  rules.
- **Evidence:** `test_transport_guard.py::TestFindings::test_a_local_tls_leg_with_an_unknown_fact_is_undetermined`
  (six cases, all failing before the fix);
  `tests/integration/test_forze_postgres/test_postgres_tls_floor.py::test_require_is_reported_and_still_connects`;
  restoring the tcp-only condition failed the unit test.
- **Class:** `drift`: rows 1 and 12 covered it and it was built otherwise.
- **Proposed row:** none; the code now matches the rows.

## D-905 — Targets for legs that are neither a step nor a routed client

- **Touches:** row 11 (`ASSUMED`): `<package>:<lifecycle step id or routed client name>`.
- **Built:** a client initialized outside a step is judged under `<package>:<ClassName>`
  (`forze_postgres:PostgresClient`, `forze_mongo:MongoClient`, `forze_redis:RedisClient`,
  `forze_http:HttpClient`, `forze_inference:InferenceHttpClient`, `forze_kms:AwsKmsClient`,
  `forze_kms:GcpKmsClient`, `forze_kms:YcKmsClient`, `forze_vault:VaultClient`). Each other
  connect site has a fixed name: `forze_postgres:rotation_verify`, `forze_postgres:durable_wakes`,
  `forze_mongo:rotation_verify`, `forze_cli:schema`, and `forze_identity:<component>` for
  `oidc_discovery`, `jwks`, `introspection`, `whoami`, `code_exchange` and `vk_public_info`. A
  routed client's target is `<package>:<ClassName>` unless `transport_target` names one.
- **Evidence:** `test_transport_binding.py::TestRoutedClients::test_without_a_target_the_class_names_one`;
  `test_kms_transport_floor.py::TestAws::test_a_refused_client_opens_no_session`;
  `test_vault_transport_floor.py::test_a_refused_client_is_never_built`;
  `test_schema_command.py::TestDiff::test_the_probe_judges_its_leg_before_it_connects`.
- **Class:** `spec-gap`.
- **Proposed row:** amends row 11 — a client outside a step is `<package>:<ClassName>`; a fixed
  connect site has a fixed name under its package.

## D-906 — Public names beside the five the RFC lists

- **Touches:** row 4 (`ASSUMED`): the five types live in `forze.application.contracts.transport`.
- **Built:** the module also exports `TransportGuardDepKey`, `DEFAULT_TRANSPORT_GUARD`,
  `transport_guard_of`, `TRANSPORT_REFUSED`, the eight rule names, `Channel`, `channel_of`,
  `is_loopback_host`, `env_proxy_set` and `url_leg`. Adapters in five packages read them.
- **Evidence:** `src/forze/application/contracts/transport/__init__.py`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-907 — One `LocalLeg` per target

- **Touches:** row 10 (`ASSUMED`).
- **Built:** a `TransportPolicy` declaring two local legs for one target is refused, so which one
  matches never depends on order.
- **Evidence:** `test_transport_guard.py::TestDeclarations::test_a_policy_declaring_a_target_twice_is_refused`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-908 — A posture reports by default

- **Touches:** row 7 (`ASSUMED`); row 21 (`ASSUMED`).
- **Built:** `ProductionPosture.transport` defaults to `TransportPolicy()`, so every posture
  judges its legs in report mode at TLS 1.2 without being asked, and a value that is not a
  `TransportPolicy` is refused.
- **Evidence:** `src/forze/application/execution/posture.py:315`;
  `test_transport_binding.py::TestThePosture::test_the_floor_reports_by_default`,
  `::test_a_transport_that_is_not_a_policy_is_refused`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-909 — The httpx context goes on the client, not on a transport with proxy mounts

- **Touches:** row 14 (`ASSUMED`): "Where forze builds an httpx transport, it carries the
  environment's proxies into it"; §5.4's httpx row; §9's proxy risk.
- **Built:** when the policy asks for a context and nothing is injected, `HttpClient`,
  `InferenceHttpClient` and the identity clients pass it as `httpx.AsyncClient(verify=…)`. httpx
  0.28.1 builds its own transport and its environment proxy mounts from that, so forze builds no
  transport and copies no mounts. Row 14's outcome holds: a leg's route never changes.
- **Evidence:** `test_http_transport_floor.py::TestRealPeers::test_a_policy_built_client_still_routes_through_the_environment_proxy`,
  `::test_the_policy_ca_verifies_a_good_peer`; the break that dropped `verify=` failed a test.
- **Class:** `discovery`.
- **Proposed row:** amends row 14 — the policy context is the client's `verify`, which keeps the
  environment's proxies.

## D-910 — What `HttpDepsModule`'s step does per kind of client

- **Touches:** row 5 (`ASSUMED`); row 11; row 12.
- **Built:** for an `HttpClient`, each static service is handed over with `admit_service`, judged
  now if the client is open and when it opens otherwise, and recorded once however often the
  runtime is entered. For a `RoutedHttpClient` nothing is judged at startup; each tenant's client
  judges the URL as a destination. For any other `HttpClientPort` the leg is judged as injected,
  so an `https` service is undetermined. A module with no static service adds no step.
- **Evidence:** `test_http_transport_floor.py::TestStaticServices::test_a_plaintext_service_refuses_the_boot`,
  `::test_a_client_forze_did_not_build_leaves_the_service_undetermined`,
  `::test_a_service_declared_again_is_judged_once_when_the_client_opens`,
  `::test_a_module_without_a_static_service_adds_no_step`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-911 — Where the adapters live

- **Touches:** §5.4: "Each package gets `kernel/transport.py` (proposal)".
- **Built:** the HTTP adapter is `forze_http/kernel/client/transport.py`, beside the client it
  serves. The identity legs share `forze_identity/_transport.py` (`admit_url`), since identity
  has no `kernel/`. The inference leg is `endpoint_leg` in `forze_inference/http/kernel/client.py`.
  Every other package has `kernel/transport.py`; the KMS ones are per backend.
- **Evidence:** the paths above.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-912 — `certifi` is imported directly

- **Touches:** row 14 (`ASSUMED`): "Trust anchors change only when `ca_file` is set".
- **Built:** a policy-built context for an httpx leg is given certifi's bundle as the driver's
  anchors, so adopting the policy keeps httpx's roots. `certifi` comes with httpx and is added to
  deptry's transitive-import list rather than declared.
- **Evidence:** `pyproject.toml:1326`;
  `test_transport_guard.py::TestTheClientContext::test_without_a_policy_ca_the_driver_s_is_used`.
- **Class:** `discovery`: the deptry gate refused the import.
- **Proposed row:** none.

## D-913 — The URL leg and the proxy check live in core

- **Touches:** row 4 (`ASSUMED`): `is_loopback_host` moves to the transport module.
- **Built:** `url_leg` and `env_proxy_set` moved there too, because urllib (`PyJWKClient`) and
  httpx read the same proxy environment. A leg an environment proxy carries records `proxied`
  and is a tcp leg, so a loopback URL behind a proxy is not local.
- **Evidence:** `test_http_transport_floor.py::TestTheLeg::test_an_environment_proxy_is_recorded_and_makes_loopback_remote`;
  `test_transport_guard.py::TestLocality::test_forze_http_keeps_exporting_the_same_predicate`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-914 — `TlsFloor` names TLS 1.0 and 1.1 for legs

- **Touches:** §5.1 (`TLS1_2`, `TLS1_3`); row 3 (`ASSUMED`).
- **Built:** `TlsFloor.TLS1_0` and `TLS1_1` exist so a leg can say its driver was told to allow
  them (libpq's `ssl_min_protocol_version=TLSv1`, redis-py's `ssl_min_version`), which is then
  `TLS floor below policy`. Otherwise the floor would be unknown and the finding undetermined. A
  `TransportPolicy` refuses either.
- **Evidence:** `test_transport_guard.py::TestDeclarations::test_a_policy_cannot_ask_for_a_legacy_floor`,
  `::TestFindings::test_a_legacy_floor_a_leg_allows_is_below_the_default`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-915 — Three libpq facts the RFC states otherwise or leaves out

- **Touches:** §6: "`require` is reported as `certificate verification off`"; row 14
  (`ASSUMED`); row 16 (`ASSUMED`).
- **Built:**
  - **`require`.** libpq verifies the chain under `require` when a root certificate file is
    present, which a leg read without I/O cannot know, so the chain is undetermined and the
    hostname check off. `require` is never a pass either way.
  - **A service file.** A `service` in the string or `PGSERVICE` can set any setting from a file
    forze does not read, so a setting the string does not give is unknown.
  - **A string that does not parse.** `leg` and `apply` refuse it with `postgres_dsn_invalid`,
    without its text and without psycopg's message as a cause, so `PostgresClient.initialize`
    now refuses it before a pool exists. This is in the changelog under Changed.
- **Evidence:** `test_postgres_transport_floor.py::TestTheLeg::test_facts_and_findings`,
  `::test_a_string_that_does_not_parse_is_refused_without_its_text`; the breaks that verified
  the chain under `require`, ignored the service file and dropped `from None` each failed a test.
- **Class:** `spec-gap`.
- **Proposed row:** amends §6 — `require` is reported as hostname verification off and
  undetermined.

## D-916 — Rotation checks take the guard of the client they rotate for

- **Touches:** row 5 (`ASSUMED`): rotation-target verification is a connect site.
- **Built:** `PostgresRotationTarget` and `MongoRotationTarget` judge their verification
  connection with the guard of a `PostgresClient`/`RoutedPostgresClient` or
  `MongoClient`/`RoutedMongoClient`, and with the default guard otherwise.
- **Evidence:** `test_postgres_transport_floor.py::TestWhereItIsAdmitted::test_the_rotation_verify_connection_is_judged_with_the_client_s_guard`;
  `test_mongo_transport_floor.py::TestWhereItIsAdmitted::test_the_rotation_verify_client_is_judged_with_the_client_s_guard`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-917 — The wake listener's guard comes from the recovery step

- **Touches:** row 5 (`ASSUMED`): the durable wake listener is a connect site.
- **Built:** `PostgresDurableRunWakes.bind_transport_guard` is called by the durable recovery
  startup step in `forze_kits`, found with `getattr`, since the step holds the wake source as a
  port that has no such method. `listen` admits its leg before it connects.
- **Evidence:** `src/forze_kits/integrations/durable/lifecycle.py:304`;
  `test_postgres_transport_floor.py::TestWhereItIsAdmitted::test_the_recovery_step_binds_the_runtime_s_guard_to_its_wake_source`,
  `::test_the_wake_listener_is_judged_before_it_connects`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-918 — `forze schema` judges with the default guard

- **Touches:** row 5 (`ASSUMED`).
- **Built:** the command builds no runtime and has no posture, so its probe and its client are
  judged with `DEFAULT_TRANSPORT_GUARD` under `forze_cli:schema`: reported, never refused.
- **Evidence:** `test_schema_command.py::TestDiff::test_the_probe_judges_its_leg_before_it_connects`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-919 — pymongo's options are read unvalidated

- **Touches:** §5.4's pymongo row; row 3 (`ASSUMED`).
- **Built:** `split_options(validate=False)`, with the booleans read by the adapter, because
  pymongo's validation opens `tlsCAFile` and a leg is read without I/O. pymongo has no option
  that raises the TLS floor, so a TLS 1.3 policy floor is `TLS floor below policy`.
- **Evidence:** `test_mongo_transport_floor.py::TestTheLeg::test_facts_and_findings`,
  `::test_a_tls13_floor_is_below_what_pymongo_can_be_told`.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-920 — A TLS option turns pymongo's TLS on

- **Touches:** §5.4's pymongo row (`tls`/`ssl`, `mongodb+srv`).
- **Built:** without `tls`, pymongo turns TLS on when a TLS file option is set or a TLS flag is set
  to false. The first build read such a string as plaintext and skipped its CA fill; found while
  writing the transport page and fixed in `fix(mongo): read the TLS a connection string implies from
  its options`.
- **Evidence:** `test_mongo_transport_floor.py::TestTheLeg::test_facts_and_findings` (the
  `tlsCAFile`, `tlsAllowInvalidHostnames=false` and `tlsInsecure=false` cases),
  `::TestTheFill::test_a_tls_option_alone_is_a_tls_leg_to_fill`; both breaks of the implication
  failed a test.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-921 — redis-py adds a CA file to the system's roots

- **Touches:** row 14 (`ASSUMED`): "Trust anchors change only when `ca_file` is set".
- **Built:** redis-py loads `ssl_ca_certs` into a default context, so the policy's `ca_file`
  adds a root where libpq's `sslrootcert` and pymongo's `tlsCAFile` replace them. Row 14 holds;
  what a CA file means differs by driver, and the transport page says so.
- **Evidence:** `tests/integration/test_forze_redis/test_redis_tls_floor.py::test_a_verified_leg_with_the_policy_ca_is_admitted`;
  `test_redis_transport_floor.py::TestTheFill::test_a_ca_file_and_a_tls13_floor_fill_a_tls_url`.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-922 — The AWS KMS leg takes no policy context

- **Touches:** §5.4's aiobotocore row: "yes: `AioConfig(connector_args={"ssl_context": …})`";
  row 12 (`ASSUMED`); row 13 (`ASSUMED`).
- **Built:** under aiobotocore 2.25.1 and aiohttp 3.14, a `connector_args` `ssl_context` raises
  `ValueError` when the connector is built, because aiobotocore also passes `ssl=`. The leg
  therefore says `policy_context=False`, and a TLS 1.3 policy floor is `TLS floor below policy`.
  Whether the hostname is checked is not shown by aiobotocore's settings, so it is undetermined,
  as is the chain when an environment proxy carries the leg. Under enforce, an AWS KMS leg in
  production is refused unless its target is exempt. The endpoint is read from the argument,
  then `AWS_ENDPOINT_URL_KMS` and `AWS_ENDPOINT_URL` unless
  `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` is true, then the regional `https` default.
- **Evidence:** building the connector inside a running loop,
  `AIOHTTPSession(connector_args={"ssl_context": ssl.create_default_context()})._create_connector(None)`,
  raises `ValueError: verify_ssl, ssl_context, fingerprint and ssl parameters are mutually exclusive`
  (`aiobotocore/httpsession.py`, `_create_connector`, passes `ssl=ssl_context or False` beside
  `**self._connector_args`); `test_kms_transport_floor.py::TestAws`.
- **Class:** `discovery`.
- **Proposed row:** amends §5.4's aiobotocore row — no policy context until a mechanism is
  established by a real handshake; the P2 aiobotocore packages inherit the question.

## D-923 — GCP, Yandex Cloud and Vault take no policy context

- **Touches:** §5.4's gRPC and hvac rows; §10's "context reachability for hvac"; row 16
  (`ASSUMED`): an emulator leg is a development leg.
- **Built:**
  - **gRPC.** GCP and Yandex Cloud KMS legs are gRPC core's TLS, chain and hostname verified, at
    TLS 1.2; a TLS 1.3 policy floor is `TLS floor below policy`.
  - **The emulator.** A GCP emulator endpoint is plaintext. On loopback or a `unix:` socket it is
    a local leg, so in production it needs a `LocalLeg` or an exemption; elsewhere it is
    `plaintext transport`.
  - **Vault.** `verify=False` turns off the chain and the hostname check. As §10 says, a leg that
    would need a policy-built context is undetermined until a handshake settles hvac, so under a
    TLS 1.3 policy floor the Vault leg's floor is unknown.
- **Evidence:** `test_kms_transport_floor.py::TestGcp`, `::TestYc`;
  `test_vault_transport_floor.py::test_under_a_tls13_floor_the_leg_s_floor_is_undetermined`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-924 — An inference endpoint is admitted before its transport exists

- **Touches:** §5.4's httpx row (`InferenceHttpClient.initialize`, per endpoint); row 12.
- **Built:** `InferenceHttpClient.initialize` admits the endpoint leg before a transport or a
  transport factory is used; a factory counts as injected, so an `https` endpoint over it is
  undetermined. The routed client judges each tenant's endpoint.
- **Evidence:** `test_inference_transport_floor.py::test_a_refused_endpoint_builds_no_transport`,
  `::test_a_transport_forze_did_not_build_is_undetermined`, `::test_a_tenant_endpoint_leg`.
- **Class:** `discovery`: the factory runs inside `initialize`, so the leg has to be judged
  before it.
- **Proposed row:** none.

## D-925 — `TransportPolicy` stays a posture field

- **Touches:** row 24 (`OPEN`); row 21 (`ASSUMED`).
- **Built:** the floor stays on `ProductionPosture.transport`. RFC 0100's `CryptoPolicy` is now
  built and is wired through `CryptoDepsModule(required_crypto=…)`, which defaults to `None`. The
  two share no field, so folding the floor in removes no second source of truth, and it would
  make the floor depend on a crypto policy being wired, which row 24 rules out.
- **Evidence:** `src/forze/application/execution/crypto/module.py:108`;
  `src/forze/application/execution/posture.py:315`.
- **Class:** `spec-gap` (an `OPEN` row decided for P1).
- **Proposed row:** settles row 24, `ASSUMED` — `TransportPolicy` stays on the posture; RFC 0112
  maps transport into `CryptoEvidence` without moving the floor.

## D-926 — Row 8 stays open

- **Touches:** row 8 (`OPEN`): when `enforce` becomes the default.
- **Built:** nothing. `enforce` defaults to `False` (row 7). The row is a release decision for the
  maintainers, to be made from the warnings report mode produces in deployments.
- **Evidence:** `src/forze/application/contracts/transport/policy.py:170`.
- **Class:** `spec-gap` (an `OPEN` row left open).
- **Proposed row:** none.

## D-927 — Row 18 stays open

- **Touches:** row 18 (`OPEN`): how the inbound guard learns the deployment is production.
- **Built:** nothing; the inbound guard is P4.
- **Evidence:** no diff under `src/forze_fastapi`, `src/forze_socketio` or `src/forze_mcp`.
- **Class:** `spec-gap` (an `OPEN` row left open).
- **Proposed row:** none.

## D-928 — Row 19 stays open

- **Touches:** row 19 (`OPEN`): the default `max_credential_bytes`.
- **Built:** nothing; the credential cap is P4 and settles with RFC 0109.
- **Evidence:** as D-927.
- **Class:** `spec-gap` (an `OPEN` row left open).
- **Proposed row:** none.

## D-947 — The MongoDB reader split a string where pymongo does not

- **Touches:** row 1 (`LOCKED`); row 2 (`LOCKED`): a leg is judged from its effective settings;
  §5.4's pymongo row.
- **Built:** the first build split on the first `/` and read the options after it. pymongo splits on
  the first `?`, and takes a query straight after the host. So
  `mongodb+srv://…@cluster.example?tls=false` or `?tlsInsecure=true` was read with no options, as
  verified TLS, and admitted under enforce in production while pymongo's pool had no TLS or skipped
  verification. Raised by a review of the branch. Fixed in `fix(mongo): split a connection string
  where pymongo splits it`: the leg now comes from pymongo's own splitter,
  `uri_parser_shared._validate_uri(validate=False)`, which neither resolves an SRV name nor opens a
  CA file.
- **Evidence:** `src/forze_mongo/kernel/transport.py:43`;
  `test_mongo_transport_floor.py::TestTheLeg::test_the_options_are_read_wherever_the_query_starts`
  (`host?q`, `host:port?q`, `host/?q`, `host/db?q`, and SRV with and without the slash; the four
  without a slash failed before the fix); restoring the slash-first split failed it.
- **Class:** `drift`: rows 1 and 2 covered it and it was built otherwise.
- **Proposed row:** none; the code now matches the rows.

## D-948 — A string pymongo accepts no longer fails initialize

- **Touches:** row 2 (`LOCKED`); row 7 (`ASSUMED`): report mode refuses nothing (D-908).
- **Built:** the same split read `db.example:27017?tls=true` with the query in the port, so
  `MongoClient.initialize` raised `mongo_uri_invalid` in report mode with no posture, though
  pymongo accepts the string. Raised by a review of the branch. Fixed by the same change as
  D-947; a string still fails only where pymongo's own parser refuses it.
- **Evidence:** `test_mongo_transport_floor.py::TestTheLeg::test_a_string_pymongo_accepts_is_never_refused_by_the_reader`
  (each string is first built by `AsyncMongoClient(connect=False)`; three of five failed before
  the fix).
- **Class:** `drift`: the leg was not read from the settings pymongo uses, and report mode
  refused.
- **Proposed row:** none.

## D-949 — Each Postgres host is judged with its own address

- **Touches:** row 1 (`LOCKED`); row 2 (`LOCKED`); §5.4's libpq row (`host` as a socket
  directory).
- **Built:** the first build read `hostaddr` in place of the whole host list and dropped empty
  values. With `host=sidecar,db.remote hostaddr=127.0.0.1,` libpq goes on to the second host by
  name, but the leg read loopback; an explicit `hostaddr=''` stops libpq reading `PGHOSTADDR`, but
  the leg read it; `host=/tmp,db.remote sslmode=verify-full` read as encrypted TCP and hid the
  plaintext socket hop. Raised by a review of the branch. Fixed in `fix(postgres): judge each host
  in a list with its own address`: each host is judged with its own `hostaddr` entry and the worst
  channel kept, an empty value counts as set, and a list mixing a socket with a network host is
  plaintext on TCP, which no one `LocalLeg` covers. A host whose address a service file may set
  stays undetermined.
- **Evidence:** `src/forze_postgres/kernel/transport.py:85`;
  `test_postgres_transport_floor.py::TestTheLeg::test_each_host_is_judged_with_its_own_address`
  (six of seven cases failed before the fix; the eighth, `service-address`, was added when a break
  survived); each of the seven breaks of the per-host reading now fails a test, the
  `service-address` one only since that case.
- **Class:** `drift`.
- **Proposed row:** none.

## D-950 — A policy-built httpx context keeps the roots httpx trusts

- **Touches:** row 14 (`ASSUMED`): a fill changes only what the policy asks for; D-912.
- **Built:** a TLS 1.3 floor with no CA file built its context on certifi's bundle alone. httpx
  reads `SSL_CERT_FILE` and `SSL_CERT_DIR` first, so a deployment trusting its own CA that way lost
  it once the policy asked for a floor, in report mode too. Raised by a review of the branch. Fixed
  in `fix(http): keep the roots httpx trusts in a policy-built context`:
  `TransportPolicy.client_context(driver_default=...)` starts from the driver's own default context
  when `ca_file` is unset and only tightens it. The HTTP, inference and identity httpx legs pass
  `httpx.create_ssl_context`, httpx's public builder; JWKS keeps the system store. This supersedes
  D-912: `certifi` is no longer imported and its deptry entry is gone.
- **Evidence:** `src/forze/application/contracts/transport/policy.py:241`;
  `test_http_transport_floor.py::TestRealPeers::test_a_floor_alone_keeps_the_anchors_httpx_reads_from_the_environment`
  and its twins in `test_inference_transport_floor.py` and `test_identity_transport_floor.py`
  (all three failed before the fix); `::test_a_policy_context_starts_from_httpx_s_own_default` in
  each, and `TestTheContextBase` for the five identity callers, added when breaks that built from
  the system store survived, since OpenSSL reads `SSL_CERT_FILE` too.
- **Class:** `drift`: row 14 covered it and it was built otherwise.
- **Proposed row:** none.

## D-951 — An open client is judged again under a later guard

- **Touches:** row 1 (`LOCKED`); D-905's targets.
- **Built:** each client admitted its leg only while opening, and `initialize` returned early on an
  open client. A client a test or an earlier step had opened with the default guard was never
  judged by the enforcing guard a later step brought, so its leg passed in production under
  enforce. Raised by a review of the PR. Fixed in `fix: judge an open client's leg under a later
  guard`: the nine judged clients keep the leg they opened, and an `initialize` that brings a guard
  judges that leg under its own target and raises where the guard refuses it. `HttpClient` also
  judges its admitted services, and every later destination, with the new guard. `PostgresClient`
  and `MongoClient` carry the new guard for the connections opened beside them. A leg's facts
  still follow the policy the client was built on.
- **Evidence:** `src/forze_postgres/kernel/client/client.py:585`,
  `src/forze_http/kernel/client/client.py:474`; `TestAnOpenClient` in the Postgres, MongoDB, KMS
  and HTTP floor suites, and `test_a_later_guard_judges_an_open_client_s_leg` in the Redis, Vault
  and inference ones (all twelve failed before the fix).
- **Class:** `drift`: row 1 covered it and it was built otherwise.
- **Proposed row:** none.

## D-952 — A MongoDB boolean counts only as exactly `true` or `false`

- **Touches:** row 2 (`LOCKED`); D-919.
- **Built:** the reader lowercased a boolean option, so `tls=TRUE` read as verified TLS. pymongo
  takes only exactly `true` or `false`, drops any other spelling with a warning, and connected in
  plaintext, so the leg passed under enforce. Raised by a review of the branch. Fixed in
  `fix(mongo): read a boolean option only as exactly true or false`: any other spelling is
  unknown, and the leg is undetermined.
- **Evidence:** `src/forze_mongo/kernel/transport.py:56`;
  `test_mongo_transport_floor.py::TestTheLeg::test_the_reader_states_no_fact_the_driver_contradicts`,
  which compares the reader with the pool context `AsyncMongoClient(connect=False)` builds for
  eleven TLS options and ten spellings (twenty failed before the fix), and the `tls=TRUE` case of
  `::test_facts_and_findings`, which had asserted the wrong reading.
- **Class:** `drift`: the leg was not read from the settings pymongo uses.
- **Proposed row:** none.

## D-953 — A MongoDB seed that is not direct reaches the members it names

- **Touches:** row 1 (`LOCKED`); row 2 (`LOCKED`); D-903.
- **Built:** a loopback seed read as a local leg, so a `LocalLeg` admitted it. Without
  `directConnection=true` pymongo goes on to the members the seed's replica set names: against a
  one-member set advertising its bridge address, `mongodb://127.0.0.1:<port>/` and a Unix socket
  seed both opened their pool to `172.17.0.5:27017` in plaintext. Raised by a review of the
  branch, which excepted a single socket seed; the socket run showed it reaches the member too.
  Fixed in `fix(mongo): read a seed that is not direct as a network leg`: the seed's own channel
  counts only with `directConnection=true` or `loadBalanced=true`, read exactly; any other seed
  list is `tcp`, and TLS over a socket seed stays undetermined. The `LocalLeg` path needs no change:
  such a leg is no longer local, so no declaration matches it.
- **Evidence:** `src/forze_mongo/kernel/transport.py:104`;
  `test_mongo_transport_floor.py::TestTheLeg::test_a_seed_that_is_not_direct_reaches_the_members_it_names`
  (all eight failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-954 — `sslrootcert=system` makes libpq's unset `sslmode` `verify-full`

- **Touches:** row 2 (`LOCKED`); D-915.
- **Built:** with `sslmode` unset the reader took `prefer`. libpq 16 and later take `verify-full`
  when `sslrootcert` is `system`, from the string or `PGSSLROOTCERT`, and refuse any weaker
  `sslmode` beside it, `verify-ca` included, as the libpq docs state and `PQconnectStart` reports.
  The leg read a verified connection as one that may fall back to plaintext. Raised by a review of
  the branch. Fixed in `fix(postgres): read sslrootcert=system as verify-full by default`. A
  weaker `sslmode` written beside `system` keeps its own reading, since libpq connects nothing.
- **Evidence:** `src/forze_postgres/kernel/transport.py:145`;
  `test_postgres_transport_floor.py::TestTheLeg::test_an_unset_sslmode_reads_as_libpq_s_default`
  (compares with the `sslmode` libpq reports; the keyword, URI and variable forms failed before the
  fix), `::test_before_libpq_16_system_is_a_file_name`.
- **Class:** `drift`.
- **Proposed row:** none.

## D-955 — A served-model request to another origin is its own leg

- **Touches:** row 1 (`LOCKED`); D-924; row 25's destination hook.
- **Built:** `InferenceHttpClient.post_json` sent a path given as a full URL wherever it pointed,
  past the leg admitted for the base URL. Raised by a review of the PR. Fixed in
  `fix(inference): judge a request to another origin before it is sent`: a request hook judges any
  request to another scheme, host or port under the client's target and the guard it holds.
- **Evidence:** `src/forze_inference/http/kernel/client.py:234`;
  `test_inference_transport_floor.py::test_a_request_to_another_origin_is_judged_before_it_is_sent`,
  `::test_a_later_guard_judges_each_request_to_another_origin` (both failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-956 — A rotation check reads the guard through its client, else the scope's

- **Touches:** row 1 (`LOCKED`); D-916.
- **Built:** the MongoDB and Postgres rotation targets took the client's guard only from forze's
  own client classes, so a client that wraps one verified the pending credential under the
  default guard, which never refuses. Raised by a review of the PR. Fixed in `fix(kits): judge a
  rotation check with the guard behind its client`: a target reads `transport_guard` through
  whatever client it holds, and else uses the guard the rotator binds from the scope the rotation
  runs in.
- **Evidence:** `src/forze_mongo/adapters/rotation_target.py:238`,
  `src/forze_postgres/adapters/rotation_target.py:268`,
  `src/forze_kits/integrations/secrets/rotator.py:279`;
  `test_a_client_that_wraps_another_lends_the_rotation_check_its_guard` and
  `test_a_client_with_no_guard_leaves_the_rotation_check_the_bound_one` in the MongoDB and Postgres
  floor suites, `test_rotator.py::test_the_rotator_binds_the_scope_s_guard_before_a_verify` (all
  five failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-957 — Vault takes the policy's CA file where `verify` is left `True`

- **Touches:** row 14 (`ASSUMED`); supersedes D-923's Vault part for the CA file only.
- **Built:** the Vault client never read the policy's `ca_file`, so a private-CA Vault failed
  verification under a policy that named its CA. Raised by a review of the PR. Fixed in
  `fix(vault): fill the policy CA file where verify is left True`: the CA file becomes `verify` for
  the leg, the session and hvac, where `verify` is left `True` and requests reads no
  `REQUESTS_CA_BUNDLE` or `CURL_CA_BUNDLE` for the URL. requests reads neither for a loopback
  Vault, whose session ignores the environment. A TLS 1.3 floor still reaches no Vault context.
- **Evidence:** `src/forze_vault/kernel/transport.py:19`;
  `test_vault_transport_floor.py::test_a_policy_ca_fills_only_a_verify_left_true`,
  `::test_the_policy_ca_verifies_a_real_peer` (all eight failed before the fix).
- **Class:** `drift`: row 14 covered it and it was built otherwise.
- **Proposed row:** none.

## D-958 — Which target each HTTP leg is judged under

- **Touches:** D-905; D-910.
- **Built:** the pages said every service, tenant service and request leaving a base URL is judged
  under `http_service:<name>`. Only a static service and a tenant service with its own
  `secret_ref_for_tenant` are. A tenant service on the shared `RoutedHttpClient`, and a request or
  redirect that leaves an admitted base URL, are judged under the client's own target, which is
  the client's leg, not the service's. Raised by a review of the PR. Fixed in `docs(http): name
  the target each HTTP leg is judged under`; the code is unchanged.
- **Evidence:** `pages/docs/integrations/http.md:238`,
  `src/forze_http/execution/deps/factories.py:82`;
  `test_http_transport_floor.py::TestDestinations::test_a_request_leaving_a_service_s_base_url_is_judged_under_the_client_s_target`,
  `::TestRoutedTenants::test_a_tenant_service_on_the_shared_client_is_judged_under_the_client_s_target`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-959 — The code exchange takes its guard from the caller

- **Touches:** D-905; D-908.
- **Built:** `exchange_authorization_code` (VK, Telegram) is a function a handler calls, not a
  client a step opens, so no step hands it a guard; without `transport_guard` its token endpoint
  leg is reported and never refused. Kept: reaching the scope's guard without an argument would
  need global state. Raised by a review of the PR. Documented in `docs(identity): say how the code
  exchange takes the scope's guard`: both docstrings, the social sign-in recipe and the transport
  page say to pass `transport_guard_of(ctx.deps)`.
- **Evidence:** `src/forze_identity/builtin/idp/vk/exchange.py:94`,
  `src/forze_identity/builtin/idp/telegram/exchange.py:87`,
  `pages/docs/running-in-prod/transport-security.md:95`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-978 — A destination is judged by the proxy its client was built with

- **Touches:** row 2 (`LOCKED`); D-909; row 25's destination hook.
- **Built:** the HTTP and served-model clients judged a later destination from the proxy
  environment as it stood at request time. httpx reads that environment once, when the client is
  built, and keeps its mounts, so a proxy unset after the client opened made a proxied loopback
  request read as local, and a matching `LocalLeg` admitted it. Raised by a second review of the
  PR. Fixed in `fix: judge a destination by the proxy its client was built with`: each client
  keeps the schemes a proxy carried at construction, and `url_leg` takes them in place of the
  environment.
- **Evidence:** `src/forze/application/contracts/transport/policy.py:327`,
  `src/forze_http/kernel/client/client.py:517`, `src/forze_inference/http/kernel/client.py:250`;
  `test_http_transport_floor.py::TestDestinations::test_a_destination_keeps_the_proxy_the_client_was_built_with`,
  `test_inference_transport_floor.py::test_a_destination_keeps_the_proxy_the_client_was_built_with`
  (both failed before the fix).
- **Class:** `drift`: the leg was not read from the settings httpx uses.
- **Proposed row:** none.

## D-979 — A client opened before the runtime takes the runtime's guard

- **Touches:** row 1 (`LOCKED`); D-951; D-910.
- **Built:** an `HttpClient` opened before the runtime, with no HTTP lifecycle step to open it,
  kept the report-only guard it opened with, so the static-service step admitted a plaintext
  service under it under enforce. Raised by a second review of the PR. Fixed in `fix(http): judge
  a client opened before the runtime with its guard`: the step passes the runtime's guard to
  `admit_service`, and an open client holding another judges every open leg with it and admits
  every destination with it from then on.
- **Evidence:** `src/forze_http/kernel/client/client.py:498`, `:526`,
  `src/forze_http/execution/deps/module.py:39`;
  `test_http_transport_floor.py::TestStaticServices::test_a_client_opened_before_the_runtime_takes_the_runtime_s_guard`,
  `::test_it_admits_every_destination_with_it_from_then_on` (both failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-980 — A routed client drops tenant clients built under a replaced guard

- **Touches:** row 1 (`LOCKED`); D-951.
- **Built:** a routed client started without a guard cached each tenant client it built under the
  default, and a later startup that brought an enforcing guard kept serving them unjudged. Raised
  by a second review of the PR. Fixed in `fix(tenancy): drop tenant clients built under a guard
  since replaced`: a startup with another guard evicts every cached tenant client, one in use when
  its last use ends, so its next access builds it under the new guard. The eviction walks the
  registry's own keys, which reach a tenant whose fingerprint aged out of the fingerprint cache.
- **Evidence:** `src/forze/application/contracts/tenancy/routed_client_base.py:133`,
  `src/forze/application/contracts/tenancy/registry.py:168`;
  `test_transport_binding.py::TestRoutedClients::test_a_later_guard_drops_the_clients_built_before_it`,
  `test_registry.py::test_evict_all_reaches_a_tenant_whose_fingerprint_aged_out` (all three failed
  before the fix), `test_transport_binding.py::TestRoutedClients::test_the_same_guard_again_keeps_them`.
- **Class:** `drift`.
- **Proposed row:** none.

## D-981 — A pending credential passes the client's guard and the scope's

- **Touches:** row 1 (`LOCKED`); supersedes D-956's order.
- **Built:** D-956 took the client's guard first and the scope's only without one. A client opened
  without a guard exposes the default, which then came first, so the scope's enforcing guard never
  judged the pending connection. Raised by a second review of the PR. Fixed in `fix: judge a
  pending credential with both guards before applying it`: `judging_guards` returns every distinct
  guard among the client's and the scope's, without one equal to the default where another is
  found, and each must admit the leg; the first one's policy builds the connection. A guard
  equal to the default but not the same object still came first; `fix: let a guard equal to the
  default not outrank the scope's` compares them by value. Kept: the rotator binds the scope's
  guard on the target just before each use, as D-956 built it.
- **Evidence:** `src/forze/application/contracts/transport/guard.py:172`,
  `src/forze_mongo/adapters/rotation_target.py:240`,
  `src/forze_postgres/adapters/rotation_target.py:271`;
  `test_a_client_opened_without_a_guard_leaves_the_rotation_check_the_bound_one` in the MongoDB and
  Postgres floor suites (both failed before the fix),
  `test_postgres_transport_floor.py::TestWhereItIsAdmitted::test_the_verify_connection_takes_the_scope_s_policy_over_a_default_guard`
  (failed before the second commit), and the `reporting` case of
  `test_apply_judges_the_pending_leg_before_the_password_changes` in both suites, where the
  client's own guard is not the default.
- **Class:** `drift`.
- **Proposed row:** none.

## D-982 — A pending credential is judged before it is applied

- **Touches:** D-956; D-916.
- **Built:** `apply` set the pending password before `verify` judged the pending connection, so a
  refusal at `verify` left a single-role deployment's primary secret on the old password. Raised
  by a second review of the PR. Fixed in the same commit as D-981: the MongoDB and Postgres
  targets judge the pending leg, with the same guards and target, before `updateUser` or
  `ALTER ROLE` runs.
- **Evidence:** `src/forze_mongo/adapters/rotation_target.py:212`,
  `src/forze_postgres/adapters/rotation_target.py:228`;
  `test_apply_judges_the_pending_leg_before_the_password_changes` in the MongoDB and Postgres floor
  suites (both failed before the fix).
- **Class:** `spec-gap`: the RFC places the check at the verify connection only.
- **Proposed row:** none.

## D-983 — A factory two scopes share hands each its own guard

- **Touches:** row 1 (`LOCKED`); D-905; D-951.
- **Built:** the introspection, whoami and OIDC preset factories, and the HTTP service factory's
  tenant-routed client, kept one object for every scope that resolved them and bound a guard to
  it: the last scope's for introspection and whoami, the first scope's for the others. Raised by a
  second review of the PR for the three identity factories; the HTTP service factory was found
  with them. Fixed in `fix: hand each scope a verifier or client under its own guard`:
  introspection and whoami hand each call a copy carrying its scope's guard over the one verdict
  cache, and the preset and the HTTP service factory keep one verifier or routed client per scope
  guard, each with its own key-set client or tenant pool.
- **Evidence:** `src/forze_identity/oidc/introspection.py:493`,
  `src/forze_identity/oidc/whoami.py:363`, `src/forze_identity/oidc/preset.py:239`,
  `src/forze_http/execution/deps/factories.py:55`;
  `test_identity_transport_floor.py::TestAFactorySharedByTwoScopes` (all three failed before the
  fix), `test_http_transport_floor.py::TestRoutedTenants::test_a_later_scope_does_not_lend_an_earlier_one_its_guard`
  (failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-984 — The AWS endpoint is the one botocore resolves

- **Touches:** row 2 (`LOCKED`); D-922.
- **Built:** the AWS KMS reader took an endpoint from the argument or `AWS_ENDPOINT_URL_KMS` and
  `AWS_ENDPOINT_URL` only, so a profile whose shared config sets `endpoint_url`, directly or in a
  `services` section, read as regional `https` while aiobotocore sent to the profile's endpoint.
  Raised by a second review of the PR. Fixed in `fix(kms): read the AWS endpoint the profile
  configures`: the reader asks botocore's `ConfiguredEndpointProvider`, honouring
  `ignore_configured_endpoint_urls`, and a config file it cannot read leaves the leg
  undetermined. The session code is unchanged.
- **Evidence:** `src/forze_kms/aws/kernel/transport.py:21`;
  `test_kms_transport_floor.py::TestAws::test_the_endpoint_is_the_one_botocore_resolves`, which
  compares the reader with the `endpoint_url` a botocore client resolves for seven configurations
  (three failed before the fix), `::test_a_config_file_that_cannot_be_read_leaves_the_leg_undetermined`
  (failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-985 — A host a service file may set keeps the leg undetermined

- **Touches:** row 2 (`LOCKED`); D-915; D-949.
- **Built:** under a service, a host or address only the service file could supply read as a TCP
  host, so `service=app sslmode=verify-full ssl_min_protocol_version=TLSv1.2` read as verified TLS.
  The file may name a socket directory, over which libpq ignores `sslmode`. Raised by a second
  review of the PR. Fixed in `fix(postgres): leave a socket or GSSAPI leg's TLS facts
  undetermined`: the channel is undetermined unless it is TCP whatever the file sets, an address
  for every host or a network host, and an undetermined channel leaves the TLS facts undetermined.
- **Evidence:** `src/forze_postgres/kernel/transport.py:93`;
  `test_postgres_transport_floor.py::TestTheLeg::test_a_channel_a_service_may_decide_stays_undetermined`
  (`no-host` and `socket-host` failed before the fix),
  `::test_libpq_takes_the_socket_a_service_names`, which reads the host libpq takes from a service
  file (failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-986 — libpq prefers GSSAPI encryption to TLS

- **Touches:** row 2 (`LOCKED`); row 12 (`ASSUMED`); D-915.
- **Built:** the reader took TLS facts from `sslmode` alone. libpq uses GSSAPI encryption in
  preference to TLS, whatever `sslmode` says, unless `gssencmode` is `disable`, as its docs state.
  Its default is `prefer` in a build with GSSAPI, and `disable` in psycopg's binary build, which
  still has GSSAPI. Raised by a second review of the PR. Fixed in the same commit as D-985: the
  reader takes `gssencmode` from the string, `PGGSSENCMODE`, a service file (unknown) or libpq's
  own default, and leaves the TLS facts undetermined where it is not `disable`. A deployment that
  relies on TLS sets `gssencmode=disable`.
- **Evidence:** `src/forze_postgres/kernel/transport.py:150`;
  `test_postgres_transport_floor.py::TestTheLeg::test_a_leg_gssapi_may_carry_has_no_tls_facts`
  (four cases failed before the fix), `::test_the_gssapi_default_is_the_one_libpq_reports`.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-988 — Correction: a declared local leg GSSAPI may carry is held to the TLS it asks for

- **Touches:** row 1 (`LOCKED`); corrects close-out row 1's claim that "an unknown fact is a
  finding on every leg that may be TLS (D-904)", and D-986's "leaves the TLS facts undetermined
  where it is not `disable`".
- **Built:** D-986 dropped every TLS fact where GSSAPI may carry a leg. On a loopback leg that
  meant one that may be plaintext with nothing known, which a matching `LocalLeg` admits (D-903),
  so `host=127.0.0.1 gssencmode=prefer sslmode=require` was admitted with no finding while the
  same string with `gssencmode=disable` was refused for its unverified hostname and its unknown
  chain. Raised by a third review of the PR. Fixed in `fix(postgres): judge the TLS a
  GSSAPI-capable local leg asks for`: only whether the leg is TLS is undetermined there, and the
  chain, hostname and floor facts of the `sslmode` it asks for are kept. A remote leg stays
  undetermined, as D-986 built it. Settled: a `LocalLeg` still admits a leg whose encryption is
  unknown, since it admits a plaintext one, but every fact known of the TLS such a leg asks for is
  judged. The claim as it holds: an unknown fact is a finding on a leg known to be TLS or not
  local; a local leg that may not be TLS is judged by its declaration and by the facts known of
  the TLS it asks for. A leg on libpq before 14 with no `ssl_min_protocol_version` has no known
  floor, so a declared one GSSAPI may carry is admitted where `gssencmode=disable` would leave it
  undetermined. The D-986 test `test_a_leg_gssapi_may_carry_has_no_tls_facts` is now
  `test_a_leg_gssapi_may_carry_is_undetermined`.
- **Evidence:** `src/forze_postgres/kernel/transport.py:210`,
  `src/forze/application/contracts/transport/guard.py:103`;
  `test_postgres_transport_floor.py::TestTheLeg::test_a_declared_local_leg_gssapi_may_carry_is_held_to_the_tls_it_asks_for`
  (`prefer`, `require` and `verify-ca` failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-989 — A false MongoDB topology option is read as pymongo's client reads it

- **Touches:** row 2 (`LOCKED`); D-947; D-948.
- **Built:** the reader parsed a string unvalidated, so pymongo's topology checks saw
  `directConnection=false`, `loadBalanced=false` or `srvMaxHosts=0` as a set string and refused a
  multi-host string `AsyncMongoClient` accepts: a client failed to initialize, and a rotation
  halted before `updateUser`, in report mode too. Raised by a third review of the PR for
  `directConnection`; `loadBalanced` and `srvMaxHosts` were found with it. Fixed in `fix(mongo):
  read a false topology option as pymongo's client does`: the options are split off at the first
  `?` as pymongo does, and its checks run on the values its client validates, a boolean exactly
  `true` or `false`, an integer, and any other spelling dropped. No file is opened.
- **Evidence:** `src/forze_mongo/kernel/transport.py:45`, `:63`, `:81`;
  `test_mongo_transport_floor.py::TestTheLeg::test_a_topology_is_refused_exactly_where_pymongo_refuses_it`,
  which compares the reader with `AsyncMongoClient(connect=False)` on 26 strings (nine failed
  before the fix), `::TestWhereItIsAdmitted::test_apply_reaches_a_replica_set_that_is_not_direct`
  (failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-990 — A guard change an eviction cut short is finished by a retry

- **Touches:** row 1 (`LOCKED`); D-980.
- **Built:** a routed client stored a new guard before evicting the tenant clients built under the
  old one, so where an eviction raised partway, a retried startup with the same guard saw no change
  and served the tenants left cached. Raised by a third review of the PR. Fixed in `fix(tenancy):
  let a retried startup finish dropping stale clients`: a change marks the cache stale, and the
  mark clears only once every tenant client is evicted.
- **Evidence:** `src/forze/application/contracts/tenancy/routed_client_base.py:179`;
  `test_transport_binding.py::TestRoutedClients::test_a_retry_finishes_a_change_of_guard_an_eviction_cut_short`
  (failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-991 — A routed client drops tenant clients built under a replaced target

- **Touches:** row 1 (`LOCKED`); D-980.
- **Built:** a routed client built without a target judges its tenants under its class's, and its
  step may name one later. With the same guard, that startup kept the tenant clients admitted under
  the class's target, so one an exemption of that target admitted was served under a target no
  exemption names. Raised by a third review of the PR. Fixed in `fix(tenancy): drop tenant clients
  built under a target since replaced`: a change of the target its legs are judged under evicts
  them, as a new guard does.
- **Evidence:** `src/forze/application/contracts/tenancy/routed_client_base.py:176`;
  `test_transport_binding.py::TestRoutedClients::test_a_target_the_step_gives_drops_the_clients_built_under_the_class_s`
  (failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-992 — A routed client started before the runtime takes the runtime's guard

- **Touches:** row 1 (`LOCKED`); D-979.
- **Built:** D-979 gave an `HttpClient` opened before the runtime the runtime's guard when its
  static services are judged, and left a `RoutedHttpClient` started that way on the report-only
  default, so its tenants only reported a static service's plaintext URL under enforce. Raised by
  a third review of the PR. Fixed in `fix(http): bind a routed client started early to the
  runtime's guard`: the static-service step binds it with `adopt_transport`, the binding half of
  `startup`, which drops tenant clients built under another guard and starts nothing.
- **Evidence:** `src/forze/application/contracts/tenancy/routed_client_base.py:152`,
  `src/forze_http/execution/deps/module.py:44`;
  `test_http_transport_floor.py::TestStaticServices::test_a_routed_client_started_before_the_runtime_takes_the_runtime_s_guard`
  (failed before the fix).
- **Class:** `drift`.
- **Proposed row:** none.

## D-993 — The latest guard an `HttpClient` is given governs, open or closed

- **Touches:** row 1 (`LOCKED`); D-951; D-979.
- **Built:** `admit_service` applied its guard on an open client, but on a closed one kept only
  the URL, so a later `initialize` without a guard judged the service under the report-only
  default. Raised by a third review of the PR. Fixed in `fix(http): open a closed client under
  the guard its services got`, which settles one rule for both: the latest guard either call
  brings governs every leg from then on, and a call that brings none changes nothing. A closed
  client keeps the guard `admit_service` gave it and opens under it unless `initialize` brings
  its own, and closing drops it.
- **Evidence:** `src/forze_http/kernel/client/client.py:419`, `:551`, `:593`;
  `test_http_transport_floor.py::TestStaticServices::test_a_closed_client_opens_under_the_guard_its_service_was_declared_with`,
  `::test_it_admits_every_destination_with_that_guard` (both failed before the fix),
  `::test_a_guard_the_opening_call_brings_governs_in_its_place`,
  `::test_a_closed_client_opens_again_under_no_guard_it_held_before`.
- **Class:** `drift`.
- **Proposed row:** none.

## Close-out: `LOCKED` rows

- **Row 1, honored.** In production under enforce, a leg is refused unless it is TLS with chain
  and hostname verified at the floor, its target is exempt, or it is a declared local leg; an
  unknown fact is a finding on every leg that may be TLS (D-904):
  `test_transport_guard.py::TestTheDecision::test_only_enforce_in_production_without_an_exemption_refuses`,
  `::TestFindings::test_a_local_tls_leg_with_an_unknown_fact_is_undetermined`,
  `::TestFindings::test_a_local_plaintext_leg_needs_a_declaration_in_production`. An SRV string
  asking for no TLS or no verification, and a host list that reaches a remote host or a socket,
  are no longer admitted (D-947, D-949):
  `test_mongo_transport_floor.py::TestTheLeg::test_the_options_are_read_wherever_the_query_starts`,
  `test_postgres_transport_floor.py::TestTheLeg::test_each_host_is_judged_with_its_own_address`.
  Nor are a client opened before the guard arrived, a served-model request to another origin, a
  rotation check behind a wrapping client, or a MongoDB seed that reaches remote members (D-951,
  D-953, D-955, D-956): `TestAnOpenClient` in each floor suite,
  `test_inference_transport_floor.py::test_a_request_to_another_origin_is_judged_before_it_is_sent`,
  `test_mongo_transport_floor.py::TestTheLeg::test_a_seed_that_is_not_direct_reaches_the_members_it_names`.
  Nor are a destination a proxy carries, a client opened before the runtime, a tenant client built
  under a replaced guard, a pending credential under the client's default guard, or a leg under a
  guard another scope bound (D-978 to D-981, D-983). Two legs stay outside the runtime's posture by
  design and are reported, never refused: a VK or Telegram code exchange called without
  `transport_guard` (D-959), and `forze schema`, which runs without a runtime (D-918). D-988
  corrects this row's claim about unknown facts for a declared local leg GSSAPI may carry, and
  D-990 to D-993 close a guard change cut short, a replaced target, a routed client started early
  and a closed `HttpClient`.
- **Row 2, honored.** Every leg is derived by its package's adapter from the effective settings
  (string, environment, client options), never from a scheme rule in the posture;
  `RequireHttps` is untouched: the `leg` functions in each `kernel/transport.py` and their
  `test_*_transport_floor.py` suites, and no diff to `RequireHttps` in `posture.py`. The MongoDB
  reader splits a string with pymongo's own parser and reads a boolean as pymongo does, and the
  libpq reader pairs each host with its own `hostaddr`, keeps an empty value as set, and takes
  libpq's `verify-full` default for `sslrootcert=system` (D-947 to D-949, D-952, D-954). The HTTP
  readers take the proxy a client was built with, the AWS reader takes botocore's configured
  endpoint, and the libpq reader leaves undetermined a host a service file may set and a leg
  GSSAPI may carry (D-978, D-984 to D-986).

---
