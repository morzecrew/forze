# Unit 82 · RFC 0112 P1 — key-exchange evidence per transport leg, in report mode (#1137)

Branch `feature/rfc0112-p1`, after #1120 (Unit 76), #1101, #1112 and #1116 (RFC 0100 P1) and #1122
(Unit 79). This is §12's P1, report mode, every runtime:

- the evidence record in RFC 0100's ledger, with row 12's renewal and idle re-probe and §5.2's
  fold;
- the runtime capability probe (`kex_capable`, `group_readable`);
- `TransportPolicy.client_context(groups=…)`;
- the readiness probe for legs whose driver takes a context forze builds;
- the httpx per-response observation;
- the libpq, pymongo, redis-py and gRPC legs as `unknown` with limitations;
- export through RFC 0099's inventory;
- the TLS-peer group tests (Python 3.15, skipped elsewhere), the perf benchmark and the docs.

Nothing from P2 or P3 is built: no strict leg, no enforced group list on a driver's own context, no
`transport.auth`. P1 refuses nothing. Without a posture and a crypto policy nothing is probed or
recorded, so a deployment without both sees no change, and on Python 3.13 and 3.14 no probe runs.

The JWKS dependency named in the brief does not arise: the readiness probe builds its own context
from the policy, so it does not need the JWKS fetch to take one (D-1157).

The per-response observation sits on the request path. Measured against `main` (`8f07f0d29`) on
Python 3.15.2 with OpenSSL 3.5.9: one `HttpClient.request` through `httpx.MockTransport`, median of
15 per-round minimums over 2,000 requests each, interleaved main, branch, branch with the
observation on, twice:

| Tree | Run 1 | Run 2 | Run 3 |
|---|---|---|---|
| `main` | 93.40 µs | 95.05 µs | 95.95 µs |
| branch, no evidence | 94.25 µs | 95.33 µs | — |
| branch, observation on | 94.65 µs | 94.84 µs | — |

The spread between rounds of one tree is larger than the difference between trees. On 3.13 and
3.14 the hook is never installed. The handshake benchmark on the same runtime, 300 rounds each
against an in-process peer: X25519 p50 0.613 ms, p95 0.671 ms, p99 0.710 ms; X25519MLKEM768 p50
0.736 ms, p95 0.799 ms, p99 0.831 ms.

Fifteen deliberate breaks were each applied and reverted, and the tests for the files involved were
run against each one. The breaks: classical handshakes losing `not_enforced`; a pass outranking a
failure in the fold; limitations taken from one source; an expired observation kept fresh; the
origin cap ignored; a routed target growing a tenant-less source; the record kept after its last
source went; a probe recorded after its source was forgotten; a refused handshake read as
unsettled; an evicted tenant never forgotten; a pooled connection reported on every response; a
closed client keeping its sources; evidence recorded before the guard decides; evidence bound
without a policy; the ledger exporting expired records.

The first pass caught twelve. Three needed a test:

- the forgotten probe was invisible while it was the target's only source;
- the refusal path was unreached because the test's probe context still allowed TLS 1.2;
- the export of expired records had no test.

Each now fails its test.

**Drift count: 0.** There are sixteen entries, D-1150 to D-1165: eleven `spec-gap` and five
`discovery`. No `LOCKED` row is departed from.

## D-1150 — Evidence is recorded only where the runtime binds a guard and a ledger

- **Touches:**
  - §5.9 "How the guard learns requirements": "When none is bound, there is no requirement, and
    evidence is still recorded in report mode";
  - RFC 0111 row 26: the guard is bound by the runtime alone, from its posture;
  - RFC 0100 row 52: the ledger is registered with `required_crypto`, and not without it.
- **Built:**
  - `ExecutionRuntime._with_transport_guard` (`runtime.py`) gives the guard a
    `TransportEvidence` when the store holds both `CryptoPolicyDepKey` and `CryptoEvidenceDepKey`.
    Without them `TransportGuard.evidence` is `None`, and `admit` records nothing.
  - `_contributed_plan` adds the `crypto.transport_reprobe` step under the same condition.
  - So §5.9's sentence cannot hold as written: with no policy there is no ledger to record into,
    and with no posture there is no guard to report to.
- **Evidence:** `test_transport_binding.py::TestKeyExchangeEvidence`, its three binding tests.
- **Class:** `spec-gap`: §5.9 predates the accepted rows 26 and 52.
- **Proposed row:** "Transport key-exchange evidence is recorded only where the runtime binds a
  guard (a posture, RFC 0111 row 26) and a ledger (a crypto policy, RFC 0100 row 52). Without
  either, nothing is probed or recorded. Amends §5.9."

## D-1151 — AWS KMS and Vault report `unknown`; P1's list named aiobotocore as a context leg

- **Touches:**
  - §12 P1: "the readiness probe for context-accepting legs in RFC 0111 P1's groups (httpx legs,
    `PyJWKClient`, aiobotocore for AWS KMS)";
  - RFC 0111 row 31: the AWS KMS leg takes no policy context, because aiobotocore 2.25.1 raises
    `ValueError` for a `connector_args` `ssl_context`;
  - row 14: an unconfirmed driver (hvac among them) is `unknown`.
- **Built:**
  - `forze_kms/aws/kernel/transport.py` builds its leg with `accepts_context` left `False`
    (D-1152), so the leg records `unknown`, limitation `unobservable`, and is never probed.
  - Vault's leg does the same. Its driver, hvac on requests, takes no context from forze.
  - The KMS docs paragraph says so per backend.
- **Evidence:** `test_transport_kex.py::TestTheLegsForzeCannotObserve::test_each_is_recorded_as_unobservable`
  (the python-ssl case with no context).
- **Class:** `spec-gap`: row 31 was accepted after §12 was written.
- **Proposed row:** "Until a real handshake establishes a context mechanism for aiobotocore (row
  31), the AWS KMS leg reports `unknown`, limitation `unobservable`, and is not probed. Amends
  §12 P1's list."

## D-1152 — A leg says whether its driver takes forze's context, and its port

- **Touches:** §5.4 "RFC 0111's `TransportLeg.policy_context` and `stack` record whether the
  handshake runs on a context forze built"; §5.5 step 1, "the leg's host and port".
- **Built:**
  - `policy_context` says whether forze's context reached the driver *this time*: it is `False` on
    an httpx leg whose policy asks for no context, though httpx would take one. `stack` says
    `python-ssl` for redis-py, pymongo, hvac and aiobotocore, none of which takes forze's context.
    Neither tells the probe whether it measures the driver's handshake.
  - `TransportLeg` gains `accepts_context: bool = False` (`policy.py`). Only `url_leg` sets it, to
    `not injected`, since forze builds that transport. Every other adapter leaves it `False`.
  - `TransportLeg` gains `port: int | None`. `url_leg` fills it from the URL or the scheme's
    default. A leg with no port is not probed.
- **Evidence:** `test_transport_kex.py::TestTheLegsForzeCannotObserve`, and the existing
  `test_*_transport_floor.py` suites, unchanged and passing.
- **Class:** `spec-gap`.
- **Proposed row:** "`TransportLeg.accepts_context` says whether the driver's handshake can run on
  a context forze builds; only such a leg is probed. `TransportLeg.port` is the port the probe
  opens. Amends §5.4 and §5.5."

## D-1153 — Probes run in threads; the re-probe loop belongs to a lifecycle step

- **Touches:**
  - §5.5: "In report mode the probe is a background task the guard owns, cancelled at shutdown";
  - row 12: "one `BackgroundLoopControl` the `TransportGuard` owns".
- **Built:**
  - `TransportGuard.admit` is synchronous, and the JWKS client admits from an `asyncio.to_thread`
    worker, where no event loop runs. So each probe runs in a daemon thread
    (`TransportEvidence._probe`), under `contextvars.copy_context()` so a bound time source holds.
    Its connect and handshake share `PROBE_TIMEOUT`, 5 seconds.
  - The import contracts forbid `contracts` from importing `execution`, where
    `BackgroundLoopControl` lives. The loop is the runtime's `crypto.transport_reprobe` step
    (`lifecycle/builtin/transport_reprobe.py`). It ticks every quarter of `evidence_ttl`, and
    sooner when a record lapses first (D-1164), and resolves the guard's evidence from the
    scope's deps.
  - A thread that cannot start records the leg `not_run`, `not_verified`, raises nothing from
    `admit`, and renewal starts one again.
  - At shutdown the step stops the loop and waits up to `PROBE_TIMEOUT` for the probes in flight,
    on an event that `TransportEvidence.when_idle` sets from the last probe's thread. The
    determinism guard forbids `asyncio.to_thread` in application code, so the step does not join
    the threads. A thread cannot be cancelled; a probe past the wait ends at its own bound, and
    its result lands in a ledger nothing reads.
  - The step is not marked long-running, so a serverless boot is not refused for it.
- **Evidence:**
  - `test_transport_kex.py::TestTheProbeBound::test_a_peer_that_never_answers_is_settled_within_the_timeout`;
  - `::TestTheProbe::test_a_probe_finishing_after_its_source_went_away_records_nothing`,
    `::test_a_probe_that_cannot_start_settles_nothing_and_is_tried_again`;
  - `test_transport_binding.py::TestKeyExchangeEvidence::test_its_step_renews_while_the_runtime_runs`
    and `::test_its_shutdown_waits_for_the_probes_in_flight`.
- **Class:** `discovery`: the sync admit and the layering contract show only in code.
- **Proposed row:** "In report mode each probe runs in a thread of its own, bounded by
  `probe_timeout` and waited for at shutdown, never cancelled. The idle re-probe loop is a runtime
  lifecycle step, `crypto.transport_reprobe`, added with the guard's evidence. Amends §5.5 and row
  12."
- **Correction, retry.** "renewal starts one again" holds for a deployment leg only. A
  tenant-routed probe that could not start is not retried: renewal skips a tenant's sources, and
  the tenant client's own admission adds none (D-1161). It reads `not_verified` until the pool
  builds the tenant's client again, as D-1154 says of tenant sources.
- **Correction, bound.** "Its connect and handshake share `PROBE_TIMEOUT`", "a probe past the
  wait ends at its own bound" and the proposed row's "bounded by `probe_timeout`" overstate it.
  `socket.create_connection` resolves the name before any timeout applies and gives each
  address the whole timeout; the handshake gets what is left. So a probe can outlive the
  shutdown wait. Its thread is a daemon and never holds the process's exit, and a late result
  lands in a ledger nothing reads. Corrected proposed row: "In report mode each probe runs in a
  daemon thread of its own. Each connect attempt and the handshake are bounded by
  `probe_timeout`; name resolution is not. Shutdown waits up to `probe_timeout` for the probes
  in flight and never cancels one. The idle re-probe loop is a runtime lifecycle step,
  `crypto.transport_reprobe`, added with the guard's evidence. Amends §5.5 and row 12."

## D-1154 — Each source renews itself; a response renews only on a new connection

- **Touches:** row 12: "re-recorded only on a newly completed, verified handshake the driver
  reports (for httpx, httpcore's `trace` event `connection.start_tls.complete`) … A leg with no
  recorded handshake for half of `evidence_ttl` is re-probed"; row 11, the fold.
- **Built:**
  - In report mode the driver's handshakes and the probe are separate sources of one record (row
    11). A driver handshake renews its own source and cannot renew the probe's readiness fact,
    which answers another question. So `reprobe_due` re-probes a probe source once *it* is half
    the TTL old, whatever the driver did. A source that is not probed, an `unobservable` one, is
    recorded again at the same age.
  - Tenant-routed sources are not renewed. They age into `not_verified` until the pool builds the
    tenant's client again, as row 12 says.
  - The httpx read is a response hook, not the `trace` extension. A response carries its
    connection's `network_stream`. `HttpClient` keeps, per stream, when it first saw it and the
    targets it reported it to, so a pooled connection is reported once to each target it serves,
    as of its first response, which is when its handshake completed; a later response renews
    nothing. The `trace` extension is per request and would replace a caller's own `trace`
    callback.
  - Row 12's rule that driver handshakes defer the probe needs an enforced context, which is P2.
- **Evidence:**
  - `test_transport_kex.py::TestRenewal`,
    `::TestATenantPool::test_a_tenant_leg_is_not_renewed_and_reads_as_not_verified_once_expired`,
    `::TestTheProbe::test_it_is_renewed_by_probing_again`;
  - `test_http_kex_observation.py::TestTheObservation::test_a_new_connection_is_reported_once`,
    `::test_a_connection_two_targets_share_reaches_each_as_of_its_handshake`;
  - the measurement in this unit's preamble.
- **Class:** `spec-gap`.
- **Proposed row:** "In report mode each source is renewed by its own age: a probe is re-probed,
  and an unobservable record re-recorded, at half `evidence_ttl`; a tenant-routed source is not.
  httpx reports each new connection once, from its first response. Amends row 12 for P1."
- **Correction, timestamp.** "as of its first response, which is when its handshake completed"
  is wrong: the time recorded is the first response's, which follows the handshake by that
  response's latency. The handshake's own time is not read because httpx gives it only through
  the per-request `trace` extension, which would replace a caller's own `trace` callback.
- **Addition.** A guard the client adopts later hears each open connection once, as of its
  first response: the change clears only the targets told, not the time. A response reaches
  every service whose base holds its URL, where bases overlap, and the client's own target when
  none does. Evidence: `test_http_kex_observation.py::TestTheObservation::test_a_guard_brought_later_hears_an_open_connection_as_of_its_first_response`,
  `::test_a_connection_reaches_every_service_whose_base_contains_it`, each red before its fix.
- **Correction, first observed response.** "as of its first response" in the addition above
  means the first response the hook observed, not necessarily the connection's first. The hook
  is added only once the client holds a guard that records evidence (`HttpClient`'s
  `__observe_connections`), so a connection opened before that, under the default guard, is
  timed at its first response afterwards, and its handshake can be older than the record says.
  Left for P2, with the handshake time above.

## D-1155 — Every unenforced handshake is `not_enforced`, a classical one included

- **Touches:**
  - row 1 (`LOCKED`): "Nothing else can make a leg `pass`: no … unenforced handshake … each of
    those records a `Limitation`";
  - §5.2's record sketch: "limitations … empty on pass and on an observed fail";
  - §5.2: `configured_suite` is "the enforced list … None when unenforced".
- **Built:**
  - `handshake_observation` (`kex.py`) puts `not_enforced` on every completed, unresumed TLS 1.3
    handshake that it reads, whatever group it names.
  - An observed classical group still fails a hybrid requirement. `assess` checks suites before
    limitations, so `x25519` is judged `suite_not_permitted`.
  - Without the limitation, a classical handshake judged under a transport requirement that names
    no suites would `pass`, which row 1 forbids. With it, that finding is `unknown`.
  - `configured_suite` stays `None` on every record. The probe's group list is held on the
    probe's context, not on the leg's.
- **Evidence:** `test_transport_kex.py::TestTheFold`:
  - `::test_an_unenforced_hybrid_handshake_never_passes`;
  - `::test_an_observed_classical_group_fails_a_hybrid_requirement`;
  - `::test_an_unenforced_handshake_passes_no_requirement_even_without_suites`.
- **Class:** `spec-gap`: the sketch and row 1 differ, and row 1 governs.
- **Proposed row:** "An observation of a handshake forze did not hold to a group list carries
  `not_enforced` whatever group it names; an observed classical group still fails a hybrid
  requirement by suite. Amends §5.2's record sketch."

## D-1156 — The per-response read runs wherever the group is readable

- **Touches:** §5.3's last row: "any with OpenSSL <3.5 … on 3.15 an observed classical group is
  `fail`"; §5.3 "Capability is detected by operation".
- **Built:**
  - `kex_capable()` asks whether `set_groups("X25519MLKEM768")` works. Python 3.15 linked to an
    older OpenSSL fails it, but still reads `SSLObject.group()`.
  - `group_readable()` (`kex.py`) asks only for the latter, and gates the httpx hook. The probe
    and `client_context(groups=…)` keep `kex_capable()`.
- **Evidence:** `test_http_kex_observation.py::TestWhereNothingIsReported::test_a_runtime_that_cannot_read_the_group_adds_no_hook`.
- **Class:** `spec-gap`: §5.3 names one capability; its table uses two.
- **Proposed row:** none; §5.3's table already says it.

## D-1157 — The `PyJWKClient` probe needs no change to the JWKS fetch

- **Touches:** §12 P1's `PyJWKClient`; the brief's dependency on D-871.
- **Built:** the JWKS leg comes from `url_leg` with `accepts_context=True`, so the probe opens its
  own context from the policy. The fetch keeps the context it has today. A probe measures what the
  JWKS host accepts on forze's context, which is what a report needs before strict. P2, which puts
  the group list on the fetch itself, needs D-871.
- **Evidence:** `test_transport_kex.py::TestTheProbe` (the same path for every `url_leg` leg).
- **Class:** `discovery`.
- **Proposed row:** none.

## D-1158 — No `ensure_evidence` caller in P1, so RFC 0100 row 54's counter waits

- **Touches:** RFC 0100 row 54: "The `ensure_evidence` refusal counter ships with the first caller
  of `ensure_evidence` … the first caller is RFC 0112 P1."
- **Built:** nothing calls `ensure_evidence`. Under an `enforce` policy it refuses, and P1 refuses
  nothing. The counter is not built.
- **Evidence:** no call site in `src/` (`grep ensure_evidence src`).
- **Class:** `spec-gap`.
- **Proposed row:** amend RFC 0100 row 54: "the first caller is RFC 0112 P2's strict legs".

## D-1159 — The ledger is an evidence source; the command's own inventory holds no live record

- **Touches:** §12 P1 "export through RFC 0099's inventory"; §5.9 "Export"; RFC 0099 row 29: the
  inventory reads the frozen registry's `crypto_assessment`.
- **Built:**
  - `InMemoryCryptoEvidenceLedger.crypto_evidence()` returns its live records. That makes the
    ledger a `CryptoEvidenceSource`, so a freeze collects them like any provider's, judges them,
    and the inventory exports them. The CLI is unchanged.
  - `forze crypto inventory` freezes a composition itself, before any runtime starts, so its
    ledger holds nothing. A live export needs a running process to read, such as `doctor --probe`
    (RFC 0099 P3).
- **Evidence:** `test_crypto_inventory.py::test_a_live_ledger_exports_each_leg_s_key_exchange_without_its_tenants`
  (a ledger filled before the freeze: the target is exported, its host and tenant are not).
- **Class:** `discovery`.
- **Proposed row:** "RFC 0099's inventory exports the transport records a ledger holds at freeze;
  the command's own freeze holds none, and a live export waits for RFC 0099 P3. Amends §12 P1's
  export clause."

## D-1160 — A probe that does not verify, or whose context cannot be built, settles nothing

- **Touches:** §5.5: "A probe that times out or cannot connect records `unknown`, limitation
  `not_verified`"; §5.2's `fail` list, "an enforced probe the peer refused".
- **Built:**
  - `probe_handshake` (`evidence.py`) records `failed` only for the refusals that mean no shared
    group or no TLS 1.3: `SSLV3_ALERT_HANDSHAKE_FAILURE`, `TLSV1_ALERT_PROTOCOL_VERSION`,
    `TLSV1_ALERT_INSUFFICIENT_SECURITY`, `NO_SUITABLE_KEY_SHARE`, `UNSUPPORTED_PROTOCOL`.
  - A chain or hostname that does not verify, any other TLS error, a timeout and a connect error
    record `not_run`, `not_verified`, `unknown` and never `fail`. The probe trusts what the leg's
    driver trusts (D-1165).
  - A probe context that cannot be built, such as for a CA file that cannot be read, records the
    same and raises nothing, so `admit` never fails on evidence. The source keeps what builds
    its context, and renewal builds it again.
- **Evidence:** `test_transport_kex.py::TestTheProbe::test_what_each_peer_settles`,
  `::test_a_context_that_cannot_be_built_settles_nothing_and_raises_nothing`,
  `::test_a_context_that_could_not_be_built_is_built_again_on_renewal`;
  `test_transport_kex_groups.py::TestTheProbe` on 3.15.
- **Class:** `spec-gap`: §5.5 names a timeout and a connect failure only.
- **Proposed row:** "A report-mode probe records `fail` only for a handshake refusal meaning no
  shared group or no TLS 1.3; a verification failure, any other error, or a context that cannot
  be built records `unknown`, `not_verified`. Amends §5.5."
- **Correction, retry.** "renewal builds it again" holds for a deployment leg only. A tenant's
  probe context that could not be built is not built again; the leg reads `not_verified` until
  the pool builds the tenant's client again (D-1153's correction, D-1154).

## D-1161 — Sources are keyed in memory by owner; a tenant client's own admission adds none

- **Touches:** row 11; §5.2 "keyed by source and never exported"; "each origin (scheme, host,
  port)".
- **Built:**
  - A source key is `(owner, kind, (host, port))`. The owner is `None` for a deployment leg,
    `(id(pool), tenant_id, token)` for each client a routed pool builds for a tenant, and
    `id(client)` for an `HttpClient`'s connections. The token is new per build: a tenant's next
    client, built while the old one lives on in another tenant's hands after a credential
    rotation, is a source of its own, and letting the old one go keeps the new one's record. The scheme is left out: every observed leg is TLS.
  - `RoutedTenantClientBase` passes the tenant key to `admit`, and its pool's release forgets it
    before a subclass's `_dispose_client` runs, so a subclass that overrides it without calling
    up, as DuckDB's does, still forgets.
  - `RoutedHttpClient`'s tenant client admits its leg again, with no tenant key. On a routed
    target that admission adds no source. `HttpClient.aclose` forgets its connections, and a
    guard brought later takes them over.
  - The 256-origin cap is per target, across probes and connections. A destination past a base
    URL is its own origin under the client's target, so it is probed once, when first admitted;
    the cap bounds those probes for a client that reaches many hosts.
- **Evidence:** `test_transport_kex.py::TestATenantPool`, `::TestTheFold::test_origins_past_the_cap_are_dropped_and_say_so`;
  `test_transport_binding.py::TestTenantEvidence`; `test_http_kex_observation.py::TestTheObservation`.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-1162 — The re-probe step is not `requires_long_running`; a SERVERLESS runtime keeps it

- **Touches:** row 12 (renewal and idle re-probe); `DeploymentProfile.SERVERLESS`, which refuses
  every step marked `requires_long_running` at assembly.
- **Built:**
  - The runtime adds the step itself wherever a posture and a ledger are bound. Marking it would
    make every SERVERLESS deployment with a posture and a crypto policy fail to assemble, with
    nothing the deployment could leave out.
  - Renewal is best effort. While a host is frozen its timer does not fire, so a record expires,
    and an expired record never passes. On a warm host the timer fires at the next thaw and
    renews then.
  - Nothing waits on the loop. In P1 no operation reads the evidence before it runs (D-1158).
    Shutdown waits for probes in flight for at most the probe timeout.
- **Evidence:** `test_transport_binding.py::TestKeyExchangeEvidence::test_a_serverless_runtime_keeps_the_step`.
  Marking the step turns it red with the SERVERLESS refusal.
- **Class:** `discovery`: the assembly check shows only in code.
- **Proposed row:** "The re-probe step is best effort and stays out of `requires_long_running`.
  P2 revisits it: there, an enforced leg refuses on an expired record, and on a frozen host its
  record will expire between invocations."

## D-1163 — One client's connections to one origin keep one observation per outcome

- **Touches:** §5.2. Read literally, "keeps each source's latest observation" conflicts with
  "the least favourable fact wins" and "an accepted probe never hides a classical group a
  response observed". D-1161's connection key is amended here.
- **Built:**
  - Before: a connection's key was `(client, "connection", origin)`. A later hybrid handshake
    from the same client to the same origin replaced an earlier classical one, so the
    downgrade left the fold at once.
  - Now the key adds the observation's outcome (verification, group, limitations). Every
    distinct outcome seen within the evidence TTL stays, so the fold still judges the weakest.
    A connection reported late to a second target keeps the time it was first seen, so it
    replaces a held observation of its outcome only when it is newer.
  - A new handshake from that client to that origin drops the outcomes it outlived. That is
    the source "recording again" in §5.2's sense, so an expired downgrade does not cap the
    record for the client's lifetime.
  - Counts in `parameters` count these outcome sources, not connections. A probe and a
    deployment leg keep one source each, as before.
- **Evidence:** `test_transport_kex.py::TestTheFold::test_a_later_handshake_does_not_hide_a_weaker_one_within_the_ttl`
  (red before the change), `::test_a_handshake_after_the_ttl_replaces_the_ones_its_connection_outlived`,
  `::test_an_older_report_of_an_outcome_keeps_the_newer_observation` (red before the change).
- **Class:** `spec-gap`: two sentences of §5.2 disagree within one source, and the fold rule
  governs.
- **Proposed row:** "A client's connections to one origin are folded by outcome: no later
  handshake hides a weaker one observed within the evidence TTL."

## D-1164 — A lapsed record is folded again, and renewal wakes as it lapses

- **Touches:** §5.2: "expired observations stay as `not_run`/`not_verified` until their source
  records again or goes away"; row 12's renewal loop.
- **Built:**
  - A target's record holds until its first live source expires. Before, nothing folded it again
    until another observation, and a tenant target, which renewal skips, never. The target left
    ledger reads and the inventory while its expired source was still held, and its requirement
    read `no_reporter` instead of `not_verified`.
  - `reprobe_due` now folds every lapsed record again, a tenant's included, without renewing a
    tenant's source. It returns the time to the next lapse, and the step's loop sleeps the
    shorter of that and its tick, asking once at start.
  - A fold with no observation yet holds no lapse, so the loop does not spin on it.
  - A longer `expires_at` was rejected: the record would keep claiming a source past its TTL.
- **Evidence:** `test_transport_kex.py::TestATenantPool::test_a_record_that_lapses_with_a_source_still_held_is_folded_again`,
  `::test_a_tenant_leg_is_not_renewed_and_reads_as_not_verified_once_expired`,
  `::TestTheProbe::test_a_fold_with_nothing_observed_yet_leaves_the_record_as_it_was`;
  `test_transport_binding.py::TestKeyExchangeEvidence::test_its_step_wakes_when_a_record_lapses_before_the_next_tick`.
  Raised by a review of the branch.
- **Class:** `spec-gap`: §5.2 keeps an expired source in the fold but names nothing that folds it.
- **Proposed row:** "A record lapses with its first live source, and renewal folds it again then,
  tenant targets included, so an expired source reads `not_verified` and its target stays
  visible. Amends row 12."
- **Correction, empty fold.** "A fold with no observation yet holds no lapse" is superseded. A
  fold whose every source is still being probed now records the target `not_run`,
  `not_verified`, so the result of a source that went away does not stand meanwhile, and that
  record lapses a TTL later like any other, so the loop still does not spin. Its evidence,
  `::TestTheProbe::test_a_fold_with_nothing_observed_yet_leaves_the_record_as_it_was`, is now
  `::TestTheProbe::test_a_fold_with_only_a_probe_pending_keeps_no_gone_source_s_result`, red
  before the change.

## D-1165 — A probe trusts what the leg's driver trusts

- **Touches:** §5.4's `client_context(*, driver_cafile, groups)`; D-950's `driver_default`;
  D-1160.
- **Built:**
  - Before: with no `ca_file` the probe trusted the system store, while an httpx client trusts
    `SSL_CERT_FILE`, `SSL_CERT_DIR` or certifi. A peer only the client trusted read
    `not_verified`, though the leg connected.
  - `TransportLeg.driver_default` carries the builder of the driver's own default context,
    `ssl.create_default_context` unless the adapter says otherwise. `url_leg` takes it; the
    HTTP, inference and identity legs pass the one their client uses
    (`httpx.create_ssl_context`, or the system store for the JWKS client). The probe's context
    starts from it through `client_context(driver_default=…)`, unless the policy names a CA file.
  - §5.4's `driver_cafile` is D-950's builder: a file path cannot carry httpx's environment and
    certifi lookup.
- **Evidence:** `test_transport_kex.py::TestTheProbe::test_it_trusts_what_the_leg_s_driver_trusts`
  (red before the change); `test_http_transport_floor.py::TestTheLeg::test_the_leg_trusts_what_httpx_trusts`;
  `test_inference_transport_floor.py::test_an_endpoint_leg_trusts_what_httpx_trusts`;
  `test_identity_transport_floor.py::TestTheContextBase::test_the_admitted_leg_trusts_what_the_client_library_trusts`.
  Raised by a review of the branch.
- **Class:** `spec-gap`: §5.4 names a CA file where the driver's anchors are a builder.
- **Proposed row:** "A probe's context starts from the leg driver's own default context, unless
  the policy names a CA file. Amends §5.4."

## Close-out: `LOCKED` rows

- **RFC 0112 row 1, honored.** No leg passes `transport.kex` in P1. Every observation is
  `not_enforced`, `unobservable` or `not_verified`, or fails (D-1155):
  `test_transport_kex.py::TestTheFold::test_an_unenforced_hybrid_handshake_never_passes`,
  `::test_an_unenforced_handshake_passes_no_requirement_even_without_suites`,
  `::TestTheLegsForzeCannotObserve::test_none_ever_passes`, and on 3.15
  `test_transport_kex_groups.py::TestTheProbe::test_a_hybrid_peer_negotiates_but_report_mode_does_not_pass`.
- **RFC 0112 row 2, honored.** Only `transport.kex` is recorded; `transport.auth` is not evaluated,
  and no record combines them. The docs state both and say the chain is classical.
- **RFC 0100 row 2, honored.** No transport record is `synthetic`, and none is `pass` (above).
- **RFC 0100 row 37, honored.** Records use only `not_enforced`, `not_verified` and
  `unobservable`, which `CryptoEvidence` validates.
- **RFC 0099 row 1, honored.** The census rows are test-side (`crypto_census.toml`). The
  inventory reads the composition alone (D-1159).
- **RFC 0099 row 2, honored.** A record carries the leg target; no tenant id, host or URL path
  reaches it or the inventory: `test_crypto_inventory.py::test_a_live_ledger_exports_each_leg_s_key_exchange_without_its_tenants`,
  `test_transport_kex.py::TestATenantPool::test_its_tenants_share_one_record_with_no_tenant_in_it`.
- **RFC 0111 rows 1 and 2, honored.** `admit` decides as before and records evidence only after it
  admits. Each leg is still derived by its adapter; `accepts_context` and `port` are adapter facts
  (D-1152). The floor suites pass unchanged.

**Rows followed as written:**

- RFC 0112 rows 3 (capability by operation), 4, 7, 9, 10, 11, 18 and 21;
- RFC 0111 row 14: report mode changes no handshake, since the probe uses a context of its own;
- RFC 0111 row 26.

## Close-out: drift total

**Drift count: 0.** Sixteen entries, D-1150 to D-1165: eleven `spec-gap` and five `discovery`.

## Close-out: accepted rows

The maintainer accepted every row proposed by Unit 82 on 2026-12-08. They are RFC 0112 rows 23 to
34, and RFC 0100 row 59 for D-1158. Row 27 carries D-1154's two corrections: the time recorded is
the first observed response's, and reading the handshake's own time is P2. D-1156, D-1157 and
D-1161 proposed no row.

## D-1166 — Correction to RFC 0112 rows 26 and 28, from a review of the acceptance

- **Corrects:** rows 26 and 28 as first written from D-1153 and D-1155. D-1153 and D-1155 stay
  as written.
- **Found:**
  - `probe_handshake` bounds the connect and the handshake by `probe_timeout`, but
    `socket.create_connection` resolves the name first, with no timeout, so a slow lookup holds
    the probe's thread past it. `_ReprobeShutdown` stops the loop and waits for probes within
    one `PROBE_TIMEOUT` from its start, then returns; a probe still running is left to its
    daemon thread, which the interpreter does not wait for at exit.
  - `handshake_observation` gives `not_enforced` only for a fresh TLS 1.3 handshake: a resumed
    one is `not_run`, `not_verified`, and one below TLS 1.3 is `failed` with no limitation.
- **Built:** no code. Row 26 states both bounds as built, and row 28 names the two exceptions.
- **Belongs:** a name lookup held to the probe's deadline is P2's, where strict client creation
  waits for the probe (row 21).
- **Class:** `drift` in the log's own reasoning, not in the code.

---
