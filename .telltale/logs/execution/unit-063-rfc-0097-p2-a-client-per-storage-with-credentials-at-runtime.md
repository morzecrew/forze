# Unit 63 · RFC 0097 P2 — a client per storage, with credentials at runtime (#1070)

Branch `feat/s3-runtime-credentials`, PR #1070. §12's P2: §5.2–§5.3, the refusal code, the
per-storage tier derivation, the unit suite, the two-endpoint integration test, the battery leg and
the docs. Row 10 was `OPEN` and is settled here. No `LOCKED` row was departed from.

**Drift count: 2.** Twenty-four entries, D-547 to D-556, D-558 to D-561, D-573 to D-579 and
D-599 to D-601: thirteen `spec-gap`, eight `discovery`, two `drift`, one `irreducible`. One drift is row 7's list of rejection
codes, which a live store showed to miss the bare `403` of a refused `HEAD`; the other is row 6,
whose code a lease that runs out or an expired set also raises (D-578). An independent review of the PR found
a readiness check that never recovered once its credentials went stale, a client that reopened
after `close()`, an invalidation lost during `initialize`, and presigned URLs that outlived their
credentials; D-558 to D-561 record the fixes. A later review of the PR found six more, among them a shutdown that left
clients open after one close failed and a scope that mixed two credential sets; D-573 to D-579
record the fixes.

## D-547 — Row 10 decided: a small holder, not `GuardedLruRegistry`

- **Touches:** row 10 (`OPEN`), row 9.
- **Built:** `DeferredS3Client` keeps one live inner `S3Client` and a set of draining ones. A scope leases the live one (`users += 1`) and binds it to a per-client context variable, so nested calls and tasks the scope starts reuse it; a replaced client is marked retired and closes when its last scope exits, at once if none holds it. Single-flight resolution reuses `LeaderFollowerLane` (leader runs the provider inline, followers share its result or its error). `GuardedLruRegistry` was not used: keyed by fingerprint, a set that returns while its old client still drains (A → B → A) waits on `_await_not_draining`; its `create` callback takes only the key, so the credentials would ride in a side map; and `health()` needs "the live client if any" without creating one, which `use()` cannot give.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_a_scope_on_the_old_set_outlives_a_rotation` (a scope on the old set survives a rotation, a call from another request uses the new set within a 1 s timeout, the old client closes after the scope exits), `test_close_closes_live_and_draining_clients`.
- **Class:** `discovery`: the row was left for this test to settle.
- **Proposed row:** 10 `ASSUMED` — one live inner client per `DeferredS3Client` plus a draining set with per-client lease counts; single-flight through `LeaderFollowerLane`. Not `GuardedLruRegistry`, whose slot-keyed drain wait and create-by-key shape do not fit one rotating slot.

## D-548 — A refused `HEAD` (bare `403`) counts as a rejection

- **Touches:** row 7 (`ASSUMED`): the four rejection codes.
- **Built:** `REJECTION_CODES` = `ExpiredToken`, `InvalidAccessKeyId`, `InvalidToken`, `SignatureDoesNotMatch` and `"403"`. A `HEAD` response has no body, so botocore reports a refused `HEAD` as the bare status. Every adapter write starts with `ensure_bucket` → `HEAD` bucket, so with the four codes only, an upload signed with credentials the store no longer takes fails as `S3 client error (403)` forever and never marks the set stale. A `403` for another reason (a bucket policy) costs one provider call per refused `HEAD`; an equal fingerprint builds no client. `AccessDenied` (a `GET`'s policy refusal, which has a body) is not a rejection.
- **Evidence:** reproduced against RustFS: `tests/integration/test_forze_s3/test_s3_deferred_credentials.py` — the mirror's first upload with an unknown key failed with `S3 client error (403)` from `ensure_bucket`, and with the four codes the next upload failed the same way (run before the change); with `"403"` it resolves a working set. Unit: `test_deferred_client.py::TestStaleness::test_a_refused_head_counts_as_a_rejection`.
- **Class:** `drift`: row 7 names four codes, and only a live store showed that the write path's first request carries no error code.
- **Proposed row:** 7 `ASSUMED` — rejection codes `ExpiredToken`, `InvalidAccessKeyId`, `InvalidToken`, `SignatureDoesNotMatch`, and a bodiless `403` (a refused `HEAD`).

## D-549 — `DeferredS3Client`'s own port methods refuse outside a bound scope

- **Touches:** row 4 (`ASSUMED`, `DeferredS3Client(S3ClientPort)` with `bound(ctx)`); the RFC is silent on what the client's own port methods do.
- **Built:** `DeferredS3Client` is an `S3ClientPort` (so `S3StorageConfig.client: S3ClientPort | None` and the module's `client` both accept it), and `_build_adapter` hands the adapter `client.bound(ctx)` whichever of the two it came from. Its own port methods, called with no execution context, reuse a lease a bound scope holds in the same context, and otherwise raise `configuration` ("reach it through a storage port, or through bound(ctx)") without calling the provider. `health()`, `startup()`, `close()` and `invalidate()` work on the client itself. The bound view's `close()` does nothing: the client that made it closes the inner clients.
- **Evidence:** `test_deferred_client.py::TestRefusal::test_own_port_methods_refuse_outside_a_bound_scope`; `test_deps.py::test_a_deferred_client_reaches_the_adapter_bound_to_the_call`.
- **Class:** `spec-gap`: the provider needs the call's context, which the client's own methods do not have.
- **Proposed row:** 4 addendum `ASSUMED` — the client's own port methods run only inside a scope a bound view opened; outside one they refuse with `configuration`.

## D-550 — `invalidate()` marks stale; the stale client closes at the next resolution

- **Touches:** row 7 trigger 1, row 8, §1 "a re-lock drops the clients built from unsealed credentials".
- **Built:** `invalidate()` is sync and only marks the live set stale (and bumps an epoch, so an invalidation during an in-flight resolution makes its result stale too). The next call resolves: an equal fingerprint keeps the client (the §6 test "an equal fingerprint builds no client" needs the client kept until then); a new set replaces it; a provider that raises or returns `None` retires it. So after a re-lock the inner client holding the unsealed secret closes at the next call, which fails with `core.crypto.locked`, or at `close()`, not at `lock()` itself. Scheduling a close from the sync callback would need a detached task and would break the equal-fingerprint rule.
- **Evidence:** `test_deferred_client.py::TestStaleness::test_invalidate_resolves_once_and_an_equal_set_builds_nothing`, `test_stale_credentials_are_never_used_once_the_provider_has_none` (old client unused and closed), `test_invalidate_while_resolving_resolves_again`.
- **Class:** `spec-gap`: the RFC's "drops" and "equal fingerprint builds nothing" meet at `invalidate()` without saying when the client closes.
- **Proposed row:** 8 addendum `ASSUMED` — a failed resolution of a stale set closes the client built from it (after its scopes exit); `invalidate()` itself closes nothing.

## D-551 — The per-storage tier derivation runs the module validator twice

- **Touches:** rows 3 and 15.
- **Built:** `ObjectStorageDepsModule` splits storages into those naming a client (`getattr(config, "client", None)`, so GCS configs without the field are unaffected) and those using the module's. The first group is validated with `client_is_routed=False`; the second with the module client's routing, and also when there are no storages at all (today's check). A routed client (`routed_client_type`) as a storage's own client is refused with `configuration`, code `s3_storage_tenancy_validation_failed`. A module whose storages lack a client while it has none is refused. The module's `client` is optional and is not registered when `None`.
- **Evidence:** `tests/unit/test_forze_s3/test_deps.py::test_a_storage_with_its_own_client_in_a_routed_module_is_not_dedicated`, `test_a_storage_with_its_own_client_derives_namespace_from_its_bucket`, `test_a_routed_client_named_per_storage_is_refused`, `test_a_storage_without_a_client_in_a_module_without_one_is_refused`, `test_a_module_whose_storages_all_name_a_client_needs_none`.
- **Class:** `spec-gap`: the RFC fixes the rule, not the mechanism.
- **Proposed row:** none.

## D-552 — `s3_lifecycle_step(client=...)` provides no capability

- **Touches:** row 2.
- **Built:** with `client=` the startup hook initializes that instance and the shutdown hook closes it; neither resolves `S3ClientDepKey`. The step then declares no `provides`: `LifecyclePlan` refuses a capability provided by two steps (`builders.py:39`), and `S3_CLIENT_CAPABILITY` means "the client under `S3ClientDepKey` is initialized", which the bucket step relies on.
- **Evidence:** `tests/unit/test_forze_s3/test_s3_lifecycle.py::test_s3_lifecycle_step_initializes_and_closes_a_named_client` (builds a plan holding both steps).
- **Class:** `discovery`: the duplicate-capability refusal showed up only when wiring two steps.
- **Proposed row:** none.

## D-553 — Refusal message and details

- **Touches:** row 6.
- **Built:** `exc.unavailable("Storage credentials are not available.", code=CREDENTIALS_UNAVAILABLE_CODE)`, no details: the `unavailable` kind shows its summary and code to the client, so the summary stays generic and names no endpoint or storage.
- **Evidence:** `test_deferred_client.py::TestRefusal::test_no_credentials_refuse_with_the_storage_code`.
- **Class:** `spec-gap`: wording only.
- **Proposed row:** none.

## D-554 — `refresh_margin` default kept at five minutes

- **Touches:** §10 "refresh_margin's default", row 7.
- **Built:** `timedelta(minutes=5)`, validated non-negative; `refresh_after` validated positive. RustFS's `AssumeRole` accepted `DurationSeconds=900` (STS's 15-minute minimum), which leaves ten minutes of use per set at the default.
- **Evidence:** `test_deferred_client.py::TestStaleness::test_expiry_inside_the_margin_resolves_once`, `TestCredentials::test_bad_client_settings_are_refused`; integration sets carry RustFS's `Expiration` as `expires_at`.
- **Class:** `spec-gap`: left for P2 by the RFC.
- **Proposed row:** none (§10 answered: five minutes).

## D-555 — Known adjacent issue (`RoutedS3Client` unleased access) is outside this phase

- **Touches:** §8 "`RoutedS3Client`'s unleased client access. Raised separately."
- **Built:** nothing. `DeferredS3Client` does not go through `RoutedTenantClientBase`, and a `RoutedS3Client` named as a storage's own client is refused, so P2 adds no path to the unleased `_get_client()` (`routed_client.py` storage base, every forwarded method) and does not make `guarded=True`'s "Unleased get()" refusal reachable.
- **Evidence:** `test_deps.py::test_a_routed_client_named_per_storage_is_refused`; `src/forze/application/contracts/tenancy/registry.py:243` (`get` raises on a guarded registry), `src/forze/application/integrations/storage/routed_client.py` (every method calls `_get_client()`).
- **Class:** `irreducible`: a pre-existing defect the RFC already parks.
- **Proposed row:** none.

## D-556 — A task a scope started keeps the replaced client until its call ends

- **Touches:** row 9 (`ASSUMED`): "a replaced client drains and closes after its last scope".
- **Built:** a call that reuses the lease its scope holds now takes a lease of its own, and
  releases it when the call ends. Before, a task the scope started with `asyncio.create_task`
  reused the scope's client without a lease, so when the scope exited after a rotation, the client
  closed under the task's call.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_a_task_the_scope_started_keeps_the_old_client_until_its_call_ends`
  (seen failing before the change).
- **Class:** `spec-gap`: row 9 counts scopes, and a task a scope started outlives it.
- **Proposed row:** 9 addendum `ASSUMED` — every call on a leased client holds its own lease, so a
  task a scope started keeps the client past the scope's exit.

## D-558 — A stale set counts as no inner client for `health()`

- **Touches:** row 12 (`ASSUMED`): "reports ready until a live inner client says otherwise"; §5.3 **Health** ("With a live inner client it returns that client's answer").
- **Built:** `health()` checked `self._live` for `None` or `retired` only, so once the live set expired with no traffic, or after `invalidate()` or a store rejection, every probe ran `list_buckets` with the dead set and returned not ready. The readiness probe then kept the pod out of traffic, no call reached `_acquire`, and nothing ever resolved a new set. Now a live inner client that `_is_stale` reports takes the same branch as no inner client: `("deferred", True)`, no provider call.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_health_reports_deferred_once_the_set_is_stale[expired]` and `[invalidated]` (both seen failing before the change with `('ok', True) == ('deferred', True)`; the fake's `health()` answers `ok`, so the old code probed the stale client; the provider count stays 1). Sabotage (drop `self._is_stale(inner)` from the guard): both fail.
- **Class:** `spec-gap`, from an independent review of the PR: the RFC wrote "a live inner client" where its own reasoning (a probe that holds traffic blocks the only path that resolves) covers a stale one too; knowable at design time.
- **Proposed row:** 12 amendment `ASSUMED` — `health()` reports `("deferred", True)` while there is no live inner client or its set is stale (expired or inside `refresh_margin`, invalidated, rejected, past `refresh_after`); it never probes with a stale set and never calls the provider.

## D-559 — A closed `DeferredS3Client` refuses calls and closes what a late resolution builds

- **Touches:** row 11 (`ASSUMED`): `startup()` and `close()`; the RFC is silent on `close()` racing a resolution and on calls after `close()`.
- **Built:** a `_closed` flag set first in `close()`. `_use` refuses every call after it, nested ones included, with `exc.internal("DeferredS3Client is closed.")`; `internal` matches what a closed plain `S3Client` raises (`S3 client is not initialized`, checked by calling `list_objects` on one after `close()`). `_resolve` checks the flag after the new inner client's `initialize` and, when set, closes that client and raises the same refusal instead of installing it, so a resolution in flight across `close()` leaves nothing open. Before, the late resolution installed a client nothing closed, and any call after `close()` built another.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_calls_after_close_refuse_and_build_nothing`, `test_a_resolution_finishing_after_close_closes_its_client` (both seen failing before the change). Sabotage: dropping the post-`initialize` check fails the second (the call succeeds on an installed client); dropping the `_use` check fails the first (a second provider call and a second inner client).
- **Class:** `spec-gap`, from an independent review of the PR: a lifecycle `close()` meeting a lazy single-flight resolution is knowable from the design; row 11 names `close()` without saying what it leaves behind.
- **Proposed row:** 11 addendum `ASSUMED` — after `close()`, calls refuse with `internal`, as a closed `S3Client` does, and a resolution that finishes after `close()` closes the client it built rather than installing it.

## D-560 — The invalidation check runs after the inner client initializes

- **Touches:** row 8 (`ASSUMED`): stale credentials are never used again; D-550's epoch ("an invalidation during an in-flight resolution makes its result stale too").
- **Built:** `_resolve` compared the epoch before `await client.initialize(...)`, so an `invalidate()` during that await was lost and the set it revoked went live as fresh. The comparison now runs where each result is kept: on the equal-fingerprint path (no await after the provider) and when the new `_Inner` is built, after `initialize`. Not reachable with today's `S3Client`, whose `initialize` does not yield (checked: a task scheduled before it does not run during it); it becomes reachable once `initialize` does real I/O.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_invalidate_while_the_client_initializes_resolves_again`, with a class-level `init_gate` on the fake inner client (seen failing before the change: one provider call instead of two). Sabotage (compare the epoch before `initialize` again): it fails.
- **Class:** `discovery`, from an independent review of the PR: the epoch is a build-time mechanism (D-550), and where its window ends depends on the last await in the resolution, which only the code has.
- **Proposed row:** none — row 8 already requires it; the fix makes the code meet it.

## D-561 — A presigned URL lasts no longer than the set that signed it

- **Touches:** row 4 (`ASSUMED`): `S3ClientCredentials.expires_at`; the RFC is silent on presigned URLs from a deferred client.
- **Built:** the three presign forwards (`presign_download_url`, `presign_upload_url`, `presign_multipart_part`) pass `expires_in` through `_url_lifetime`, called inside the scope so it reads the leased `_Inner` from the scope's hold (the set that signs, not whichever is live by then). It validates the caller's window first with `presign_expiry_seconds`, so a window past the 7-day cap is still refused rather than hidden by the cut; with no `expires_at` it returns the window unchanged; otherwise `min(expires_in, expires_at - now)`, so `S3Client`'s returned `expires_at` is when the URL stops verifying. A scope still open after its set expired (only reachable on a held lease, since a fresh acquire re-resolves inside `refresh_margin`) refuses with `unavailable`, `core.storage.credentials_unavailable`, rather than handing out a dead URL or passing a negative window on as a `validation` error. Revocation before `expires_at` is not predictable and is left alone; the docs page says so, and the CHANGELOG entry gains one sentence.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestPresign::test_a_url_ends_no_later_than_its_credentials` (parametrized over the three methods; a 6-minute set under `FrozenTimeSource` caps a 1-hour request to `_NOW + 6 min` and leaves a 2-minute one alone), `test_credentials_without_expiry_keep_the_window`, `test_an_out_of_range_window_is_still_refused`, `test_a_scope_that_outlived_its_set_refuses_to_sign`. All but the no-expiry test seen failing before the change. Sabotage: no cap fails the three parametrized cases; no window validation fails the out-of-range test; no expired-scope refusal fails the outlived-scope test.
- **Class:** `spec-gap`, from an independent review of the PR: the RFC introduces `expires_at` without saying what it does to URLs signed with the set, and `S3Client`'s own presign docstrings already note that temporary credentials bound a URL's life.
- **Proposed row:** new `ASSUMED` — a `DeferredS3Client`'s presigned URL lasts at most until the signing set's `expires_at`: `expires_in` is validated, then cut to the time left; a lease whose set has expired refuses to sign with `core.storage.credentials_unavailable`; early revocation is documented as unpredictable.

## D-573 — `close()` closes every inner client even when one close fails

- **Touches:** row 11 (`ASSUMED`): `startup()` and `close()`; D-559's row 11 addendum (what `close()` leaves behind).
- **Built:** `DeferredS3Client.close()` cleared `_live` and `_draining`, then awaited each inner `close()` in a plain loop, so one that raised or was cancelled left the rest open with no reference left to close them. Each inner is now retired and closed in turn with its failure (any `BaseException`, cancellation included) collected; once all have run, the first failure is raised. A loop rather than `AsyncExitStack`, because the stack raises the last failure, which can replace a cancellation with an ordinary error.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_close_closes_every_client_when_one_close_fails[failure0]` (`RuntimeError`) and `[failure1]` (`CancelledError`), both seen failing before the change with `new.closed is True` false: the draining client's close raised first and the live one never closed.
- **Class:** `spec-gap`, from a review of the PR: row 11 names `close()` without saying what a failing inner close does to the others.
- **Proposed row:** 11 addendum `ASSUMED` — `close()` closes every inner client even when one close fails or is cancelled, then raises the first failure.

## D-574 — A readiness probe the store rejects marks the set stale

- **Touches:** row 12 (`ASSUMED`): `health()` reports ready until a live inner client says otherwise; row 7 (`ASSUMED`): a store rejection marks the credentials stale; D-558's row 12 amendment.
- **Built:** `health()` probed through `S3Client.health()`, which flattens any error to `str(e)`, so a non-expiring key revoked after its last call failed every probe with `InvalidAccessKeyId` and was never marked stale; with readiness gating traffic, no call ever came to resolve a new set. `health()` now runs `list_buckets` on the leased inner client itself and passes a failure to `_note_rejection`, as every port call does. A rejection code makes the set stale and the probe returns `("deferred", True)` at once (a stale set counts as none, D-558), still without calling the provider. Any other failure, such as `AccessDenied` for a policy without `s3:ListAllMyBuckets` or a connection error, keeps the set and returns `(str(error), False)` as before. Chosen: the probe reports deferred on the rejection it finds, rather than not ready once and deferred from the next probe, so a revoked key never takes a pod out of traffic.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_a_probe_the_store_rejects_marks_the_set_stale` (seen failing before with `('An error occurred (InvalidAccessKeyId) ...', False) == ('deferred', True)`; the fake's `health()` mimicked `S3Client.health()` for the red run), and `tests/integration/test_forze_s3/test_s3_deferred_credentials.py::test_a_probe_the_store_rejects_lets_the_next_call_resolve` against RustFS (seen failing the same way, the store answering `InvalidAccessKeyId ... does not exist in our records`; a presign signs locally, so the unknown set goes live without meeting the store). Guard, green before and after: `test_a_probe_failing_otherwise_keeps_the_set[AccessDenied, ConnectionError]`.
- **Class:** `spec-gap`, from a review of the PR: row 7 lists rejection as a trigger for calls, row 12 has the probe use the live client, and neither says what a rejection seen by the probe does.
- **Proposed row:** 12 amendment `ASSUMED` — a probe the store rejects (row 7's codes) marks the set stale and reports `("deferred", True)`; any other probe failure reports not ready; the probe never calls the provider.

## D-575 — A presigned URL's window is floored to whole seconds

- **Touches:** D-561's proposed row (a presigned URL lasts at most until the signing set's `expires_at`).
- **Built:** `_url_lifetime` returned `min(expires_in, expires_at - now)` with the fraction kept, and `presign_expiry_seconds` in `S3Client` then rounds the window up, so 5.5 s left became a 6 s URL whose `expires_at` falls after the credentials'. The time left is now floored to whole seconds (`(expires_at - now) // timedelta(seconds=1)`), and with no whole second left the presign refuses with `core.storage.credentials_unavailable`, as an expired lease already did. A caller's own fractional window under the floor still rounds up, which stays within it because the floor is a whole number. Not addressed: the cut and `S3Client`'s returned `expires_at` read the clock separately, so on a real clock the reported expiry can pass the set's by the time between the two reads, when that exceeds the fraction the floor dropped (microseconds); the store refuses a request signed with expired credentials either way.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestPresign::test_a_url_ends_on_a_whole_second_before_its_credentials` (seen failing before: `_NOW + 6 s`, expected `_NOW + 5 s`) and `test_less_than_a_second_left_refuses_to_sign` (seen failing: no refusal). The fake's presign now rounds as `S3Client` does, through `presign_expiry_seconds`.
- **Class:** `discovery`, from a review of the PR: the rounding lives in `presign_expiry_seconds`, a shared helper the deferred client's cut runs before.
- **Proposed row:** D-561's new row, amended `ASSUMED` — `expires_in` is validated, then cut to the whole seconds the signing set has left; with less than one second left, or a lease past its set's expiry, the presign refuses with `core.storage.credentials_unavailable`.

## D-576 — Every scope binds a hold of its own

- **Touches:** row 9 (`ASSUMED`): a `client()` scope leases the live client and binds it for the whole adapter operation; D-556's row 9 addendum (a task a scope started keeps the client past the scope's exit).
- **Built:** a scope opened inside an open one, such as a task's `bound.client()` inside its parent's, took a lease on the parent's inner client but bound no hold, so it saw the parent's. Once the parent exited, its closed hold sent the task's next port call through `_acquire` to whichever set was live, while the task's scope was still open on the old one: one operation on two sets. `_use` now binds a new `_Hold` for every scope, a reused lease included, and closes and resets it on exit; the lease count is unchanged, so the old client stays open until the task's last use. The two branches of `_use` became one body.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_a_scope_a_task_opens_inside_another_keeps_its_client_after_the_parent` (seen failing before: the task's call ran on the new set, `(old.calls, new.calls) == (0, 2)` against `(1, 1)`).
- **Class:** `spec-gap`, from a review of the PR: D-556 counted a nested scope's lease but not its binding; a scope that outlives its parent is knowable from row 9.
- **Proposed row:** 9 addendum `ASSUMED` — every scope, nested or not, binds its own lease for its life, so its calls stay on the client it entered after an enclosing scope exits.

## D-577 — A set is never leased at or past its `expires_at`

- **Touches:** row 7 (`ASSUMED`): expiry is `expires_at` within `refresh_margin`; row 8 (`ASSUMED`): stale credentials are never used again, the next call resolves anew or fails; row 6 (`ASSUMED`): the refusal code.
- **Built:** `_is_stale` tested only `expires_at - now < refresh_margin`, and `_acquire` leased whatever a resolution returned. A provider handing over a set that had already expired got the call leased on it, and with `refresh_margin=0` a cached set was leased at its exact `expires_at`. Now `_is_stale` also reports a set at or past `expires_at`, whatever the margin, and `_acquire` refuses a freshly resolved set at or past `expires_at` with `unavailable`, `core.storage.credentials_unavailable`, for the leader and every follower sharing the result. Decided: refuse rather than resolve again. A cached expired set already resolves anew (row 8's first branch); a set the provider has just handed over expired would only be handed over again, so resolving again in the same call would loop on the provider. The dead set stays `_live` but stale, so `health()` reports deferred and the next call asks the provider again; it is not closed at once, because retiring it would send every waiting follower into a resolution of its own.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_a_set_handed_over_expired_refuses_and_touches_no_store[past0]` (at `expires_at`) and `[past1]` (one second past), both seen failing before (the call succeeded on the dead set); `test_a_cached_set_is_not_leased_at_its_expiry_with_no_margin` (seen failing before: one provider call, the call leased at the instant of expiry).
- **Class:** `spec-gap`, from a review of the PR: row 7 makes the margin the only expiry test, and a zero margin or a provider handing over a dead set is knowable at design time.
- **Proposed row:** 7 amendment `ASSUMED` — the margin is when to resolve early; no set is leased at or past its `expires_at`, whatever the margin, and one the provider hands over already expired refuses the call with `core.storage.credentials_unavailable`, as `None` does.

## D-578 — `credentials_unavailable` does not mean setup is missing

- **Touches:** row 6 (`ASSUMED`): `None` from the provider raises `unavailable`, code `core.storage.credentials_unavailable`.
- **Built:** the constant's docstring and the storage contract reference said the code means no credentials entered yet, and the docstring told a frontend it could key a setup screen on it. The code is also raised when a lease's set runs out before a presign (D-561), which consults no provider, and now when the provider hands over an expired set (D-577). The docstring, `pages/docs/reference/contracts/stores.md` and `pages/docs/integrations/s3.md` now name every cause and say the code alone cannot tell them apart, so a setup screen asks the app whether credentials were ever entered. The CHANGELOG entry ("with none, calls refuse with ...") describes the `None` case without claiming it is the only one, so it stays.
- **Evidence:** docs only; the causes the old text missed are pinned by `TestPresign::test_a_scope_that_outlived_its_set_refuses_to_sign`, `TestPresign::test_less_than_a_second_left_refuses_to_sign` and `TestStaleness::test_a_set_handed_over_expired_refuses_and_touches_no_store`, each raising the code without the provider returning `None`.
- **Class:** `drift`, from a review of the PR: row 6 ties the code to `None` from the provider, and the built client raises it on two more paths.
- **Proposed row:** 6 amendment `ASSUMED` — `core.storage.credentials_unavailable` means no usable credentials: the provider returned `None` or a set already expired, or a lease's set ran out before a presign. It does not by itself mean setup is missing. Accepted by the maintainer on 2026-12-05 as RFC 0097 row 25.

## D-579 — A caller never leases a set that went stale while it resolved

- **Touches:** row 8 (`ASSUMED`): stale credentials are never used again; D-550 and D-560 (an invalidation during a resolution makes its result stale).
- **Built:** a resolution invalidated while the provider ran or the client initialized came back marked stale, but `_acquire` checked only `retired` before leasing it, so the caller that started it, and every caller waiting on it, sent requests with the set the invalidation had revoked; only the next call resolved again. `_acquire` now leases a set only when it is neither retired nor stale, and otherwise loops, so those callers resolve again. Leases taken before the invalidation keep draining on the old set.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_a_call_waiting_on_a_resolution_invalidated_meanwhile_runs_on_the_next_set` (during the provider and during `initialize`) failed before the change: one provider call, and the call ran on the first set.
- **Class:** `discovery`, from a review of the PR: D-560 moved where the invalidation is seen but left the lease after it unchecked.
- **Proposed row:** none — row 8 already requires it.

## D-599 — `close()` retires every set before it waits on any

- **Touches:** D-559 (a closed `DeferredS3Client` refuses calls) and D-573 (`close()` closes every inner client).
- **Built:** `close()` set `_closed` and then retired each set just before awaiting that set's `close()`. A caller already waiting on a resolution could wake during an earlier set's close, find the live set not yet retired, and lease it after shutdown had begun; `_acquire` checks `_closed` only before it waits. Every set is now retired before the first await, so that caller loops, finds the client closed, and refuses with `internal`.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_a_caller_waking_while_close_drains_takes_no_lease` failed before the change: the waiting caller's call ran on the live set while `close()` waited on the draining one.
- **Class:** `discovery`, from a review of the PR: D-573 kept every close running but left the retirement inside the loop of awaits.
- **Proposed row:** none.

## D-600 — A nested call refuses once its scope's set has expired

- **Touches:** D-577 (no set is leased at or past its `expires_at`) and D-576 (every scope binds a hold of its own).
- **Built:** a call inside an open `client()` scope reused the scope's set without going through `_acquire`, so a scope that outlived its set's `expires_at` sent nested calls with dead credentials. The nested path now refuses with `core.storage.credentials_unavailable` when the set has expired. It does not switch sets inside the scope, and a set that is still valid is reused as before, including one an `invalidate()` has since marked stale.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_a_nested_call_in_a_scope_past_its_sets_expiry_refuses` failed before the change: the nested call ran on the expired set.
- **Class:** `discovery`, from a review of the PR: D-577 checked expiry where a set is leased, and the nested path takes no lease of that kind.
- **Proposed row:** none — D-577's amendment to row 7 already requires it.

## D-601 — A store rejection during a refresh is not cleared by the same set

- **Touches:** row 8 (`ASSUMED`): stale credentials are never used again; D-579.
- **Built:** a refresh that found the provider returning the live set's credentials cleared the set's staleness unless an `invalidate()` had run meanwhile. A rejection recorded by another scope while the provider ran was cleared with it, so the refreshing caller leased the rejected set and its call failed. Rejections of the live set are now counted beside invalidations, and either one during the provider call leaves the returned set stale, so the caller resolves again. A rejection recorded before the refresh started still lets the same credentials be reused.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_a_rejection_during_a_refresh_is_not_cleared_by_the_same_set` failed before the change: the refreshing call ran on the rejected set and failed.
- **Class:** `discovery`, from a review of the PR: D-579 checked staleness after a resolution, but the same-credentials path reset what a rejection had set.
- **Proposed row:** none — row 8 already requires it.

  itself stays in P2 (row 21).
