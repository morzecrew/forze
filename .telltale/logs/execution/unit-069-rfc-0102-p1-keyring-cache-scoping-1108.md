# Unit 69 · RFC 0102 P1 — keyring cache scoping (#1108)

Branch `feat/keyring-cache-scoping`, PR #1108. §12's P1: cache identity (§5.1), scope rules S1–S4
and the call-site census (§5.2), generations, `revoke()` and the fork hook (§5.4), the
tenant-to-key map's expiry (§5.5) and the four counters (§5.6), in one PR that carries S2's
behaviour change. P2's `DataKeyBudget` and P3 are not built, and every default is unchanged. Row
16 was the one `OPEN` row in P1's reach and is settled in D-701; row 8 is P2's. The one `LOCKED`
row, row 1, was honored.

**Drift count: 0.** Thirty-two entries, D-700 to D-731: twenty-six `spec-gap`, six `discovery`; D-711 to D-731 came from reviews of the PR. The
discoveries are row 16's answer, which the codec's call order decides (D-701), a series store
that would have set rows aside on S2's new refusal (D-707), and a `Keyring` that attrs left
unhashable, which the fork hook's `WeakSet` needs (D-708). The gap with the widest reach is S2's
claim that a static directory sees no change: a replaced key it no longer names now needs
declaring as the previous key (D-700). Most of the others are things P1 needed named that the RFC
left to the code: where the sync open's authorization comes from, a cache scope for unscoped
decrypts, and how the census tells a keyring decrypt from another `decrypt`. The self-audit of
the branch found D-710: a warm or unwrap pre-pass that a purge straddled left the sync call after
it to fail. Forty-three deliberate breaks, each failing at least one test; sixty-six distinct
tests were seen red, every new test among them and every existing test whose assertion changed. Two integration
tests read the old behaviour and were updated: a Vault test that decrypted a tenant's value with
no tenant, and a portability test matching the old refusal message.

## D-700 — A replaced static key needs declaring for reads that name no tenant

- **Touches:** row 1 (`LOCKED`, honored); §5.2 S2 ("Under `StaticKeyDirectory` nothing
  changes").
- **Built:** S2 as row 1 states it: a `tenant=None` decrypt accepts the key the directory resolves
  for no tenant, or its previous key, and refuses any other with
  `core.crypto.key_id_unauthorized` before a KMS call. Under a `StaticKeyDirectory` whose key was
  replaced without `previous_key_ref`, a `tenant=None` read of a value sealed under the old key
  now refuses this way, whether or not the KMS still holds that key. The changelog's
  **Breaking** entry says to declare the replaced key as the previous one.
- **Evidence:** `tests/unit/test_forze_kms/local/test_key_management.py::test_dropping_the_previous_key_closes_the_overlap`
  (a directory naming only v2 refuses a v1 envelope with `key_id_unauthorized`; declaring v1 as
  previous reaches the KMS, which refuses with `master_key_unknown` once v1 leaves its map), and
  `test_key_file.py::test_add_and_remove_keys_compose_with_a_rotation_overlap`, which now declares
  its previous key. Sabotage: `None` skipping the sync check failed the first.
- **Class:** `spec-gap`: the KMS rotation tests that read a replaced key with no tenant and no
  declared previous key existed when the RFC was written.
- **Proposed row:** new, `ASSUMED` — S2's "nothing changes" holds for values under the static
  directory's current key; values under a replaced key need it declared as the previous key,
  and the release notes say so.

## D-701 — A frozen snapshot inherits the pre-pass's authorization

- **Touches:** row 16 (`OPEN`), §10, row 2 (`ASSUMED`).
- **Built:** `freeze_decryptor(envelopes, *, tenant=None)` copies only the entries cached under
  the named scope and records the fence. A snapshot open looks up `(scope, key id, version,
  suite, wrapped key)` and raises `cipher_not_warm` on a miss; it does not run the key-id check
  again. Every entry it can find was put there by a fill that authorized that scope.
- **Evidence:** the codec's call order: `_adecode_rows` in
  `forze/application/integrations/persistence/gateway_mixins.py` awaits `_prepare_decode` (the
  async pre-pass, with the tenant) immediately before freezing. A synchronous re-check would
  raise `cipher_not_warm` for overlap envelopes under a directory whose previous-key lookup is
  async only (`YcKmsKeyDirectory.resolve_previous`), so a batch read during a KEK migration would
  fail where a single-row read passes. Tests:
  `test_keyring_scope.py::test_a_snapshot_frozen_under_tenant_a_never_answers_tenant_b` and
  `::test_a_snapshot_reads_only_the_keys_warmed_under_its_scope`; collapsing every scope to one
  failed both.
- **Class:** `discovery`: row 16 left this to execution, and both deciding facts are in the code.
- **Proposed row:** settles row 16, `ASSUMED` — the snapshot inherits the pre-pass's authorization
  through its scope-keyed lookup, and records the fence it was frozen under.

## D-702 — A synchronous open finds only its own scope's keys and does not re-check

- **Touches:** row 2 (`ASSUMED`), row 5 (`ASSUMED`), §5.2 S1–S2.
- **Built:** `decrypt_sync` and `decrypt_envelope_sync` take `tenant=None` and look up the scoped
  entry, raising `cipher_not_warm` on a miss, without a key-id check of their own. The async
  `decrypt` still authorizes before its lookup, as before. A sync open must therefore name the
  tenant its `ensure_unwrapped` warmed; one that names none after a tenant's pre-pass now misses.
  That is the second **Breaking** note in the changelog.
- **Evidence:** `test_keyring_scope.py::test_a_tenant_a_entry_never_answers_a_tenant_b_sync_open`
  (red with scopes collapsed); `test_keyring.py::test_sync_guard_fails_closed_under_an_async_only_directory`
  (red with `None` skipping the sync check).
- **Class:** `spec-gap`: row 2 says a hit carries the filling call's authorization, and the RFC
  does not say whether the sync open relies on that or checks again.
- **Proposed row:** fold into row 2: on the sync paths the scope-keyed hit is the authorization.

## D-703 — The scope capability is public and probed by signature

- **Touches:** row 5 (`ASSUMED`): "a `_SupportsScopedDecrypt` capability the codec probes".
- **Built:** `SupportsScopedDecrypt` (a `Protocol` with `decrypt_envelope_sync(..., tenant)` and
  `freeze_decryptor(..., tenant)`) and `takes_decrypt_scope(cipher)`, a `TypeGuard` that reads
  `inspect.signature` for a `tenant` parameter, both in `forze/application/integrations/crypto/codec.py`
  and not re-exported. The codec decides once per instance; the search snapshot imports the same
  probe. `FieldCipherPort` is unchanged.
- **Evidence:** a runtime-checkable protocol's `isinstance` sees method names, not keywords, so
  every cipher with `decrypt_envelope_sync` would pass it. The search snapshot needs the probe
  from another module, and the repo has no import of a private name across modules. Sabotage: the
  codec never taking the scoped path failed three document and codec tests; the snapshot never
  taking it failed `test_snapshot_encryption.py::test_a_tenant_bound_snapshot_opens_under_its_tenant_scope`.
- **Class:** `spec-gap`.
- **Proposed row:** amend row 5's name: a public `SupportsScopedDecrypt` with a signature probe,
  `takes_decrypt_scope`.

## D-704 — Unscoped decrypts cache under a scope of their own

- **Touches:** row 1 (`LOCKED`, honored), row 2 (`ASSUMED`), §5.2 S4.
- **Built:** `decrypt_unscoped` counts the call on entry, checks the suite and AAD as every
  decrypt does, and caches under the sentinel scope `"\x00unscoped"`, which no tenant id can
  equal. An unscoped fill never answers a scoped call, and no scoped entry answers it.
- **Evidence:** `test_keyring_scope.py::test_unscoped_and_scoped_entries_never_serve_each_other`
  (red with the unscoped call cached under the deployment's scope);
  `::test_an_unscoped_decrypt_still_checks_the_aad_and_the_suite` (red with its suite check
  removed).
- **Class:** `spec-gap`: S4 says the method is counted and on no port, and is silent on its cache.
- **Proposed row:** new, `ASSUMED` — `decrypt_unscoped` caches under its own scope, so it shares
  no entry with a scoped call.

## D-705 — The tenant-to-key map keeps out of date answers by not publishing them

- **Touches:** row 14 (`ASSUMED`), §5.5 ("carry the decrypt-side TTL expiry … and the generation
  they were filled in").
- **Built:** an entry carries its expiry only. A resolution is published only when no purge or
  revoke ran while the directory answered, and purge empties the map, so no entry from an earlier
  generation can exist to be compared. A stale entry is a miss and the directory is read again.
- **Evidence:** `test_keyring_lifecycle.py::test_a_resolution_that_straddles_a_purge_is_not_remembered`
  (red with the publish unconditional); `::test_a_tenant_to_key_resolution_expires_with_the_decrypt_ttl`
  (red with expiry ignored).
- **Class:** `spec-gap`: the same guarantee by another mechanism; nothing reads a stored generation.
- **Proposed row:** fold into row 14: resolutions are not published across a generation change.

## D-706 — What each counter counts

- **Touches:** row 15 (`ASSUMED`), §5.6.
- **Built:** `budget_rotations` counts an active key retired by its use bound or TTL, on the async
  and sync seal paths; a warm does not spend a use. `fenced_fills` counts every fill kept out of
  the cache, after a purge and after a revoke. `unscoped_decrypts` counts each call on entry,
  whether or not it opens. `revocations` counts `revoke()` calls, a forked child's included.
  `instrument_crypto` exports all four as observable counters labelled `forze.keyring` only.
  Row 15's "exposes its budget" is P2's `DataKeyBudget` and is not built.
- **Evidence:** `test_crypto_telemetry.py::test_instrument_crypto_reports_rotations_unscoped_decrypts_and_revocations`
  (red with one counter reading another field); `test_keyring_lifecycle.py::test_warming_spends_no_use_and_each_retired_key_counts_one_rotation`
  (red with either rotation increment removed, and with warm consuming).
- **Class:** `spec-gap`: §5.6 names the counters, not their events.
- **Proposed row:** fold into row 15, with these definitions.

## D-707 — A series store moves nothing aside on a key-id refusal

- **Touches:** §5.2 S2; RFC 0098 §5.2 (a series sets aside what it cannot open).
- **Built:** the series codec's `unopenable` returns `False` for `core.crypto.key_id_unauthorized`,
  so the error reaches the caller and no row or store is set aside. A row naming a key id the
  directory does not declare now blocks reads until the key is declared, where a lost key or a
  damaged row is still set aside.
- **Evidence:** `tests/unit/test_forze/application/integrations/test_series_codec.py::test_only_a_lost_key_or_a_bad_row_counts_as_unopenable`
  (red with the exclusion removed).
- **Class:** `discovery`: before S2 a series decrypt named no scope and was never refused this way.
  S2 makes a directory misconfiguration look like a lost key to the series' quarantine rule.
- **Proposed row:** new, `ASSUMED` — a key-id refusal is a configuration fault, not an unopenable
  row; a series reports it and moves nothing.

## D-708 — A keyring compares by identity

- **Touches:** row 11 (`ASSUMED`): the fork hook walks a `WeakSet` of keyrings.
- **Built:** `Keyring` is `attrs.define(eq=False)`: equality is identity and the class is
  hashable. attrs' generated `__eq__` made it unhashable, and a `WeakSet` refused it. Two keyrings
  never compared equal before either, since each holds its own lock objects.
- **Evidence:** `test_keyring_fork.py` (all three tests construct and fork with keyrings in the
  set); the first construction raised `TypeError: cannot use weakref as set element` before the
  change.
- **Class:** `discovery`.
- **Proposed row:** fold into row 11.

## D-709 — The census finds keyring decrypts by name and keyword

- **Touches:** §5.2 S3, §6 "Census".
- **Built:** `tests/unit/test_forze/application/integrations/crypto/test_decrypt_scope_census.py`
  walks `src/` and treats a call as a keyring decrypt when its method is `ensure_unwrapped`,
  `decrypt_stream` or `open_chunked_stream`, or `decrypt` with an `aad=` keyword (a field cipher's
  `decrypt` takes none). Each must pass `tenant=`. A literal `None` is allowed in five modules (the
  series codec, three SQLite files, TOTP), and a call with no scope or a `decrypt_unscoped` only in
  the Temporal codec. A minimum set of modules must be found, so a walk that finds nothing fails.
- **Evidence:** red with `payload.py` dropping its scope, red with the idempotency store passing a
  literal `None`, and red with the source root misplaced (the expected modules went missing).
- **Class:** `spec-gap`: the AST carries no receiver types, so the rule needed a shape the RFC
  does not give.
- **Proposed row:** none; a test detail.

## D-710 — A pre-pass that a purge straddles runs again

- **Touches:** row 9 (`ASSUMED`): a fill that straddles `purge()` "serves its own call and is not
  cached"; row 10 (`ASSUMED`): `purge()` lets in-flight work finish.
- **Built:** `warm` and `ensure_unwrapped` exist to fill the cache for the sync call that follows
  them. Each reads the generation before it starts and, if a purge or revoke ran meanwhile, runs
  once more in full, so what it filled is cached in the current generation. A lock that refuses
  the KMS then surfaces from the pre-pass as `core.crypto.locked`, not from the sync call after
  it as `cipher_not_warm`. A second straddle is settled by D-714 and D-721: the pre-pass returns
  only once the sync call after it would hit, and otherwise raises `core.crypto.cache_purged`,
  so a batch read never goes on to fail with `cipher_not_warm`.
- **Evidence:** `test_keyring_lifecycle.py::test_a_pre_pass_that_straddles_a_purge_runs_again_so_sync_calls_hit`
  (a two-envelope batch whose purge lands after the first key is cached, then a warm) and
  `::test_a_pre_pass_that_straddles_a_lock_meets_the_locked_backend`; removing either rerun failed
  them. Found by the self-audit: as first built, a batch read whose pre-pass a purge straddled
  failed with `cipher_not_warm`, an `internal` error, where purge promises in-flight work
  finishes.
- **Class:** `spec-gap`: row 9 says the straddling result serves its call, and a pre-pass's call
  is the cache fill.
- **Proposed row:** fold into row 9: a pre-pass serves its call by running again in the new
  generation.

## D-711 — A key that is out keeps its error through the TOTP adapter

- **Touches:** §5.5 (`core.crypto.key_revoked`, kind `unavailable`, reaching callers).
- **Built:** the TOTP adapter turned every `CoreException` from `decrypt` into `internal`
  `totp_secret_unreadable`, so a revoked, locked or unreachable key read as a corrupt secret. It
  now applies the rule the SQLite adapters already use (`unopenable`): only a secret that does
  not open is unreadable, and any other error propagates.
- **Evidence:** `test_totp_adapter.py::TestSealing::test_a_key_that_cannot_be_reached_propagates_its_error`
  (revoked, locked, unreachable), all three red before the change. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-712 — A snapshot that takes no scope is not taken for a cipher whose open does

- **Touches:** row 5 (`ASSUMED`), as D-703 named it: one capability covering the sync open and
  the snapshot.
- **Built:** `takes_decrypt_scope` reads the open's signature only, so a cipher could take
  `tenant=` on `decrypt_envelope_sync` and not on `freeze_decryptor`. `freeze_for_decrypt` now
  reads the snapshot's signature too and, when it lacks `tenant`, returns `None`, so the batch
  decodes inline through the scoped open.
- **Evidence:** `test_decrypt_snapshot.py::test_a_cipher_whose_snapshot_takes_no_scope_is_decoded_inline`,
  red before the change with `TypeError: ... got an unexpected keyword argument 'tenant'` from
  `freeze_decryptor`. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** amend row 5: the codec snapshots a scoped cipher only if its snapshot takes the
  scope too, and otherwise decodes inline.

## D-713 — A revoke during the key lookup drops the fill too

- **Touches:** row 9 (`ASSUMED`): a fill that straddles `revoke()` "is dropped and re-resolved
  once"; §5.4: the resolution "meets the KMS as it now is: ... the new key after a repoint".
- **Built:** a seal reads the fence before it resolves the key, and an open before it checks the
  envelope's key id, on `encrypt`, `warm`, `decrypt` and `ensure_unwrapped`; the fill compares
  that value. A fill whose fence has moved by the time it holds its stripe is dropped before any
  KMS call (counted in `fenced_fills`), and the key is resolved or checked once more against the
  directory as it now is. `decrypt_unscoped` checks no key id and reads the fence at its fill.
- **Evidence:** `test_keyring_lifecycle.py::test_a_seal_whose_key_lookup_straddles_a_revoke_looks_the_key_up_once_more`
  (a revoke and a repoint while the directory answers: the seal uses the new key and makes one
  KMS call) and `::test_an_open_whose_key_check_straddles_a_revoke_checks_the_key_once_more`
  (`decrypt` and `ensure_unwrapped`: the key is checked against the repointed directory, nothing
  is unwrapped, and a sync open after it finds nothing cached). Both seal and `decrypt` cases were
  red before the change. `::test_a_second_revoke_during_the_second_key_check_is_key_revoked` pins
  the second attempt's read; moving any of the four reads after its lookup, or dropping either
  pre-KMS check, failed one of these. `::test_a_seal_waiting_for_its_stripe_through_a_revoke_looks_its_key_up_once_more`
  pins a seal resolved before the revoke that waits for its stripe (it seals under the old
  version against the keyring as first built). Raised by a review of the PR.
- **Class:** `spec-gap`: row 9 names the KMS straddle. A straddled directory lookup is the same
  fill.
- **Proposed row:** amend row 9: the fence is read before the key lookup, so a revoke anywhere in
  a fill drops it.

## D-714 — A pre-pass emptied again during its rerun raises `cache_purged`

- **Touches:** row 9 (`ASSUMED`) and D-710, whose last sentence this replaces.
- **Built:** `warm` and `ensure_unwrapped` still run once more when a purge or revoke empties
  the cache while they run. If the cache is emptied again during that run, each now raises
  `unavailable` `core.crypto.cache_purged` (a new code in the `core.crypto` family), so the
  caller retries a request rather than returning with no keys cached. A revoke during a KMS
  call still ends in the fill's own `core.crypto.key_revoked`. `kms.md` names the code beside
  `purge`.
- **Evidence:** `test_keyring_lifecycle.py::test_a_pre_pass_purged_again_while_it_reruns_raises_cache_purged`
  (`warm` and `ensure_unwrapped`, a purge inside each attempt's KMS call), red before the change:
  both calls returned. Raised by a review of the PR.
- **Class:** `spec-gap`: row 9 bounds a revoke's straddles and says nothing of a purge's.
- **Proposed row:** fold into row 9: a pre-pass runs at most twice, then raises
  `core.crypto.cache_purged`.

## D-715 — Every seal seeds its own scope, a cached key's included

- **Touches:** §5.1: "the encrypt-side fill seeds the decrypt cache under the sealing call's
  scope".
- **Built:** the encrypt cache is keyed by key id, version and suite, so scopes sharing a key,
  such as every tenant under a static directory, share one active data key. Only the fill
  seeded the decrypt cache, under the scope that filled it. Every seal now seeds its own scope
  when the entry is missing: the async and sync fills, a cached hit on `encrypt` and `warm`,
  and a cached hit on `encrypt_sync`. The scope resolved the key itself, so the seed carries
  that authorization. A present entry is left as it is, so its TTL is not refreshed. A write
  path that decodes the rows it just wrote with no decrypt pre-pass, such as the Postgres
  gateway's `create_many`, relies on the seed.
- **Evidence:** `test_keyring_scope.py::test_a_second_scope_sealing_under_a_cached_key_reads_its_write_back`
  (`encrypt`, `warm` then `encrypt_sync`, and `encrypt_sync` with the key lookup already
  known), all three red before the change with `cipher_not_warm`. Raised by a review of the PR.
- **Class:** `spec-gap`: §5.1 names the fill, and a seal that hits the cache fills nothing.
- **Proposed row:** none; amend §5.1's sentence to "each seal seeds the decrypt cache under its
  own scope".

## D-716 — An open that waited for its stripe through a revoke checks its key again

- **Touches:** row 9 (`ASSUMED`) and D-713.
- **Built:** D-713 carried the pre-check fence into `_fill_dek` and compared it before the
  lock-free cache lookup and after the KMS call. `_fill_dek` now also compares it once it holds
  the stripe, before the cache lookup there and before any KMS request. A revoke while an open
  waited for its stripe goes to the existing path that checks the key id again, so no unwrap is
  requested on the earlier check. This covers `ensure_unwrapped`'s `authorized_under` path too.
  `_active_data_key` already compared it under the stripe. The comparison before the lock-free
  lookup is dropped as redundant: an entry found there was published by a fill whose own
  comparison ran after any revoke, so only counters differed (its sabotage survived).
- **Evidence:** `test_keyring_lifecycle.py::test_an_open_waiting_for_its_stripe_through_a_revoke_checks_its_key_once_more`
  (two opens on one stripe; a revoke and a repoint while the second waits): red before the
  change with two unwraps, one after. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** fold into row 9 with D-713.

## D-717 — A snapshot records the fence read before its envelopes

- **Touches:** §5.4: the frozen snapshot "records its scope and the fence it was taken under".
- **Built:** `freeze_decryptor` reads the fence before it iterates `envelopes` and gives the
  snapshot that value. A revoke while a lazy iterable runs therefore stops the snapshot at its
  first open with `core.crypto.key_revoked`. A purge still lets it finish.
- **Evidence:** `test_keyring_lifecycle.py::test_a_snapshot_whose_envelopes_are_read_through_a_revoke_opens_nothing`
  (a generator that revokes between its two envelopes), red before the change. Raised by a
  review of the PR.
- **Class:** `spec-gap`: "taken under" did not say when.
- **Proposed row:** fold into row 10: the snapshot's fence is read before its envelopes.

## D-718 — A seeded decrypt entry expires with the active key

- **Touches:** D-715 and §5.5's TTLs.
- **Built:** D-715 seeded each sealing scope with a fresh decrypt TTL, so a scope that sealed late
  in an active key's life kept its entry past the key's expiry. The seed now carries the active
  key's own deadline, on fills and cached hits alike. A scope's entry never outlives the key that
  filled it, and a present entry is still left as it is.
- **Evidence:** `test_keyring_lifecycle.py::test_a_scope_seeded_from_a_cached_key_loses_the_entry_when_the_key_expires`
  (a TTL of 10, tenant B sealing on a hit at 6: its sync open refuses at 12), red before the
  change. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none; §5.1's seeding sentence, amended as D-715 proposes, adds "expiring with
  the active key".

## D-719 — A refusal reads the current key once more

- **Touches:** S1–S2 (§5.2) and the key-id check, which predates this RFC: its tenant-to-key map
  answered from cache, and the previous key was read in a second call.
- **Built:** the check accepts a key id the directory names as current or previous. It tries the
  cached current key, then the previous key; before refusing, it now reads the current key from
  the directory once more and remembers it. A process that cached the current key before a
  rotation opens the new key's values, and a key the directory moves from previous to current
  between the two reads is accepted. A key the directory names as neither is still refused. The
  sync check does the same through a synchronous directory, and an async-only one refuses as
  before. A refusal now costs one more directory read.
- **Evidence:** `test_keyring_scope.py::test_a_rotation_reaches_a_scope_whose_current_key_is_cached`
  and `::test_a_key_moved_to_current_between_the_reads_of_one_check_opens`, each on `decrypt`
  and on the sync pre-pass: all four red before the change with `key_id_unauthorized`. The first
  also pins that a never-named key is refused. Raised by a review of the PR.
- **Class:** `discovery`: the stale cached current key was there before this branch.
- **Proposed row:** none.

## D-720 — A slow key lookup never replaces one that started later

- **Touches:** §5.5 (the tenant-to-key map) and D-705. The overwrite predates this RFC.
- **Built:** the map kept whichever answer arrived last. A repoint moves no generation, so a slow
  lookup that read the old key could replace a later lookup's answer, and `encrypt_sync` sealed
  under it until the entry expired. Each lookup now takes a number from a per-keyring counter as
  it starts, the entry records it, and only a lookup that started later replaces an entry. A
  synchronous lookup takes its number when it remembers. The directory port carries no version,
  so start order stands in for read order. That is exact for a directory that reads as it is
  called, as the shipped ones do. A directory that reorders its own reads would need a versioned
  answer, which is a port change and not in this PR (a candidate for P2's directory work).
- **Evidence:** `test_keyring_lifecycle.py::test_a_slow_key_lookup_from_before_a_repoint_does_not_replace_a_later_one`
  (a lookup that reads v1 and answers at 2, then a repoint and a lookup that reads v2 at once: a
  sync seal afterwards uses v2), red before the change. Raised by a review of the PR.
- **Class:** `discovery`.
- **Proposed row:** none; §5.5 gains "a later-started lookup's answer wins".

## D-721 — A pre-pass returns once the sync call after it would hit

- **Touches:** row 9 (`ASSUMED`), row 10 (`ASSUMED`), D-710 and D-714.
- **Built:** D-710 and D-714 decided whether to run again by comparing the generation. That missed
  a key lookup whose TTL ran out during a slow KMS call, which left `warm` returning with
  `encrypt_sync` unable to find the key. It also refused a rerun whose fill started after the last
  purge and was cached. Each pre-pass now checks what the sync call needs:
  - `warm` checks the scope's remembered key and a usable active key for it;
  - `ensure_unwrapped` checks every envelope's key under the scope.
  If anything is missing it runs once more, with a fresh key lookup that keeps its own TTL. If the
  second run leaves something missing, it raises `core.crypto.cache_purged`, whose message now
  names a purge, a revoke or a TTL. `kms.md` and the CHANGELOG line say the same.
- **Evidence:** in `test_keyring_lifecycle.py`, both red before the change:
  - `::test_a_warm_whose_key_lookup_expires_during_the_kms_call_looks_it_up_again`: a TTL of half
    the KMS delay; `encrypt_sync` raised `cipher_not_warm`.
  - `::test_a_rerun_whose_fill_starts_after_the_last_purge_returns_warm`: a purge inside the
    first unwrap, then one inside the rerun's key check; it raised `cache_purged`.

  The D-710 and D-714 tests still pass. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** fold into row 9 with D-714: a pre-pass runs at most twice, until the sync call
  it prepares would hit, then raises `core.crypto.cache_purged`. Row 10 names that error.

## D-722 — The field-cipher port documents scoped opens

- **Touches:** D-703 (`FieldCipherPort` unchanged) and the breaking CHANGELOG line on scoped sync
  opens.
- **Built:** `FieldCipherPort` keeps its tenantless sync signatures. Its docstring now documents
  scoped opens. A cipher with a scoped decrypt cache takes `tenant=` on `decrypt_sync`,
  `decrypt_envelope_sync` and `freeze_decryptor`. It finds a key only under the tenant
  `ensure_unwrapped` ran under, and with no tenant it looks in the deployment's scope, so a
  tenant's pre-pass followed by a tenantless open raises `cipher_not_warm`. `ensure_unwrapped`'s
  `tenant` and `decrypt_sync` point to that rule.
- **Evidence:** `test_keyring_scope.py::test_a_tenant_a_entry_never_answers_a_tenant_b_sync_open`
  pins it: after tenant A's pre-pass, a tenantless sync open raises `cipher_not_warm`. Docs only.
  Raised by a review of the PR.
- **Class:** `spec-gap`: D-703 kept the port's signature and said nothing in its docs.
- **Proposed row:** amend row 5: the port documents the keyword it does not declare.

## D-723 — A repoint reaches sync seals at the next warm

- **Touches:** §5.1 ("a version repoint applies from the next seal") and the CHANGELOG line that
  repeats it.
- **Built:** `encrypt_sync` cannot read the directory. It seals under the key the scope's last
  lookup found, whether from a `warm`, an async seal or a key check. With no TTL that lookup never
  expires, so a repoint reaches sync seals at the next `warm`, which reads the directory each time
  and which the field codec runs before every encode. The contract now says so: `FieldCipherPort.warm`
  and `encrypt_sync`, `Keyring.encrypt_sync`, the encryption page and the CHANGELOG line ("from
  the next seal, or a sync seal's next `warm`"). That line was shortened to stay within 320
  characters. Expiring the lookup on the sync path would leave sync seals cold with nothing to
  refill them, so the rule is stated rather than changed.
- **Evidence:** `test_keyring_scope.py::test_a_version_repoint_reaches_sync_seals_at_the_next_warm`
  (warm, sync seal v1, repoint, sync seal still v1, warm, sync seal v2). It pins the stated rule.
  Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none; §5.1's sentence gains "or, for a sync seal, from the next warm".

## D-724 — A dropped answer still outranks an older lookup

- **Touches:** D-720.
- **Built:** D-720 compared start numbers only against the scope's remembered entry. Once that
  entry was evicted by another scope or dropped on expiry, a lookup that started before it could
  remember its older answer, and `encrypt_sync` sealed under the old key. The keyring now keeps
  the latest start among answers dropped by eviction or expiry, and a scope with no entry
  remembers only a lookup that started after it. The mark is shared by every scope, so an older
  lookup elsewhere is served but not remembered and its scope reads the directory again; nothing
  older is ever kept. A purge needs no mark, since it already drops every lookup still out.
- **Evidence:** `test_keyring_lifecycle.py::test_a_slow_key_lookup_does_not_replace_a_later_one_that_was_evicted`
  (`enc_cache_max=1`, the later answer evicted by another tenant's lookup), red before the change;
  `..._that_expired` (the later answer dropped on expiry). Removing either mark fails its test.
  Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none; folds into D-720's "a later-started lookup's answer wins".

## D-725 — A positional-only `tenant` is not a scope keyword

- **Touches:** D-703 and D-712 (the signature probe).
- **Built:** the probe checked only that a parameter named `tenant` exists. A cipher declaring
  `decrypt_envelope_sync(self, envelope, tenant=None, /, *, aad=b"")` would then be called with
  `tenant=` and raise `TypeError`. `_takes_tenant` now accepts the name only as a
  positional-or-keyword or keyword-only parameter, for the open and the snapshot alike. Such a
  cipher is called without the keyword, as before this branch.
- **Evidence:** `test_decrypt_snapshot.py::test_a_cipher_taking_tenant_by_position_only_is_called_as_before`,
  red before the change with `TypeError: ... positional-only arguments passed as keyword
  arguments: 'tenant'`. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** amend row 5: the probe reads a `tenant` the call can pass by keyword.

## D-726 — A KMS call that fails across a revoke is fenced like one that answers

- **Touches:** row 9 (`ASSUMED`) and §5.4: a revoke during the KMS call drops the fill, and the
  streams raise `core.crypto.key_revoked`.
- **Built:** each of the five async KMS call sites compared the fence only after a successful
  return, so a call that failed across a revoke surfaced the backend's own error. They now
  compare it on failure too:
  - `_active_data_key` and `_fill_dek` treat the failed call as a fenced fill (counted in
    `fenced_fills`) and resolve once more, so `encrypt`, `warm`, `decrypt`, `ensure_unwrapped` and
    `decrypt_unscoped` meet the KMS as it now is;
  - `encrypt_stream`, `decrypt_stream` and `open_chunked_stream` raise `key_revoked` in place of
    the error.

  With no revoke the error propagates as before. The synchronous KMS calls cannot straddle a
  revoke. A directory or key-check failure keeps its own error: it carries no key material.
- **Evidence:** in `test_keyring_lifecycle.py`, with a backend whose call fails after a delay:
  - `::test_a_kms_call_that_fails_across_a_revoke_resolves_once_more` (`decrypt`,
    `decrypt_unscoped`, `encrypt`) and `::test_a_stream_whose_kms_call_fails_across_a_revoke_is_key_revoked`
    (all three streams) were red before the change with `RuntimeError: connection dropped`;
  - `::test_a_kms_call_that_fails_with_no_revoke_raises_its_error` pins that the error still
    surfaces with no revoke.

  Raised by a review of the PR.
- **Class:** `spec-gap`: row 9 names the answer that straddles, not the failure.
- **Proposed row:** fold into row 9: a KMS call that answers or fails across a revoke is fenced.

## D-727 — A sync key check that cannot read the directory asks for the pre-pass

- **Touches:** D-719, whose "an async-only one refuses as before" this replaces, and the sync
  check's own contract: never refuse on a half-known state.
- **Built:** with a synchronous KMS and an async-only directory, a remembered key from before a
  repoint missed a valid envelope's key id. The sync check could not read the directory again,
  yet refused with `key_id_unauthorized`. It now raises `cipher_not_warm` there, so the async
  pre-pass reads the directory and decides. `key_id_unauthorized` stays for a synchronous
  directory that confirms the mismatch. Nothing is accepted that the directory does not name.
- **Evidence:** `test_keyring_scope.py::test_a_sync_check_that_cannot_reread_an_async_directory_asks_for_the_pre_pass`
  (k1 remembered, repoint to k2, a sync pre-pass for a k2 envelope), red before the change with
  `key_id_unauthorized`. The async pre-pass then opens it. `::test_a_rotation_reaches_a_scope_whose_current_key_is_cached[sync]`
  and `::test_the_deployment_scope_refuses_a_tenant_key_on_the_sync_fill` pin the confirmed
  refusal. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-728 — A key check that sees a repoint leaves sync seals cold until the next warm

- **Touches:** D-719 and D-723.
- **Built:** no code change. Since D-719 a decrypt's key check that finds a repointed current key
  remembers it. With an async-only KMS that key has no active data key yet, so `encrypt_sync` for
  the scope raises `cipher_not_warm` until the next `warm`. This is kept on purpose. The
  alternative, leaving the sealing lookup on the old key, would seal under a key the keyring
  already knows is replaced. The field codec warms before every encode, so only a caller that
  seals without warming meets it. The port's `encrypt_sync`, `Keyring.encrypt_sync` and the
  encryption page now say that sync seals use the latest remembered lookup and need a new `warm`
  when it has no usable active key.
- **Evidence:** `test_keyring_scope.py::test_a_read_that_sees_a_repoint_leaves_sync_seals_cold_until_the_next_warm`
  (warm under k1, repoint, open a k2 value, sync seal raises, warm, sync seal uses k2). It pins
  the kept behaviour: a key check that does not remember the new key fails it. Raised by a review
  of the PR.
- **Class:** `spec-gap`: D-723's rule named only `warm` for the port.
- **Proposed row:** none; folds into D-723's §5.1 amendment.

## D-729 — Correction to D-719: a remembered current key opens until it expires

- **Touches:** D-719, whose "a key the directory names as neither is still refused" overstates
  the check. D-719 is not edited.
- **Built:** no code change. The check returns on a match with the scope's remembered current key
  before it reads the directory or the previous key. That lookup lasts as long as a cached data
  key: until its TTL runs out, or until `purge()` or `revoke()`, and with no TTL until one of
  those. In that window, a value under a key the directory has moved out of current without
  declaring it previous still opens. D-719's sentence holds only for a key the scope has not
  remembered. This predates the RFC, and D-719's extra read does not widen it, since that read
  runs only before a refusal. The encryption page now says so beside the deployment-scope rule.
- **Evidence:** the path is `_authorize_key_id_value`'s first return, on `_known_key_ref`. A
  scratch run confirmed it: remember k1, point the directory at k2 with no previous key, and a
  `decrypt` of a k1 value still opens; after `purge()` it raises `key_id_unauthorized`. Raised
  by a review of the PR.
- **Class:** `discovery`.
- **Proposed row:** none; §5.5's map TTL already bounds it.

## D-730 — Correction to D-724: the shared mark applies only to a scope with no entry

- **Touches:** D-724, whose "nothing older is ever kept" reads as a claim across scopes. D-724 is
  not edited.
- **Built:** no code change. `_remember_key_ref` compares a lookup's start with the shared mark
  only when its scope has no entry (`newest = self._forgotten if entry is None else
  entry.started`). A scope that still holds an entry compares against that entry alone. So with
  scope A holding an answer numbered 1 and another scope's answer numbered 3 evicted, A's lookup
  numbered 2 is remembered although the mark is 3. That is right for A: an entry is replaced by
  every later answer the scope remembers, so A's entry is its newest remembered answer, and no
  answer of A's newer than 1 was dropped. The claim holds per scope: a scope never keeps an answer
  older than its newest remembered or dropped one. The shared mark is a conservative bound for a
  scope with no entry, not an ordering across scopes.
- **Evidence:** the comparison in `_remember_key_ref`, and D-724's two tests, which each drop the
  scope's own entry. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-731 — Correction to D-729: the remembered key is a ceiling, not a guarantee

- **Touches:** D-729, whose "a value under a key the directory has moved out of current ... still
  opens" in that window reads as certain. D-729 is not edited.
- **Built:** no code change. The window D-729 names is an upper bound. The remembered key can go
  sooner: a later directory answer for the scope replaces it (a refusal's re-read, a fill or a
  `warm`), and the per-scope map's LRU bound evicts it when `enc_cache_max` scopes are held. After
  either, a value under the old key meets the directory's current answer and is refused. So a key
  the directory stops naming may keep opening until the TTL, `purge()` or `revoke()`, and no
  longer; the encryption page now says "may".
- **Evidence:** `_remember_key_ref` overwrites the scope's entry on each answer it keeps, and its
  eviction loop pops the oldest scope past `enc_cache_max`. Raised by a review of the PR.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## Close-out: `LOCKED` rows

- **Row 1, honored.** `tenant=None` is authorized against `directory.resolve(None)` and its
  previous key on the async, sync, stream and opener paths:
  `test_keyring_scope.py::test_the_deployment_scope_refuses_a_tenant_key_on_every_async_path`
  (no KMS call is made), `::test_the_deployment_scope_refuses_a_tenant_key_on_the_sync_fill` and
  `::test_the_deployment_scope_opens_the_default_key_and_its_previous_one`, each red with the
  check skipped for `None`. `decrypt_unscoped` is on the concrete `Keyring` only, counted, and
  called only from the Temporal codec, which the census enforces. A cipher without it is decoded
  through the port's `decrypt`
  (`test_payload_encryption.py::test_decode_falls_back_to_the_port_decrypt_for_a_cipher_without_an_unscoped_one`).

---
