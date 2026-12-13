# Unit 58 · RFC 0092 row 28 — the purge of expired sessions (#1065)

Branch `feat/session-purge`, PR #1065. Row 28's own change, which the row requires before or with
P1. Its constraint is met as written: rows are kept a stated retention past expiry, a retention of
zero or less is refused, and the detection horizon is documented. No `LOCKED` row was departed
from.

**Drift count: 0.** Six entries, D-480 to D-485: four `spec-gap` (one with a `discovery` about
its cost), one `discovery`, one `irreducible`.

## D-480 — Sessions are deleted a retention after expiry, every row alike

- **Touches:** row 28.
- **Built:** `authn_session_purge_lifecycle_step(retention=timedelta(days=30), ...)` deletes
  `authn_token_sessions` rows whose `expires_at` is at or before `utcnow() - retention`, through
  the document ports, on the challenge purge's loop. Every row waits the same retention: rotated,
  revoked, or a family head left to expire. A rotation writes a new row and marks the old one
  `rotated_at`/`replaced_by`; a replay finds the old row by `refresh_digest` and is reuse while
  that row exists, because the rotated check runs before the expiry check. Revoked and
  never-rotated rows gain nothing by going earlier: both answer an authentication error with or
  without the row, and deleting them first would need a second filter for no change in the bound.
- **Evidence:** `tests/support/session_purge_conformance.py::run_session_purge_scenario`, on the
  mock document store (`test_session_purge_step.py`), Postgres
  (`test_pg_token_lifecycle_refresh.py::test_the_session_purge_keeps_a_rotated_row_for_its_retention`)
  and Mongo (`test_mongo_session_purge.py`): after a tick, a rotated token whose row expired inside
  the retention is still `RefreshTokenReuseError` and its family's live session is revoked; past
  the retention the row is gone and the replay is a plain authentication error. Ignoring the
  retention and deleting nothing each fail on all three.
- **Class:** `spec-gap`: row 28 requires a retention and leaves which rows, and how, to the purge.
- **Proposed row:** `ASSUMED` — **The session purge deletes every session row a stated retention
  after its `expires_at`, whatever its state**, on the challenge purge's loop and batch shape.
  Awaiting the maintainer.

## D-481 — The retention defaults to 30 days, so a replay is caught for 37

- **Touches:** row 28 and §5.4.
- **Built:** `retention` defaults to 30 days and is configurable per step. A replayed rotated token
  is caught as reuse until its refresh lifetime plus the retention have passed since it was
  issued, 37 days with the default 7-day lifetime, plus up to one tick. After the tick that
  deletes its row it is refused as an invalid refresh token, and nothing is revoked. The authn page
  says so under "Purge expired sessions". The replay that matters is a legitimate client coming
  back with a token a thief already refreshed: it is what revokes the thief's family, which the
  thief can keep alive by refreshing. Thirty days covers a month away.
- **Evidence:** `test_session_purge_step.py::test_it_purges_sessions_past_their_retention_on_an_interval_and_stops`
  pins the default: rows 31 days past expiry are deleted, rows 29 days past it are kept.
- **Class:** `spec-gap` for the default; `discovery` for its cost. §5.4's "about 670 rows ... a few
  milliseconds a scan" for a client refreshing nonstop counts the 7-day lifetime alone. With the
  retention it is about 96 × 37 ≈ 3,550 rows, about 30 ms a scan by §5.4's own table. Still
  bounded, and `retention=` trades it down.
- **Proposed row:** `ASSUMED` — **The session purge keeps rows 30 days past expiry by default**,
  configurable per step. A rotated token's replay is caught for its refresh lifetime plus the
  retention, 37 days at the defaults. A store that scans then holds about 3,550 rows per client
  refreshing nonstop. Awaiting the maintainer.

## D-482 — A retention of zero or less is refused when the step is built

- **Touches:** row 28.
- **Built:** `authn_session_purge_lifecycle_step` raises `configuration` for a retention of zero or
  less, before any step exists. Any positive value is accepted: the horizon is documented, and a
  higher floor would be a second policy nobody asked for.
- **Evidence:** `test_it_refuses_a_retention_that_would_end_reuse_detection_at_expiry` (zero and
  negative). Removing the refusal fails it.
- **Class:** `spec-gap`.
- **Proposed row:** none; D-480's row covers it.

## D-483 — The session spec declares an `expires_at` index

- **Touches:** nothing in the table covers this.
- **Built:** `session_spec.required_indexes` gains `DocumentIndex(fields=("expires_at",))`, as
  `challenge_spec` has for its purge. A plain index is recommended, not required:
  `forze schema diff --specs` prints it for an existing table, and startup does not refuse one
  without it. The Postgres identity recipe carries the rendered line.
- **Evidence:** `test_document_schema_docs.py::test_the_identity_recipe_prints_the_render_of_its_tables`
  fails when the index is dropped; `test_pg_identity_docs_ddl.py` validates the recipe's DDL.
- **Class:** `spec-gap`: without it every Postgres tick sorts the whole sessions table.
- **Proposed row:** none.

## D-484 — One purge loop and one delete helper serve challenges and sessions

- **Touches:** nothing in the table covers this.
- **Built:** `_PurgeStartup` takes the spec, loop name, label and retention; the challenge step
  passes `challenge_spec` and a zero retention, so its behaviour and loop name are unchanged.
  `challenge_store.purge_expired_challenges`, never exported, became
  `adapters/_utils.purge_expired(qry, cmd, *, limit, before)`.
- **Evidence:** `test_challenge_purge_step.py` and the challenge scenario on the mock, Postgres and
  Mongo pass.
- **Class:** `irreducible`: two copies of the loop would drift.
- **Proposed row:** none.

## D-485 — The mock's stand-in token lifecycle is not purged

- **Touches:** row 28's "for every backend".
- **Built:** nothing. `MockTokenLifecyclePort` keeps its sessions in `MockState.identity`, not in
  `session_spec` documents, so the step never reaches them. The real `TokenLifecycleAdapter` over
  the mock document store is purged. Firestore has no leg, as the challenge purge has none; the
  purge uses the same `find_many` and `kill_many` calls.
- **Evidence:** read from `src/forze_mock/adapters/identity/authn.py`.
- **Class:** `discovery`: the stand-in is not a document backend.
- **Proposed row:** none. Whether the stand-in should mirror the purge is the maintainer's call.
