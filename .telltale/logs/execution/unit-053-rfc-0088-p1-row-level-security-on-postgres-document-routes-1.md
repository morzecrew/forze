# Unit 53 · RFC 0088 P1 — row-level security on Postgres document routes (#1047)

Branch `feat/postgres-rls`, PR #1047. §5.1–§5.8 for Postgres documents. Rows 6, 9 and 14 were
`OPEN` and are settled here; row 13 is `LOCKED` and its wiring-report mark could not be built,
which was surfaced in the PR. The maintainer accepted D-448 to D-452 on 2026-12-03; they are
appended to RFC 0088 as rows 18 to 22. D-453 and D-454 came from review rounds and are proposals.

**Drift count: 0.** Seven entries, D-448 to D-454: three `discovery`, three `spec-gap`, and one
decision on an `OPEN` row with a measurement behind it, classed `discovery`.

## D-448 — A missing session value is `authentication`

- **Touches:** row 6 (`OPEN`).
- **Built:** a value that cannot be resolved refuses with `authentication`, code
  `postgres_session_value_missing`, before any statement. The caller fixes it by authenticating
  or binding a tenant; a wiring fault is caught at construction instead.
- **Evidence:** `test_a_missing_value_is_refused_before_any_statement` (integration) and
  `test_a_missing_value_is_refused_by_name` (unit).
- **Class:** `spec-gap`: the row deferred a choice the RFC could have made.
- **Action:** accepted by the maintainer, 2026-12-03; row 18.

## D-449 — The RLS check runs at a table's first use only, for now

- **Touches:** row 9 (`OPEN`) and §5.6's startup run.
- **Built:** the check runs at each table's first use. No startup run, which the Scope line, §1
  and §5.6 describe: the lifecycle has no list of a deps module's routes today. RFC 0091's startup checks give it one, and the startup run
  waits for that.
- **Evidence:** `test_each_table_a_statement_resolves_is_checked` (integration).
- **Class:** `discovery`: how the lifecycle could learn the routes was settled by finding that it
  cannot yet.
- **Action:** accepted by the maintainer, 2026-12-03; row 19.

## D-450 — The settings go as a separate statement

- **Touches:** row 14 (`OPEN`).
- **Built:** `set_config` runs as its own statement after `BEGIN`, not pipelined with the read.
  Measured over 5 rounds of 200 calls, the minimum of each round's median: an autocommit
  `SELECT 1` takes 82 µs bare and 270 µs with RLS; two statements in a transaction take 238 µs
  and 415 µs. Pipelining the settings with an autocommit read, as `fetch_all_scoped` already
  does, would recover most of that gap, and is a follow-up if an app's read latency needs it.
- **Evidence:** the measurement above, in the PR.
- **Class:** `discovery`: the row asked for the measurement to settle it.
- **Action:** accepted by the maintainer, 2026-12-03; row 20.

## D-451 — No route is marked "enforced by the database"

- **Touches:** row 13 (`LOCKED`), its "the wiring report marks it enforced by the database", the
  Scope line's "reported as enforced by the database", and §5.8.
- **Built:** no mark. No surface reports a route's tenancy today, so there is nothing to mark.
  An RLS route derives `tagged`, and the docs say that RLS is on, never that isolation is
  verified. Row 13's own decision, no new tier, stands.
- **Evidence:** a search for a per-route tenancy report found none.
- **Class:** `spec-gap`: the RFC assumed a report that does not exist.
- **Action:** halted on the `LOCKED` row and surfaced in the PR; accepted by the maintainer,
  2026-12-03; row 21.

## D-452 — An RLS route refuses any document cache

- **Touches:** nothing in the table covers this. It follows from row 2: no row is read without
  the settings.
- **Built:** a route with `rls=True` and any document cache is refused at wiring, code
  `postgres_rls_cache_refused`. Cache keys are row ids, not the tenant or the principal, so a
  cached row would be served to a caller no policy has checked. An earlier exemption for a cache
  scoped by tenant still leaked across principals and was removed.
- **Evidence:** `test_any_cache_is_refused` and `test_a_route_without_rls_keeps_its_cache`.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-03; row 22.

## D-453 — The check is "RLS active", on tables only, and kept per client

- **Touches:** row 10 (`ASSUMED`) and §5.6: the code `postgres_rls_not_enforced`, and the result
  "cached" for the process.
- **Built:**
  - The code is `postgres_rls_inactive`. The check proves the mechanism is on, not that the
    policies isolate anything, and the name says so.
  - A view is refused: RLS settings on a view do not say what its query reads.
  - A result is kept for the client that proved it, for as long as that client lives with its
    pool and stays open. A routed tenant's client rebuilt after a credential change, perhaps for
    another database, is checked again, and so is a client closed and initialized again.
- **Evidence:** `TestRlsActiveRules` and `TestRlsCheckResults` (unit),
  `test_a_reopened_client_is_checked_again` and `test_the_catalog_rules` (integration).
- **Class:** `discovery`: review found that a process-wide result outlives the database it
  proved.
- **Proposed row:** `ASSUMED` — **The check is "RLS active"** (`postgres_rls_inactive`), on
  tables only, and its result lasts as long as the client that proved it stays open in its pool.
  Overrides row 10's code and §5.6's caching. Awaiting the maintainer.

## D-454 — Setting names are compared without case

- **Touches:** row 4 (`ASSUMED`) and row 7.
- **Built:** Postgres folds a setting name's case, so names are recorded lowercased. Two names in
  a module that differ only in case are refused at wiring, and a carried value under another
  case is the same setting: a different value raises `postgres_session_settings_changed`.
- **Evidence:** `test_names_are_recorded_lowercased`,
  `test_two_names_that_differ_only_in_case_are_refused` (unit) and
  `test_a_name_in_another_case_is_the_same_setting` (integration).
- **Class:** `discovery`.
- **Proposed row:** `ASSUMED` — **Setting names are compared without case**, as Postgres does;
  two names differing only in case are refused at wiring. Narrows row 4. Awaiting the
  maintainer.

## Decision-row outcomes — 2026-12-03 (RFC 0088 P1, #1047)

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0088 | 18 | Accepted | `ASSUMED` | A missing session value is `authentication` | D-448 |
| 0088 | 19 | Accepted | `ASSUMED` | The RLS check runs at a table's first use only, for now | D-449 |
| 0088 | 20 | Accepted | `ASSUMED` | The settings go as a separate statement | D-450 |
| 0088 | 21 | Accepted | `ASSUMED` | No route is marked "enforced by the database" | D-451 |
| 0088 | 22 | Accepted | `ASSUMED` | An RLS route refuses any document cache | D-452 |

---
