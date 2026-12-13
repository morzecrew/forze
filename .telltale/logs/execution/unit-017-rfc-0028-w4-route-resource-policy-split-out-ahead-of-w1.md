# Unit 17 · RFC 0028 W4 — route resource policy, split out ahead of W1

Branch `feat/route-timeout-defaults`. RFC 0028 §6 and §6.1, for the engines that have
registered routes today: Postgres analytics and procedures, and ClickHouse, BigQuery and
DuckDB analytics. From §7 and §8: battery item 5 (the timeout fires on a real server, maps
to the shared taxonomy, the connection is reused) on Postgres analytics and procedures,
ClickHouse and DuckDB; item 7's non-positive-timeout refusal on every config; and P1's own
case, a read with no option bounded by its route and a per-call timeout above it clamped
down. Not built: W1–W3, `ProcedureCapabilities`, and battery items 1–4, 6, 8 and 9, which
belong to the adapters W1–W3 add. RFC 0015's vocabulary is reused as §6 says: a mandatory
positive timeout, on by default, with no `unlimited` spelling.

**Drift count: 1.** Ten entries, D-190 to D-199: one `drift` (D-190), seven `spec-gap`, two
`discovery`. Decisions 6 and 6a are built as written. Decision 8 (re-verify §2 at pickup)
is honoured for the timeout row only, by D-191, D-198 and D-199. Two reviews followed the
first commit. The first amended D-191 and D-193 and rewrote D-195 to D-197; the second
replaced three of those fixes with simpler ones and reverted the autocommit bound (D-196);
a third narrowed when a pipelined read closes its connection (D-195). Their findings close
the unit, including the designs that were superseded.

**Where each item lives.** The shared rule is `route_timeout` and `validate_route_timeout`
in [`adapter_common.py`](../../src/forze/application/integrations/analytics/adapter_common.py),
with `DEFAULT_ROUTE_TIMEOUT`. Each engine's `*QueryConfig` carries `timeout`, and its
adapter's `_run_timeout` (`_timeout` on Postgres) applies the rule. The Postgres bound is
built by `local_settings_statement` and `scoped_local_settings` in
[`session_settings.py`](../../src/forze_postgres/kernel/client/session_settings.py). Analytics
reads send it through `PostgresClient.fetch_all_scoped`; procedures through
`scoped_local_settings` in
[`procedure/adapter.py`](../../src/forze_postgres/adapters/procedure/adapter.py). The
ClickHouse check is `ClickHouseAnalyticsConfig.validate_against_client` against the port's
`query_timeout_limit`; the BigQuery deadline is in `BigQueryClient.run_query`. Tests:
`tests/unit/test_forze/application/integrations/analytics/test_adapter_common.py`, the
per-engine adapter unit tests (the shared battery is
`assert_every_read_is_bounded_by_the_route_timeout` in `tests/support/analytics_options.py`;
DuckDB's runs on the real in-process engine), `test_session_settings.py`,
`test_ch_deps.py` and `test_bigquery_client_unit.py`,
`tests/integration/test_forze_postgres/test_pg_route_timeouts.py` and
`tests/integration/test_forze_clickhouse/test_clickhouse_analytics_integration.py`.

## D-190 — W4 runs ahead of W1, as its own phase

- **Touches:** RFC 0028 §8 P1 and §6. Decision 6a covers what W4 does, not when.
- **RFC said:** P1 is "W1 ClickHouse + capabilities + W4 policy including §6.1 read-route
  defaults", ClickHouse first because "Gold-on-ClickHouse is the likeliest first consumer".
- **Found:** no consumer project uses ClickHouse or BigQuery. The one analytics consumer,
  erp-backend, registers seven Postgres analytics reads with no bound, and its deployment
  sets no server `statement_timeout`. That is §6.1's hazard in a running service, on an
  engine P1 does not name.
- **Because:** the consumer P1 was ordered for did not appear, and the gap §6.1 describes is
  open on Postgres today. W4 needs nothing from W1 except the capability matrix, and no
  engine in scope here fails to enforce a timeout (D-196).
- **Class:** `drift`. §8 covered the order, and it was built otherwise.
- **Consequence:** W4 ships for every engine with a registered read or procedure route.
  `ProcedureCapabilities` is not built: it is W1's, and nothing in this unit would report
  `enforces_statement_timeout=False`. §6's bullet giving BigQuery procedure routes
  `maximum_bytes_billed` waits for W2, since no BigQuery procedure config exists. RFC 0028's
  Status line records W1–W3 as parked with the trigger "a ClickHouse or BigQuery consumer";
  RFC 0029 and RFC 0030 are marked parked on their own Status lines.
- **Proposed row (RFC 0028):** `ASSUMED` — W4, including §6.1, ships ahead of W1 as its own
  phase, for every engine with a registered read or procedure route. W1–W3 wait for a
  ClickHouse or BigQuery consumer.

## D-191 — The warehouse clients bounded reads already, and cut routes longer than their own timeout

- **Touches:** RFC 0028 §6.1 and decision 6a.
- **RFC said:** `AnalyticsRunOptions["timeout"]` "is per-call and defaults to `None`", "so
  the shipped default for a registered analytics read is *unbounded*".
- **Found:** true of Postgres and DuckDB, not of the two warehouses. The ClickHouse client
  sends `ClickHouseConfig.timeout` (60 s by default) as `max_execution_time` on every query
  that names no timeout (`__timeout_sec` in
  [`client.py`](../../src/forze_clickhouse/kernel/client/client.py)). The BigQuery client bounds
  its HTTP calls and its job polling by `BigQueryConfig.timeout`, also 60 s. On every engine,
  though, a per-call timeout replaced the default instead of being capped by it, so a caller
  could raise it without limit. Postgres sent nothing when the option was absent, and the
  DuckDB client set no deadline for `timeout=None`. Found in review: the clients also cut a
  longer timeout short. ClickHouse's HTTP read timeout is fixed per client at
  `ClickHouseConfig.timeout` (clickhouse_connect has no per-request one), so a 10-minute
  route on a 60 s client failed at the socket, "Timeout on reading data from socket", before
  the server's `max_execution_time` fired. BigQuery's polling stopped after
  `max_poll_attempts` (240 polls of 250 ms) whatever the timeout, and counted polls, not
  time, though each poll is an RPC.
- **Because:** the RFC read the adapters and the configs, not the clients beneath them.
- **Class:** `spec-gap`. Reading the client shows it.
- **Consequence:** on ClickHouse and BigQuery a query's timeout now comes from its config,
  so a client `timeout` other than 60 s no longer governs queries; ingest still uses the
  client's. A ClickHouse query may not allow longer than its client's
  `ClickHouseConfig.timeout`: the deps module refuses such a route at wiring
  (`clickhouse_read_timeout_too_short`, naming the route, both values and the fix). A plain
  client is configured only at startup, so for it the check also runs when the route first
  resolves; a routed client is checked against the config its tenant clients are built
  from. The transport waits the client's timeout plus 5 s, so the server's
  `TIMEOUT_EXCEEDED` arrives before the socket gives up; a real-server test runs a 3 s route
  on a 3 s client and gets the server's error. BigQuery waits against one wall-time
  deadline across the query call, the polling and the results, and `max_poll_attempts` is
  removed.
- **Proposed row (RFC 0028):** `ASSUMED` — on ClickHouse and BigQuery a query's own timeout
  replaces the client's for that query. A ClickHouse route may not exceed its client's
  timeout, refused at wiring; a BigQuery wait is a wall-time deadline. Ingest keeps the
  client's timeout.

## D-192 — The timeout lives on each query config, under the name `timeout`

- **Touches:** RFC 0028 §6.1 and decision 6a.
- **RFC said:** "a route-level default timeout on each engine's query config".
- **Found:** an analytics route is an `AnalyticsSpec` with several named queries, and the
  "query config" is the per-query type (`PostgresQueryConfig`, `ClickHouseQueryConfig`, …).
  "Route-level" and "query config" name different objects. §6.1 says the fix "mirrors what
  BigQuery's read config already does for cost", and `maximum_bytes_billed` sits on
  `BigQueryQueryConfig`, per query.
- **Because:** a dashboard route often has one heavy query among light ones. A per-query
  bound lets the heavy one say ten minutes without loosening its siblings, and that is the
  registered statement a reviewer reads.
- **Class:** `spec-gap`. The RFC wrote at an altitude where the two readings coincide.
- **Consequence:** each `*QueryConfig` gains `timeout: timedelta`, named after the option
  key it caps. There is no route-wide default above it: a second knob would add a precedence
  rule and no bound. `PostgresProcedureConfig` keeps its existing name, `statement_timeout`.
- **Proposed row (RFC 0028):** `ASSUMED` — a registered analytics query's timeout is a
  `timeout` field on that query's config; a per-call option is clamped to it.

## D-193 — The default is 60 seconds for every registered read and in-transaction procedure

- **Touches:** RFC 0028 §6.1 ("the value is chosen generously") and §3's sketch
  (`max_execution_time: timedelta = timedelta(seconds=60)` for ClickHouse procedures).
- **Found:** 60 s is what the ClickHouse and BigQuery clients already applied (D-191), so no
  warehouse deployment on default settings is newly bounded. It is twelve times the 5 s the
  dynamic-read plane ships for runtime-authored statements, and the value §3 sketched for
  procedures. erp-backend's seven reads are bulk replay inputs run by workers; their
  durations could not be measured from here. No consumer registers a procedure route.
- **Because:** one number across planes is easier to review than four. A longer default
  would bound little that 60 s does not: a statement that needs more should say so in its
  config.
- **Class:** `spec-gap`. The RFC left the value open.
- **Consequence:** Postgres and DuckDB reads, and Postgres procedures that run in a
  transaction, that ran longer than 60 s now fail as `infrastructure` until their config
  sets a longer timeout. An autocommit procedure keeps no route bound (D-196). The changelog
  marks it a behaviour change, and the procedure entry `(**Breaking**)`, since `None` is now
  refused on a route in a transaction (D-197). On DuckDB the client starts the deadline before a read waits for a free
  executor slot, so on a saturated client a read now fails with `duckdb_query_timeout`
  "waiting for a slot" instead of queueing without end. That is kept: a production bound
  should cover queueing. The DuckDB page and the changelog say so.
- **Proposed row (RFC 0028):** `ASSUMED` — a registered read query, or a procedure route that
  runs in a transaction, that sets no timeout is bounded at 60 s.

## D-194 — On Postgres a route's timeout only lowers the bound in force

- **Touches:** RFC 0028 §6.1 ("the per-call option clamps *down*, never up"). The RFC says
  nothing about bounds set outside the route.
- **Found:** two `statement_timeout` bounds can already be in force when an analytics query
  or a procedure runs. `PostgresConfig.statement_timeout` is set on every pool connection.
  The invocation-deadline backstop (`push_invocation_deadline`, on by default) is set on the
  root transaction, tighten-only against the pool's (`_statement_timeout_ms` in
  [`txmanager.py`](../../src/forze_postgres/adapters/txmanager.py)). A plain
  `SET LOCAL statement_timeout = <route>`, which is what the per-call path issued, raises
  whichever of them is lower. With a default on every read it would do so on every read.
- **Because:** the RFC's rule (a caller cannot lift a ceiling) applies equally to the
  operator's ceiling and the deadline's, and the route is the caller there.
- **Class:** `spec-gap`. The client's own doctrine was readable before any code.
- **Consequence:** the bound is one statement,
  `set_config('statement_timeout', LEAST(<route>, current or none), true)`, where a current
  `0` counts as no bound. Two integration cases pin it: a caller's `SET LOCAL
  statement_timeout = 300` and a pool cap of 300 ms each stop a read whose route allows 60 s.
  A per-call timeout no longer raises a tighter caller bound either; before this unit it
  did.
- **Proposed row (RFC 0028):** `ASSUMED` — on Postgres a route's timeout only lowers the
  `statement_timeout` already in force, whether the pool or an invocation deadline set it.

## D-195 — What the bound costs a Postgres read, measured, and how it was cut

- **Touches:** RFC 0028 §6.1 ("the fix is small and additive").
- **Found:** `SET LOCAL` needs a transaction. A read used to run bare unless it had a
  per-call timeout or a `query_schema`. With the bound on every read, the first commit of
  this unit sent four exchanges at the root (`BEGIN`, the bound, the query, `COMMIT`) where
  one had been. Inside a caller transaction it sent six (`SAVEPOINT`, capture, the bound, the
  query, restore, `RELEASE`), seven with a `query_schema`; an in-transaction procedure paid
  the same capture and restore. Measured against the test container (median of 600 reads):
  a root read went from 185 µs to 414 µs, one in a caller transaction from 360 µs to 842 µs.
- **Because:** Postgres has no per-statement timeout. A session-level `SET` on a pinned
  connection is the only other form, and it outlives a cancelled statement on a pooled
  connection.
- **Class:** `spec-gap`.
- **Consequence:** two cuts, the server-side bound kept. At the root,
  `PostgresClient.fetch_all_scoped` sends the bound and the query in one psycopg pipeline on
  an autocommit connection: statements before the pipeline's one Sync share an implicit
  transaction, so the transaction-local bound applies to the query and ends with it. That is
  one round trip. In a transaction, one statement captures the caller's values and sets the
  new ones (a materialized CTE read before the projection that sets), so a read or a
  procedure there costs five exchanges whatever it sets. Measured locally the pipeline barely
  pays (about 440 µs against about 510 µs for the four exchanges): pipeline mode's fixed cost
  is close to the round trips it saves on a local socket. Through a proxy adding 1 ms per
  round trip it does: a root read took 5.1 ms bare, 6.6 ms bounded in the pipeline and
  12.9 ms bounded in four exchanges; a read in a caller transaction 13.2 ms bare and 23.3 ms
  bounded. The machine was shared, so read these as ratios. Without libpq pipeline support
  the client falls back to the four exchanges. psycopg drains a connection only while it is
  `ACTIVE`, so a cancel inside the pipeline can leave pipeline state behind: the client
  closes that connection rather than return it to the pool. A server error, a
  `statement_timeout` among them, is synced and rolled back by the pipeline's exit; the
  connection goes back to the pool when it came out of pipeline mode idle, and is
  closed otherwise, so an ordinary failed read costs no reconnect. Integration tests force
  the fallback, check that a SQL error and a fired `statement_timeout` leave the same
  connection in the pool, and that a cancel replaces it.
- **Proposed row (RFC 0028):** `ASSUMED` — a bounded Postgres read at the root costs one
  round trip (a pipeline), and in a transaction five exchanges. Pipelining the savepoint
  case too waits until a consumer measures what those exchanges cost it.

## D-196 — An autocommit procedure keeps no route timeout

- **Touches:** RFC 0028 §6, first bullet: "a mandatory positive timeout … on every engine
  that can enforce one; engines that cannot … say so in the capability".
- **Found:** `PostgresProcedureConfig(in_transaction=False)` exists for statements that
  cannot run in a transaction (`REFRESH MATERIALIZED VIEW CONCURRENTLY`) or that control
  their own transactions, and the config refuses a `statement_timeout` there
  (`procedures_autocommit_timeout`): `SET LOCAL` needs a transaction. A bound from the client
  side was built twice and withdrawn twice (see the review findings): an `asyncio.timeout`
  whose psycopg cancel drains without a bound, then a second, pinned connection with a
  bounded drain that closes the connection on a failed cancel.
- **Because:** a client-side bound on this path needs a second connection, and that changes
  what the statement is. It no longer sees or joins the caller's transaction, it can block
  on the caller's own locks, and it doubles pool use, all to stop a statement whose author
  chose to manage its transaction. A server-side bound for such a route belongs to the
  role's or the database's `statement_timeout`, which needs no connection of its own.
- **Class:** `spec-gap`. The RFC asked for a timeout "on every engine that can enforce one"
  without separating the paths of one engine.
- **Consequence:** the autocommit path is main's again. The 60 s default applies to routes
  that run in a transaction; an autocommit route defaults to no `statement_timeout` and
  refuses one. The procedures page says to bound it with `ALTER ROLE … SET
  statement_timeout` or the database's setting.
- **Proposed row (RFC 0028):** `ASSUMED` — an autocommit procedure route carries no route
  timeout; the role's or the database's `statement_timeout` bounds it, and a client-side
  bound waits for a later phase that can bound it without a second connection.

## D-197 — Refusals, codes, and what each engine can hold

- **Touches:** RFC 0028 §7 item 7 ("non-positive timeout fails") and RFC 0015 §3.2.
- **Found:** a configured timeout was not checked anywhere, and a procedure's could be
  `None`. The ClickHouse and BigQuery clients send whole seconds, `max(1, int(seconds))`:
  a fraction is cut down, which tightens, but anything under 1 s becomes 1 s, which loosens.
  The Postgres adapter rounded a per-call timeout the same way before this unit. Found in
  review: Postgres holds `statement_timeout` as an `int` of milliseconds, so a timeout above
  `INT_MAX` ms (about 24.8 days) passed validation and then failed every read at
  `set_config`.
- **Class:** `spec-gap`.
- **Consequence:** a timeout the engine cannot enforce as written is refused, never rounded.
  It must be a whole number of the engine's unit: milliseconds on Postgres, up to `INT_MAX`
  ms; seconds on ClickHouse and BigQuery; any positive value on DuckDB. A configured one
  fails at construction (`analytics_timeout_invalid` on the four query configs,
  `procedures_timeout_invalid` on the procedure config, both `configuration`); a per-call
  one is refused as `validation` `analytics_option_invalid`, the analytics twin of
  `dynamic_read_option_invalid`. `timeout_seconds` in
  `forze.application.integrations.analytics` is replaced by `route_timeout`; nothing outside
  the Postgres adapter used it. In `forze_postgres.kernel.client`, `scoped_local_settings`
  replaces `restore_local_settings_on_exit`, which only these two adapters used.
- **Proposed row (RFC 0028):** `ASSUMED` — a timeout that is not a whole number of the
  engine's unit, or is beyond what it can hold, fails at wiring with the plane's
  `*_timeout_invalid` code, or as a `validation` refusal per call. Nothing is rounded.

## D-198 — BigQuery's timeout bounds the client's wait, not the job

- **Touches:** RFC 0028 §2 (BigQuery: "⚠️ job-level timeout, not statement-level") and §6.1.
- **Found:** the route's timeout reaches the client's existing per-call path, which bounds
  the `jobs.query` HTTP call and the polling after it. When polling runs out the client
  raises `internal` ("BigQuery job polling timed out.") and does not cancel the job, which
  keeps running and billing. The request builder takes a `timeout_ms` (how long `jobs.query`
  waits) that the client never passes.
- **Because:** stopping the job server-side means `jobs.cancel` on expiry or a job timeout
  in the request, neither verifiable here: no BigQuery consumer, and no test server that
  models job time.
- **Class:** `discovery`.
- **Consequence:** the BigQuery config docstring and integration page say the bound is the
  client's wait and point at `maximum_bytes_billed` for cost. BigQuery has no real-server
  timeout test in this unit; the unit battery proves the value reaches the client.
- **Proposed row (RFC 0028):** `OPEN` — W2 decides whether a BigQuery route timeout cancels
  the job and maps to `infrastructure`; until then it bounds only the client's wait.

## D-199 — A timeout is `infrastructure` on every engine but BigQuery, under different codes

- **Touches:** RFC 0028 §7 item 5 ("maps to the shared taxonomy").
- **Found:** on a real server, Postgres maps SQLSTATE `57014` to `infrastructure` with no
  code, and ClickHouse's `TIMEOUT_EXCEEDED` (code 159) arrives as `infrastructure`
  `core.infrastructure`, "An error occurred during ClickHouse operation
  clickhouse.run_query". DuckDB raises `infrastructure` `duckdb_query_timeout`. BigQuery's
  polling timeout is `internal` (D-198). The kind agrees on three engines; nothing lets a
  caller tell a timeout from another infrastructure failure on two of them.
- **Class:** `discovery`.
- **Consequence:** no mapping changed. The tests pin the kind, and on ClickHouse the server
  error in the cause chain.
- **Proposed row (RFC 0028):** `OPEN` — whether a route timeout gets one code on every
  engine, decided with W1's battery item 5.

## Review findings — 2026-11-03

Review of the unit's first commit, before it was published.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Bug | ClickHouse's HTTP read timeout is fixed per client at `ClickHouseConfig.timeout`, so a longer route was cut at the socket before `max_execution_time` | Fixed (D-191): the deps module makes the transport wait the longest route plus 5 s, or refuses a client already running shorter; a 6 s route on a 2 s client is tested on a real server |
| R-2 | Bug | Found while fixing R-1: BigQuery's `max_poll_attempts` stopped polling at about 60 s whatever the route allowed | Fixed (D-191): the deps module raises the poll budget; tested |
| R-3 | Bug | The autocommit cancel's drain had no bound and kept the pooled connection; a drain error replaced the timeout's mapping | Fixed (D-196): bounded by `CANCEL_GRACE`, the connection closed when the cancel does not land or the drain fails, the mapping kept; the failed-cancel path is tested with a stub |
| R-4 | Cost | A root read went from 1 to 4 exchanges, and from 1 to 6 inside a caller transaction | Measured and cut (D-195): one round trip at the root, five exchanges in a transaction |
| R-5 | Bug | A Postgres timeout above `INT_MAX` ms passed validation and failed every read | Fixed (D-197): refused at construction; tested |
| R-6 | Bug | ClickHouse and BigQuery rounded a sub-second timeout up to 1 s, loosening the ceiling | Fixed (D-197): refused at construction and per call; tested |
| R-7 | Docs | The changelog left out the removal of `timeout_seconds` and that the route timeout replaces the warehouse clients' | Fixed: two entries added, the Postgres bound split into its own |
| R-8 | Docs | DuckDB now bounds the wait for an executor slot, undocumented | Kept and documented (D-193): the DuckDB page, the config docstring and the changelog |
| R-9 | Docs | The autocommit clock included the pool checkout without saying so | Fixed (D-196): the checkout now happens before the clock starts, and the error's docstring says the pool's acquire timeout bounds it |

## Review findings — 2026-11-03 (second round)

Review of the fix commit. It found 14 risks, most in machinery that commit added, so the
fixes simplify rather than patch. Superseded designs are kept here, since the entries above
now describe only what stands.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-10 | Design | The autocommit bound, first an `asyncio.timeout` (whose psycopg cancel drains without a bound, R-3), then a pinned second connection with a bounded drain that closes on a failed cancel, changed what an autocommit statement is: it no longer saw or joined the caller's transaction, could wait on the caller's locks and doubled pool use | Superseded (D-196): reverted to main; an autocommit route refuses `statement_timeout`, and the role's or database's setting bounds it |
| R-11 | Bug | `cover_query_timeout` (R-1) mutated a client at wiring: it raced the client's own startup and silently missed tenant clients a routed client had already built | Superseded (D-191): no mutation. A route longer than its client's `ClickHouseConfig.timeout` is refused at wiring, or when it first resolves if the client is configured at startup; a routed client is checked against its tenant clients' config |
| R-12 | Bug | Raising `max_poll_attempts` (R-2) still counted polls, though each poll is an RPC of unknown length | Superseded (D-191): one wall-time deadline over the query call, polling and results; `max_poll_attempts` is removed; tested with a slow fake RPC |
| R-13 | Bug | ClickHouse and BigQuery truncated a fractional timeout, and refused only values under 1 s | Fixed (D-197): any timeout that is not whole seconds is refused, in config and per call |
| R-14 | Risk | An error or a cancel inside the Postgres pipeline could return a connection with pipeline state to the pool | Fixed (D-195): the connection is closed; tests force the fallback, an error and a cancel |
| R-15 | Docs | The changelog did not say the Postgres bound is server-side, nor list every removed or newly required public symbol | Fixed: entries for `timeout_seconds`, `restore_local_settings_on_exit`, `max_poll_attempts`, `PostgresClientPort.fetch_all_scoped` and `ClickHouseClientPort.query_timeout_limit`; `tighten_local_statement_timeout` and `cover_query_timeout`, never released, are named in the commit footer |

## Review findings — 2026-11-03 (third round)

| # | Severity | Finding | Status |
|---|---|---|---|
| R-16 | Cost | R-14's fix closed the connection on every failure in the pipeline, so an ordinary SQL error or a fired `statement_timeout` forced the next read to reconnect | Fixed (D-195): only a cancel, or a connection not left idle and out of pipeline mode, is closed; tests pin both |

## Decision-row outcomes — 2026-11-04 (RFC 0028)

The maintainer accepted D-190 to D-197 as proposed, now RFC 0028 §9 rows 9 to 16, each
`assumed` in that table's State column. D-190 is `drift` from §8's phase order, accepted as a
departure from it: §8 stands as written, and row 9 overrides it. D-198 and D-199 stay `OPEN`
by decision, since W1 and W2 are parked: W2 decides whether a BigQuery route timeout cancels
the job, and W1's battery item 5 whether a route timeout gets one code on every engine. The
RFC tracks neither question, so neither gets a row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0028 | 9 | Accepted, **as a departure** | `ASSUMED` | W4, including §6.1, ships ahead of W1 as its own phase; W1–W3 wait for a ClickHouse or BigQuery consumer | D-190 (drift) |
| 0028 | 10 | Accepted | `ASSUMED` | On ClickHouse and BigQuery a query's own timeout replaces the client's; a ClickHouse route may not exceed its client's timeout, and a BigQuery wait is a wall-time deadline | D-191 |
| 0028 | 11 | Accepted | `ASSUMED` | A registered analytics query's timeout is a `timeout` field on its config; a per-call option is clamped to it | D-192 |
| 0028 | 12 | Accepted | `ASSUMED` | A registered read, or a procedure route in a transaction, that sets no timeout is bounded at 60 s | D-193 |
| 0028 | 13 | Accepted | `ASSUMED` | On Postgres a route's timeout only lowers the `statement_timeout` already in force | D-194 |
| 0028 | 14 | Accepted | `ASSUMED` | A bounded Postgres read costs one round trip at the root and five exchanges in a transaction | D-195 |
| 0028 | 15 | Accepted | `ASSUMED` | An autocommit procedure route carries no route timeout; the role's or the database's `statement_timeout` bounds it | D-196 |
| 0028 | 16 | Accepted | `ASSUMED` | A timeout that is not a whole number of the engine's unit, or beyond what it can hold, is refused; nothing is rounded | D-197 |

---
