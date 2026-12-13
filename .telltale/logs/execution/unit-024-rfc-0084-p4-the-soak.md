# Unit 24 · RFC 0084 P4 — the soak

Branch `feat/load-soak` (PR #872), cut from `main` at `bad754b62` and rebased onto
`6706f8444` (#869). RFC 0084 P4 per §12: the soak, the `/metrics` parser, the one-process rule
(row 22) and drift (row 26), with the §6 Drift and Parsers tests, the §7 docs and the
changelog (§5.8, §5.9). The gates hold on `main`: RFC 0083
P1 (#846, the union scrape) and P2 (Unit 22, the collector recipe) shipped, the process gauges
of row 24 shipped (#854), and row 25's gauges landed as D-270 lists them. Not built: P3
(realtime subscribers), which another branch builds at the same time, and with it §5.8's
optional subscribers (D-280). Rows 1–21, 23 and 27–41 hold as written or do not apply to P4.
Row 22 holds, and D-274 settles the detection rule §10 left to RFC 0083's shape. Rows 24 and
25 hold, as D-270 records. Row 26 is refined by D-271, D-276 and D-277, row 28 by D-279. Unit
21's proposed rows are unanswered; this unit builds as if each is accepted as proposed.

**Drift count: 3.** Sixteen entries, D-270 to D-285: three `drift` (D-275, D-281, D-282),
twelve `spec-gap`, one `discovery`. The drifts depart from §5.2's CLI sketch and from §7's page
and changelog wording, not from a decision row. A review of the branch raised eight findings,
and PR #872's reviews eleven more, all fixed; the two tables at the end record each. The
first round amended D-272, D-275, D-276 and D-278 and added D-283 and D-284; the second
amended D-272 to D-276, D-278, D-279 and D-284 and added D-285, which a follow-up amended.

**Where each item lives.** The parser, the scrape, the per-series points, the one-process rule
and the fit in [`forze_load/soak.py`](../../src/forze_load/soak.py); the `Soak` profile and the
window loop in [`engine.py`](../../src/forze_load/engine.py) (`Soak`, `_soak` and
`_window_row`; the ramps' `_Run.step`, `_ramp`, `_closed` and `_open` are as on `main`);
`LoadPlan.metrics` in
[`plan.py`](../../src/forze_load/plan.py); window rows in `compare` and `summarize` in
[`report.py`](../../src/forze_load/report.py); `--soak-s` and `--window-s` in
[`forze_cli/load.py`](../../src/forze_cli/load.py). `forze_load` still imports only `forze`
core and `httpx`, and the parser is the standard library's `re`, `statistics` and `math`: no
dependency is added. The tests are
[`test_load_soak.py`](../../tests/unit/test_forze_load/test_load_soak.py), the wire-name pins
in `test_load_wire_names.py`, and a `TestSoak` class in `test_load_command.py`. Sixteen
sabotages each failed them: counters fitted raw, the capacity exemption removed, the
one-process rule removed, the last-quarter test removed, warm-up windows fitted, warm-up
windows gated by `compare`, label values left escaped, union points stamped at the scrape, a
re-read snapshot kept, `sparse` removed, only transport errors caught, a value's text left
in the error, the stop rule applied to warm-up windows, `server.attribution` left out of the
meta line, `--window-s` accepted without `--soak-s`, and the CLI's warning removed. The
second round adds twelve: `inconclusive` removed, rounded `t_s` fitted, a cut-short window
fitted, timestamps unchecked, any escape read, a value's token in the error, a gap for the
scrape between windows, run-file flags unchecked, the "not evaluated" line removed, the
interleaved warning reworded, and the previous round's engine run against the back-to-back
and arrival-schedule tests. The follow-up adds five: sends left running after the last
boundary, windows waiting for their scrapes, a stop that does not halt sends, and the
previous engine against the last-boundary and slow-scrape tests.

## D-270 — Row 24's and row 25's gauges, as `main` has them

- **Touches:** row 24 (`ASSUMED`), row 25 (`ASSUMED`), §3.6, §12 ("whichever missing gauges
  (row 25) have landed").
- **RFC said:** row 25's missing gauges are "connection pool checked-out and idle per
  backend, SSE/WS hub subscribers and dropped, mailbox depth, bulkhead in-use", each its own
  change; row 24's process gauges come from `/proc/self/statm` and `time.process_time`
  through a new `instrument_process`.
- **Found, on `main` at `bad754b62`:**
  - **Connection pools, exist.** `forze.connection_pool.in_use`, `.idle`, `.max` and
    `.waiting`, labelled `forze.client`, from `instrument_connection_pools`: Postgres (#853),
    Redis and MongoDB (#864). `max` is absent for a pool without a cap, and `waiting` where
    the driver does not expose it. A routed client's per-tenant pools are not exported; only
    the tenant pool cache is (`forze.tenancy.pool.size` / `.capacity`).
  - **Outbound HTTP, in flight only.** `forze.http.client.in_flight` from
    `instrument_http_clients` (#864); httpx's own pool is not exported, so there is no idle
    count for HTTP.
  - **Hub subscribers and drops, exist.** `forze.realtime.hub.subscribers` (an up-down
    counter, rendered as a gauge) and `forze.realtime.hub.dropped` (a counter), from
    `instrument_realtime_hub` (#856).
  - **Mailbox depth, does not exist.** The mailbox exports per-spec counters, `stored`,
    `replayed`, `trimmed`, `acked` and `overflowed` (#866 made them per spec), and the
    `forze.realtime.mailbox.replay_size` histogram, the unacked backlog read at each connect
    (#856). Nothing reports how many entries a mailbox holds.
  - **Bulkhead in use, exists.** `forze.resilience.bulkhead.in_use`, with
    `forze.resilience.bulkhead.limit` now exported for a fixed cap too (#855).
  - **Process gauges, exist, under OpenTelemetry's names.** `instrument_process` (#854)
    exports `process.cpu.time` (a counter labelled `cpu.mode`, from `os.times`) and
    `process.memory.usage` (resident memory from `/proc/self/statm`, Linux only), rendered
    `process_cpu_time_seconds_total` and `process_memory_usage_bytes`. They are not `forze_*`
    families.
- **Built:** the soak reads whatever the route serves; no gauge is special-cased beyond the
  capacity pairs (D-277). The process gauges are kept by name beside the `forze_*` families,
  pinned to core's constants; prometheus_client's own `process_*` collectors, which carry no
  instance label (RFC 0083 §3), are not. Mailbox growth is visible only through the counters'
  rates and is not watched as a depth.
- **Class:** `discovery`. What landed could only be read once the prerequisite changes had.
- **Proposed row (RFC 0084):** none.

## D-271 — What the soak fits: forze's series and the process gauges, not histograms

- **Touches:** §5.8 ("keeps `forze_*` families plus the process gauges of row 24"), row 26.
- **RFC said:** keep those families; difference a counter into a rate before the fit. Silent
  on histograms, summaries and the union route's own gauge.
- **Found:** a histogram's `_bucket`, `_count` and `_sum` are cumulative per bucket; fitting
  each bucket's rate is noise, and a mean needs two series. `_created` samples are
  timestamps. `forze_metrics_snapshot_age_seconds`, which RFC 0083's union adds per worker,
  is a `forze_*` gauge that saws between zero and the snapshot interval and describes the
  scrape, not the app.
- **Built:** histogram and summary families, `_created` samples and the age gauge are not
  kept; an untyped series is fitted as a gauge, as Prometheus reads it. Rows carry only the
  kept series. So `replay_size`, the nearest thing to a mailbox depth (D-270), is not fitted.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the soak fits the `forze_*` gauges and counters
  and `instrument_process`'s two series; histogram and summary families, `_created` samples
  and the union route's snapshot-age gauge are not fitted.

## D-272 — The scrape is `LoadPlan.metrics`, read without a credential, checked before sign-in

- **Touches:** §5.8 ("In each window the kit scrapes `/metrics`"), row 23 (`ASSUMED`), D-231,
  D-233.
- **RFC said:** the kit scrapes `/metrics` each window. Silent on where a plan names the
  route, whether the request carries a credential, and what a failed scrape does.
- **Built:**
  - `LoadPlan.metrics: str | None = "/metrics"`, a path on the target, refused unless a path
    (`load_plan_invalid`), and read through the credential client with no credential, as the
    OpenAPI document is (D-233). The target guard (D-231) keeps it on the plan's origin, so
    a route on another port, or a collector's endpoint (Unit 22), is not reachable;
  - the first scrape runs after operations resolve and before anyone signs in. A failure
    (any `httpx` error, a body that cannot be decoded included; a status other than 200; text
    the parser refuses) stops the run as `load_metrics_unavailable` (exit 2) before a file is
    written. It is also the counters' baseline;
  - the reason a scrape failed is `request failed (<error class>)`, `answered <status>`, or
    the parser's `line <n> is not Prometheus text: <what is wrong>`, and never repeats text
    from the body, a metric name included, so a token a misrouted answer carries reaches
    neither the file nor the CLI;
  - `metrics=None` runs a soak on client numbers only; ramps never read the field;
  - a scrape runs as each window ends, beside the next window (D-285), within `timeout_s`;
    one that fails is recorded as the row's `server: {"error": ...}`, and the soak goes on;
    the next scrape's counter rates span both windows.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a soak scrapes `LoadPlan.metrics`, a path on the
  target, without a credential: once before sign-in, where a route that cannot be read stops
  the run, and after every window, where a failed scrape is recorded and the soak goes on;
  `None` soaks on client numbers only.

## D-273 — The parser is strict per scrape, and a series key drops empty labels

- **Touches:** §5.8 ("A small stdlib parser covers the text format"), §6 ("The Prometheus
  text subset").
- **Found:** "the text format" leaves open what a malformed line does and what a series'
  identity is. The exporter writes `otel_scope_schema_url=""` and `otel_scope_version=""` on
  every series.
- **Built:** `parse_metrics` reads text format 0.0.4: `# HELP`, `# TYPE` and free comments,
  labels with the `\\`, `\"` and `\n` escapes and no other (an unknown escape refuses the
  scrape, since reading it as its character could merge two series), a trailing comma, `NaN`
  and `±Inf`, and an optional timestamp, which must be a signed 64-bit integer and is then
  ignored. A histogram's samples take their family's type by suffix. A malformed sample line
  refuses the whole scrape, as Prometheus refuses it; the error gives the line's number and
  what is wrong, never text from the line (R-15). The
  request asks for `text/plain`; OpenMetrics is not read. A series key is
  `name{label="value",…}` with labels sorted and those with an empty value dropped, which
  Prometheus reads as absent. Tested on the real exporter's output through a plain
  `PrometheusMetricReader` and through `worker_metrics_reader()`, and on prometheus_client's
  untyped families and `_created` samples.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** none.

## D-274 — The one-process rule is per series, across RFC 0083's two shapes

- **Touches:** row 22 (`LOCKED`), which holds; §5.8; §10 ("Settle row 22's detection rule
  when 0083 is decided").
- **RFC said:** the kit records the scraped `service.instance.id`; if consecutive scrapes
  name different instances, every gauge series is marked `interleaved` and no drift is
  computed. §10 left the rule open until RFC 0083's shape was known.
- **Found:** RFC 0083 shipped. A single-process route puts the instance only on
  `target_info`. The union route puts `service_instance_id` on every series and lists every
  worker's `target_info` in one scrape, so every union scrape names several instances while
  each series comes from one process. An app without `bootstrap_telemetry`'s resource may
  name none. A counter differenced across processes gives a rate that means nothing, as a
  gauge read across them does.
- **Built:** a series that carries its own `service_instance_id` comes from one process by
  construction and is fitted on its own; a restarted worker is a new series. A series
  without it belongs to whichever process answered, and is fitted only when every scrape,
  the baseline included, named exactly one and the same instance. Otherwise it is
  `interleaved` (several or different instances) or `unattributed` (none named) and is not
  fitted. Counters are marked like gauges. A single-process app that restarts mid-run is
  `interleaved` for the whole run: no fit spans the restart.
- **Class:** `spec-gap`. Row 22 holds: no drift is computed from scrapes of different
  processes, and `unattributed` keeps it closed where the scrape cannot say.
- **Proposed row (RFC 0084):** `ASSUMED` — the one-process rule is applied per series: a
  series labelled `service_instance_id` is fitted on its own; any other series is fitted only
  when every scrape named one and the same instance, and is `interleaved` or `unattributed`
  otherwise, counters included.

## D-275 — The soak's API and rows, and `--soak-s` beside P1's `--model`

- **Touches:** §5.2 (`forze load run module:plan --profile ramp|open|soak`), §5.8, §5.9 ("one
  row per step, window or phase"), row 26 ("after two warm-up windows"), D-221.
- **RFC said:** a fixed closed or open load runs for a duration, a row every `window_s`
  (default 60 s), drift after at least two warm-up windows. No profile shape or row fields.
- **Built:**
  - `Soak(duration_s, window_s=60.0, warm_windows=2, workers= | rate=, think_s, arrivals,
    stop_error_rate)`, exactly one of `workers` and `rate`, beside P1's `ClosedRamp` and
    `OpenRamp` (D-221). Windows run back to back (D-285);
  - each window writes a `kind: "window"` row: the step row's fields plus `window` (from 1),
    `warm`, `t_s` (seconds since the load started, at the window's end, rounded to the
    millisecond in the file; the fit reads the full value) and `server` (`instances` and
    `series`, counters as per-second rates). Warm-up windows are written and marked, not
    dropped;
  - `warm_windows` is at least 2, and a soak shorter than `warm_windows + 4` windows (one per
    quarter, `MIN_FIT_WINDOWS`) is refused when built; `duration_s` is rounded down to whole
    windows;
  - the summary carries `windows`, `stopped` and `drift`, and no knee;
  - the CLI adds `--soak-s SECONDS` and `--window-s` (default 60) to P1's `--model` and
    `--steps`, which must then name one value; there is no `--profile`. An option the chosen
    run does not read is a usage error (exit 2), not ignored: `--window-s` without
    `--soak-s`, and `--step-s` or `--warm-s` with it.
- **Class:** `drift`, from §5.2's CLI sketch, continuing P1's accepted departure (D-221).
- **Proposed row (RFC 0084):** `ASSUMED` — a soak is `Soak(duration_s, window_s, warm_windows
  ≥ 2, workers | rate)`, needs at least four windows past the warm-up, writes `window` rows
  with `warm`, `t_s` and `server`, and runs from the CLI as `--soak-s` with one `--steps`
  value; the CLI refuses a ramp's options beside `--soak-s`, and `--window-s` without it.

## D-276 — What the fit measures: the run's duration, quarters, and client latency

- **Touches:** row 26 (`ASSUMED`), §5.8 ("Client-side numbers and drift work everywhere").
- **RFC said:** flagged when the OLS slope times the run's duration exceeds 10 % of the
  first-quarter mean and the last quarter is above the first; the threshold does not depend
  on `window_s` or the time unit.
- **Found:** silent on what the duration is measured from, on a quarter of a count not
  divisible by four, on a zero or negative first quarter, and on which client numbers drift
  covers.
- **Built:** the duration is the last window's end, measured from the load's start, warm-up
  included; points are the windows past the warm-up, a quarter is `n // 4` of them, and the
  threshold is 10 % of the first quarter's absolute mean. From a first quarter of zero any
  rise passes it, so one late event (`[0, 0, 0, 0, 0, 0, 0, 1/60]`) would read as a leak:
  such a series is flagged only when every point of its last quarter is above zero, and is
  `sparse` otherwise, a status of its own so the reader sees it. A non-finite value and a
  counter that went down (a reset) give no point. Points whose times leave no slope (all
  at one time) are `inconclusive`, never an exception that would lose the summary (R-10).
  The client's p50, p95 and p99 are fitted by the same rule, on each window's end at full
  precision, from windows a stop did not cut short: one slow answer can dominate a partial
  window (R-16); that window's scrape still counts for the server's series. Goodput is
  recorded beside them, not fitted, since more goodput is no leak. Tested: the same flag at
  a `window_s` of 1 to 60 s over one duration, and in seconds and milliseconds.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the run's duration is the last window's end; a
  quarter is `n // 4` of the windows past the warm-up; the threshold is 10 % of the first
  quarter's absolute mean; from a first quarter of zero a series is flagged only when its
  whole last quarter is above zero, and is `sparse` otherwise; points that leave no slope
  are `inconclusive`; the client's p50, p95 and p99 are fitted by the same rule, on full
  precision window ends, leaving out a window a stop cut short.

## D-277 — Capacity pairs are a table, pinned to core's instruments

- **Touches:** §5.8 ("A gauge with a matching capacity gauge (`forze.cache.l1.size` against
  `.capacity`) is not flagged once it reaches capacity"), row 26.
- **Found:** "matching" has no rule the names follow: `size` against `capacity`, `in_use`
  against `max`, `in_use` against `limit`.
- **Built:** a `CAPACITY` table of the pairs `main` exports: the L1 cache's and the tenant
  pool cache's `size` against `capacity`, a connection pool's `in_use` and `idle` against
  `max`, a bulkhead's `in_use` against `limit`. The capacity must have identical labels. A
  gauge that would be flagged and reaches its capacity in any window past the warm-up is
  `at_capacity` instead. `test_load_wire_names.py` pins the table to core's constants. A
  pool with no cap exports no `max`, so its gauges keep the plain rule.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a gauge is exempt at capacity only against a
  listed pair at identical labels (cache and tenant pool `size`/`capacity`, connection pool
  `in_use` and `idle`/`max`, bulkhead `in_use`/`limit`), and is reported `at_capacity`.

## D-278 — A soak keeps the ramp's stop rule, window by window

- **Touches:** §5.8 (silent), §5.6's stop rule, rows 17 and 36.
- **Built:** a window past the warm-up whose 5xx, 504 and transport failures pass
  `stop_error_rate`, or that is misconfigured, ends the soak; `stopped` names the window, the
  load level and the reason. A warm-up window never stops it: a cold-start burst of 5xx is
  what a ramp's `warm_s` keeps out of its stop rule too. A window's row is read once its
  calls drain and its scrape answers, while the windows after it run (D-285), so the rule
  sees every call; a stop found then ends the window then running, which is written cut
  short, and halts the sends at once. A
  principal whose samples run out halts the soak as it halts a ramp (D-238). Drift is
  computed over the windows written, and the run exits 0.
- **Because:** a server that falls over mid-soak is the finding; hours of errors after it
  measure nothing more, and a misconfigured mix measures nothing from the start.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a soak stops at the first window past its warm-up
  that passes `stop_error_rate` or is misconfigured; `stopped` names the window, and drift
  covers the windows written.

## D-279 — `compare` matches windows by number and never gates on warm-up

- **Touches:** §5.9 ("matches rows by `kind` plus `workers` or `rate` or `window`"), row 28,
  D-248.
- **Built:** `read_run` reads `window` rows beside `step` rows; `compare` keys them by
  window number. A warm-up window in either run is printed with the warning
  `window=N: warm-up, not gated` and no threshold is applied, as a step cut short is not
  gated (D-248); a gate left with only such windows is refused as `load_compare_empty`.
  Drift summaries are not compared: §5.9 compares rows. A row's `warm` and `cut_short`, which
  `compare` branches on, must be booleans, or the file is refused as `load_run_file_invalid`:
  a string `"false"` is truthy and would drop a window from the gate (R-17). `summarize`
  prints the flagged series where a ramp prints its knee, and under them how many server
  series were fitted and the count left out per status, or that server drift was not
  evaluated (no metrics route, no series scraped, or none fittable); the client's line
  appears when one of its percentiles was not fitted (R-13).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — `compare` matches soak windows by number and never
  gates on a warm-up window.

## D-280 — No subscribers during a soak yet

- **Touches:** §5.8 ("A fixed closed or open load and optional subscribers run for a
  duration"), §12 (P3).
- **Built:** nothing. Subscribers are P3, built on another branch at the same time, so the
  soak takes none and adds no hook for them. Holding subscribers through a soak, and fitting
  `forze_realtime_hub_subscribers` against them, follows once P3 lands.
- **Class:** `spec-gap` (phasing).
- **Proposed row (RFC 0084):** none.

## D-281 — The docs page keeps its name

- **Touches:** §7 (`pages/docs/testing/load-and-soak.md`), D-223 ("P4 can rename the page
  when the soak lands").
- **Built:** the soak is a section of `pages/docs/testing/load-testing.md`, and the page's
  summary names it. The page is not renamed: P3 edits the same page at the same time, and
  `zensical.toml` and `reference/fastapi-routes.md` link it by name.
- **Class:** `drift`, from §7's page name, as D-223 already departed.

## D-282 — P4 amends the unreleased `forze_load` changelog entry

- **Touches:** §7 ("A `CHANGELOG.md` `Added` entry per phase"), D-246.
- **Built:** `Soak` is folded into the `forze_load` entry P1 added, which is still
  unreleased, as D-246 folded P2's. The entry stays within the house limit of 320
  characters by saying "resolve via OpenAPI" for P2's three names.
- **Class:** `drift`.

## D-283 — A union's points are stamped when the worker wrote its snapshot

- **Touches:** D-274, row 22 (`LOCKED`), which holds; row 26; RFC 0083 §5.3 (the union serves
  each worker's last snapshot while it is younger than `ttl`).
- **RFC said:** counters are differenced into per-second rates between windows. Silent on when
  a sample was taken.
- **Found (review R-1):** points were stamped when the scrape returned. RFC 0083's union
  serves each worker's snapshot up to its interval old, so a counter's rate moved by up to
  ±interval/Δt from window to window, and with `window_s` at or under the interval two
  scrapes read one snapshot: a rate of 0, then double. The reviewer's simulation of a steady
  100/s counter behind 10 s snapshots flagged 19 of 200 minimum-length soaks at 60 s windows
  and 46 of 200 at 15 s. A plain route adds its render time to the stamp too.
- **Built:** a point is stamped when its scrape was sent, before the route renders. A series
  labelled `service_instance_id` whose instance has a
  `forze_metrics_snapshot_age_seconds{service_instance_id=…}` sample in the same scrape (the
  union route's own gauge, `SNAPSHOT_AGE_GAUGE` rendered with a `_seconds` suffix, pinned in
  `test_load_wire_names.py`) is stamped at the write: the send time less that age. The
  route reads the age between the send and the answer, so the write lies within
  `[sent − age, answered − age]`. When that span overlaps the one the instance's previous
  new point came from (2 ms of slack, the age's resolution), the scrape read the same
  snapshot and the instance's series get no point; the row shows `null` for them. The rule
  is exact while a worker writes less often than two scrapes take. Re-run of a simulation
  with random phases, drains and latencies: 0 of 200 flagged at 60 s and at 15 s windows,
  against 1 and 95 of 200 stamped at the scrape.
- **Class:** `spec-gap`. RFC 0083 states the staleness; §5.8 did not carry it to the time axis.
- **Proposed row (RFC 0084):** `ASSUMED` — a soak's point is stamped when its scrape was sent;
  a series of a union worker is stamped at the worker's snapshot write (send time less its
  `forze_metrics_snapshot_age_seconds`), and a snapshot the previous point already read adds
  no point.

## D-284 — A first scrape that ties no series to a process warns at the start

- **Touches:** D-274, row 22 (`LOCKED`), which holds; row 36 (exit codes).
- **Found (review R-3):** a scrape that names no instance (no `service.instance.id` in the
  resource, or `target_info` disabled) and labels no series makes every server series
  `unattributed`, which the reader learned only from the summary, hours later.
- **Built:** the meta line carries `server.attribution`, read from the first scrape:
  `per_series` (every kept series names its instance), `instance` (the scrape names one),
  `interleaved` (several, with unlabelled series) or `none`. `run()` takes an `on_meta`
  callback, called once the meta line is written and before sign-in; `forze load run` uses
  it to print a warning: for `none` that no server series will be fitted, for
  `interleaved` that the unlabelled series may not be, while series labelled
  `service_instance_id` still are (R-9). It warns and does not refuse: client
  numbers and their drift still count, and the run exits 0. A pre-fork server without the
  union reads as `instance` at first, since one scrape reaches one worker; only a later
  scrape on another worker shows it.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the meta line records how the first scrape ties
  series to a process (`server.attribution`), and the CLI warns before load when none can be
  fitted; the soak runs.

## D-285 — Windows run back to back, the scrape beside the next one

- **Touches:** §5.8 ("A row is written every `window_s`"), §5.3 (open-model arrivals), row 26,
  D-275, D-278, D-283.
- **RFC said:** a steady load, a row every `window_s`. Silent on what happens between rows.
- **Found (PR #872 review, R-11 and R-12):** the soak ran its windows through the ramp's step
  loop. A step drains its calls, and the soak then scraped, before the next window opened:
  the load went on in between, counted in no window and unseen by the stop rule, and every
  scrape lengthened the run (six 60 s windows behind 8 s scrapes took at least 408 s). The
  open model also restarted its arrival schedule at each window with an immediate arrival,
  so `rate=0.001` with 60 s windows sent about one request a window, not one per 1,000 s.
- **Found (PR #872 follow-up, R-19):** the first version of this entry still let the
  load run past the last window while its drain and scrape finished, with nothing recording
  those calls, and a drain or scrape longer than `window_s` pushed every later boundary
  back.
- **Built:** the soak has its own loop. The load starts once. Windows close on a fixed
  schedule from the load's start, `started + n × window_s`, whatever the drains and
  scrapes take, and the next opens at the same instant, so every call counts in one window.
  A closed window's drain and its scrape start at its close and run side by side, beside
  the windows after it, each within `timeout_s`; a scrape slower than a window overlaps the
  next one, and is stamped when it is sent (D-283). A scrape is fetched without touching
  the series and recorded only when its row is written. Rows are written in window order,
  each once its own drain and scrape are done, and the stop rule is read on each as it is
  written. At the last boundary, or as soon as a row calls for a stop, the soak halts its
  sends: the closed model's workers start no new call and the arrival schedule ends, while
  the calls in flight drain into the window that sent them. A stop ends the window then
  running, which is written cut short. A soak lasts its windows plus the last drain and
  scrape. The open model keeps one arrival schedule for the whole soak. The ramps keep
  `main`'s step loop: their steps change rate, and their `warm_s` keeps the switch out of
  their numbers.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a soak's windows run back to back on a fixed
  schedule from the load's start, with one load and one arrival schedule throughout; each
  window's drain and scrape start at its close and run beside the windows after it, and
  rows and the stop rule follow in window order; nothing is sent after the last boundary or
  once a stop is known, and calls in flight drain into their window.

## Review findings — 2026-11-06

Review of `572ecc88b`. Every fix has a test that fails without it.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Risk | Points were stamped when a scrape returned, while a union serves snapshots up to an interval old, so a steady counter's rate jittered and a snapshot read twice gave 0 then double; simulated, 19/200 soaks flagged a steady counter at 60 s windows | Fixed (D-283): stamped at the send, a union worker's at its snapshot's write, and a re-read snapshot adds no point |
| R-2 | Risk | A first quarter of zero flagged one late event (`[0, …, 0, 1/60]`) | Fixed (D-276): `sparse` unless the whole last quarter is above zero |
| R-3 | Risk | A scrape naming no instance made every series `unattributed`, known only at the end | Fixed (D-284): `server.attribution` in the meta line, a CLI warning before load |
| R-4 | Bug | Only `httpx.TransportError` was caught: a `DecodingError` mid-run aborted the soak and lost its last row and the summary, and at the baseline the CLI exited 1 with a traceback | Fixed (D-272): every `httpx.HTTPError` is a failed scrape |
| R-5 | Bug | A value that is not a number put the body's token into `server.error` and the CLI's message | Fixed (D-272): `<metric> has a value that is not a number` |
| R-6 | Risk | The stop rule ended a soak on a cold-start burst in its warm-up, which a ramp's `warm_s` would not | Fixed (D-278): warm-up windows never stop a soak |
| R-7 | Docs | `t_s` was documented as the window's end though taken after the drain; the tenant pool pair named no `instrument_*`; the CLI ignored `--window-s` without `--soak-s` and `--step-s`/`--warm-s` with it | Fixed: `t_s` described as built (D-275), `instrument_tenant_pools` named, the options refused with exit 2 (D-275). The changelog entry has no room for `LoadPlan.metrics` or `--soak-s` under 320 characters and is unchanged |
| R-8 | Test | Two engine tests needed a call inside a 50 ms real window, so a scheduler stall could empty it | Fixed: the goodput test runs 0.2 s windows and asks for goodput in one fitted window; the stop test accepts whichever window past the warm-up first saw a call |

## Review findings — 2026-11-06 (PR #872)

CodeRabbit's and CodeAnt's reviews of `f79908a42`. Every fix has a test that fails without it.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-9 | Docs | The start warning for a scrape with labelled and unlabelled series said no server series would be fitted, though the labelled ones are | Fixed (D-284): "its unlabelled series may not be fitted"; tested per attribution value |
| R-10 | Bug | Client drift was fitted on the rounded `t_s`: with very short windows four answered windows could share one, `statistics.linear_regression` raised, and the run file kept no summary | Fixed (D-276): fitted on full precision window ends; points that leave no slope are `inconclusive` |
| R-11 | Bug | Windows were not continuous: while a window drained and its scrape ran, the load went on uncounted and out of the stop rule's sight, and every scrape lengthened the run | Fixed (D-285): windows back to back on a fixed schedule, the drain and the scrape beside the next window |
| R-12 | Bug | Each window restarted the open model's arrival schedule with an immediate arrival, so `rate=0.001` sent about one request per window | Fixed (D-285): one arrival schedule for the whole soak |
| R-13 | Risk | `drift: none flagged` printed when no server series had been fitted at all | Fixed (D-279): the counts per status, or "not evaluated" and why |
| R-14 | Bug | A sample's timestamp was dropped unread, so `forze_x 12 not-a-timestamp` passed | Fixed (D-273): a signed 64-bit integer, or the scrape is refused |
| R-15 | Security | Parser errors still repeated the line's metric name, so a name-shaped secret in a misrouted answer reached `server.error` | Fixed (D-272, D-273): the line's number and what is wrong, no text from it |
| R-16 | Risk | A window a stop cut short fed the client fit, where one slow answer could flag latency drift | Fixed (D-276): left out of the client fit; its scrape still counts |
| R-17 | Bug | `read_run` took any `warm`; a string `"false"` is truthy and skipped that window's `--fail-on` gate | Fixed (D-279): `warm` and `cut_short` must be booleans, or the file is refused |
| R-18 | Risk | An unknown label-value escape was read as its character, accepting malformed text and merging distinct series | Fixed (D-273): only `\\`, `\"` and `\n`; another refuses the scrape |
| R-19 | Bug | The soak waited for its last drain and scrape with the load still running and its calls unrecorded, and a drain or scrape longer than a window pushed later boundaries back | Fixed (D-285): boundaries fixed at `started + n × window_s`, each window's drain and scrape from its close, rows in window order, and no sends after the last boundary or a stop |

## Decision-row outcomes — 2026-11-06 (RFC 0084 P4)

The maintainer accepted D-271, D-272, D-274, D-275, D-276, D-277, D-278, D-279, D-283, D-284
and D-285 as proposed, now RFC 0084 §11 rows 67 to 77. Row 71, from D-276, amends row 26.
Row 69 applies row 22 per series: a series labelled with its own process is fitted even when
scrapes name several instances, and every unlabelled gauge is `interleaved`, as row 22 says; row
22 stays `LOCKED` as written, and §5.8 stands as designed. The drifts D-275 (with its row, as D-221
departed), D-281 and D-282 are accepted as departures; D-281 and D-282 get no row. D-270, D-273
and D-280 proposed no row; subscribers during a soak (D-280) are demand-gated. With P3 and P4
in, every scheduled phase of RFC 0084 has shipped, and the RFC is marked complete.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0084 | 67 | Accepted | `ASSUMED` | The soak fits `forze_*` gauges and counters and the process gauges, not histograms | D-271 |
| 0084 | 68 | Accepted | `ASSUMED` | A soak scrapes `LoadPlan.metrics` without a credential, before sign-in and after every window | D-272 |
| 0084 | 69 | Accepted, **applies row 22 per series** | `ASSUMED` | A series labelled with its process is fitted on its own; unlabelled gauges follow row 22 | D-274 |
| 0084 | 70 | Accepted | `ASSUMED` | `Soak(...)`, its `window` rows, and `--soak-s` on the CLI | D-275 |
| 0084 | 71 | Accepted, **amends row 26** | `ASSUMED` | The fit's duration, quarters, threshold, `sparse` and `inconclusive`, and client latency | D-276 |
| 0084 | 72 | Accepted | `ASSUMED` | Capacity pairs are a listed table; a gauge at capacity is `at_capacity` | D-277 |
| 0084 | 73 | Accepted | `ASSUMED` | A soak stops at the first window past its warm-up that passes the stop rule | D-278 |
| 0084 | 74 | Accepted | `ASSUMED` | `compare` matches soak windows by number and never gates on warm-up | D-279 |
| 0084 | 75 | Accepted | `ASSUMED` | A union worker's points are stamped at its snapshot write | D-283 |
| 0084 | 76 | Accepted | `ASSUMED` | The meta line records `server.attribution`; the CLI warns before load | D-284 |
| 0084 | 77 | Accepted | `ASSUMED` | Windows run back to back on a fixed schedule; nothing is sent after the last boundary | D-285 |

---
