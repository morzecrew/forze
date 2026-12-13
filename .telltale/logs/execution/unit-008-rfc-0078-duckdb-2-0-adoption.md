# Unit 8 · RFC 0078 — DuckDB 2.0 adoption

Branch `feat/duckdb-2`, on `main` after P1 (#685) and P2 (#690). Scope: make `duckdb==2.0.0` (released 2026-10-21) the locked engine, carry
D-053's list, and keep DuckDB 1.5 supported. Same stack as Units 5 to 7. Two builds:
`duckdb==2.0.0` with iceberg `4c0c0874c4`, the lock's, and `duckdb==1.5.6` with iceberg
`890b78a9c`, run as an overlay (`uv run --with duckdb==1.5.6`).

**Working assumptions.** The author has not answered Units 5 to 7. Every `ASSUMED` row there is
taken as the design. D-055 was `OPEN`; this unit answers it under the maintainer's standing
instruction, "the most reasonable choice for a production framework" (D-062, D-063). D-054's cap
(`<2`) went to `main` as #679. This unit sets that `pyproject.toml` line to `>=1.5.6,<3`, and
rewords #679's changelog entry, which no release has shipped, to the fix as it now stands. D-042's early
return stays, and D-028 stays `OPEN` for 1.5 (D-068).

**Drift count: 0.** Sixteen entries, D-061 to D-076: ten `discovery`, six `spec-gap`. Product
code changes in four places: the plain client's result fetch (D-061), the routed session
profile and its attestation (D-062, D-063, D-065, D-075), the dynamic-read classification
(D-066, D-072, D-076), and the taxonomy (D-067). D-072 to D-076 came out of a review of the
branch before it was published, each probed on both builds against the stack. D-072 was a
defect: D-066's check walked table references only, and a table function went round it. Units
5 to 7 are not edited here. D-054's cap is superseded by D-061.

**Where each item lives.**

- The plain client: `DuckDbClient.run_query` and `_ignore_arrow_copy_warning`; pinned by
  `test_run_query_does_not_warn_about_the_arrow_copy`.
- The session profile: `_allowlist`, `_session_statements`, `_expected_settings`, `_setting`
  and `_attest` in `routed_client.py`, and the new `RoutedDuckDbClient.ca_cert_file`. Battery 8
  (`TestHttpEgress`) and 14 (`TestAttestation`) pin it on the stack. The unit suite pins the
  statements (`test_the_session_allow_lists_the_prefix_the_catalog_the_idp_and_the_ca_bundle`).
- HTTPS, which the stack does not serve: the P0 module's
  `test_on_2_https_needs_the_ca_bundle_on_the_allowlist`, against a local TLS server with a
  throwaway CA.
- The classification: `_refuse_indirect_reads` in `client.py`, which refuses unattached
  catalogs (D-066), table functions and paths (D-072) and `PRAGMA` (D-076). The unit suite,
  batteries 4, 5 and 8, and the P0 pin `test_an_unknown_first_part_is_a_nested_namespace_on_2`.
- What the engine's allowlist does not do: the P0 pins `test_the_allowlist_resolves_no_dot_segments`
  and `test_a_redirect_is_followed_past_the_allowlist` (D-073, D-074).
- Version-specific facts: the P0 module and the battery branch on the major. The P0 version
  pin admits exactly the two probed builds (`_PROBED`).
- 1.5 in CI: `just test-duckdb-1x`, run by `ci.yml`'s duckdb shard after `just test` (D-070).

**The battery on the adopted profile.** Every item, run against the stack on both builds.

| Item | 2.0.0 | 1.5.6 |
|---|---|---|
| 1 fixture self-test | pass | pass |
| 3 disjoint tenants | pass | pass |
| 4 cross-tenant by name | refused, including `zzz.gold.orders`, `lake.zzz.gold.orders` (D-066), `query(…)` and `query_table(…)` (D-072). Stubbed: A's own rows (D-058, D-072) | refused. Stubbed: `BinderException` |
| 5 cross-tenant by path | refused by classification (D-072). Stubbed: refused by the allowlist, no request logged | the same |
| 6 classification | pass | pass |
| 7 local filesystem | refused by the allowlist ("file system operations are disabled by configuration"); the process control refuses with the session's layer gone | the same |
| 8 HTTP egress | every URL refused by classification (D-072). Stubbed: `https://example.com` and the catalog's and IdP's siblings refused; the catalog tree answers 401 (D-064) | the same |
| 9 lock | pass, with the doubled quotes of D-060 | pass |
| 10 read-only | pass. Without `READ_ONLY`, a CTAS is refused by the catalog (403) before it stages (D-067) | pass. A CTAS is refused by the allowlist where it stages |
| 12 shell | pass | pass |
| 13 pool | pass | pass |
| 14 attestation | every step removed once is refused; an allowlist entry removed fails setup (the catalog or IdP is refused); the catalog's origin allow-listed fails by effect (D-075) | the same, except an allowlist entry removed builds and fails attestation |
| 16 taxonomy | pass | pass |
| 11b, 11c | 6 passed in 1014.8 s (`just lake-slow`), and in 1020.4 s after the review's changes. The kept-secret leg reads (D-056), and the held-open leg logs no status (D-067) | 6 passed in 1019.1 s through the overlay, after the review's changes (D-070) |
| 17 | deferred (D-059) | deferred |

**Counts.** The DuckDB unit and integration suites, `lake_slow` excluded: 389 passed on 2.0.0
(`just test`) and 389 on 1.5.6 (`just test-duckdb-1x`), in about 80 s each with the stacks; 270
of them are the unit suite. Before the review's changes it was 361 on each. On a 1.5.0 overlay the routed battery passed 75 of 79
(D-061).

**Confirmed, so no entry.**

- The vended-secret drop runs on 2.0 and finds nothing, under `lock_configuration` too (D-056).
  P0's three D-025 pins now pin each build.
- `http_timeout` reads back in whole seconds, and `lock_configuration` refuses every `SET` of
  the profile on the parent connection and on cursors, on both builds.
- `ca_cert_file` set to a CA a client trusts works on both builds; 1.5.6 reads it outside
  DuckDB's filesystem, so neither the allowlist nor `LocalFileSystem` matters there.
- A path entry matches exactly, on both builds: the token endpoint with `/x`, `?q` or `#f`
  added is refused, and so is a file beside the CA bundle or the bundle's path with `x` added.
  A directory entry is a directory: `tenant-ab` and `catalogx` are refused, and an entry
  written without its slash reads back with one, so its siblings are refused too.
- `READ_ONLY` refuses `CREATE SCHEMA lake.…` on both builds before any request. `CREATE TABLE`
  looks the table up in the catalog first.

## D-061 — The plain client fetches with `to_arrow_table`, which exists from 1.5.0 and is all 2.0 keeps

- **Touches:** D-054 and its row, which this entry supersedes ("Switching to `to_arrow_table`
  belongs to the adoption change"; "Whether `to_arrow_table` exists at the 1.1.0 floor was not
  checked"), `DuckDbClient.run_query`, and the extra's range.
- **RFC said:** nothing. D-054 capped the extra below 2, until the adoption change.
- **Found:**
  - A cursor's `to_arrow_table` is absent on 1.2.0, 1.3.0, 1.4.0 and 1.4.4, and present from
    1.5.0. On 1.5.6, `fetch_arrow_table` raises a `DeprecationWarning` naming it. On 2.0.0 it is
    the only Arrow fetch left on a cursor. Rows and types match on both builds (integer,
    string, decimal, `NULL`, an empty result).
  - On 2.0.0 every Arrow fetch from an executed cursor warns: "Arrow output on a DB-API result
    makes an extra copy of the rows, use con.sql(query).to_arrow_table() instead". The
    relation path it names exists from 1.2.0 and does not warn, but binds a `SELECT` twice.
    Against a local HTTP server, `sql(q).to_arrow_table()` made three requests where
    `execute(q)` made two, on both builds. On a lake that is a second `LoadTable` per statement.
  - 1.1.0 has no CPython 3.13 wheel, and its sdist fails to build. The floor never installed on
    this project's Python.
  - The routed battery on 1.5.0 (extensions installed by hand, D-071) passes 75 of 79. All
    confinement items pass. Four outcomes differ from 1.5.6: a catalog 401 maps to
    `infrastructure`, a describe-only read times out instead of being refused, a CTAS reaches
    the catalog first, and a persistent-secrets fault fails attestation instead of setup.
- **Because:** 1.5 added `to_arrow_table` to the cursor, and 2.0 removed the rest.
- **Class:** `discovery`.
- **Consequence:** one call on both majors. The 2.0 warning is filtered for the client module
  only, by `initialize`. A filter set at import does not survive pytest, which restores the
  filters after collection, and an application suite run with `filterwarnings = error` would
  then fail every query on 2.0. The extra becomes `duckdb>=1.5.6,<3`: the plain client needs
  1.5.0, and 1.5.6 is the one 1.x build the routed client is verified on, so every admitted
  1.x build is a verified one. Users on 1.1 to 1.5.5 must upgrade, which the changelog marks.
  D-054 is superseded: its cap below 2 was the stopgap until this change.
- **Proposed row (RFC 0078):** `ASSUMED` — the extra is `duckdb>=1.5.6,<3`, and both clients run
  on both majors with one code path. This supersedes D-054's row.

## D-062 — D-055 answered: one allowlist of the prefix, the catalog tree and the token endpoint, and no filesystem disabled

- **Touches:** D-055 (`OPEN`), D-027's proposed row, §3.4 steps 5 and 8, §3.5's rows "No local-disk
  read/write" and "No arbitrary HTTP egress", and batteries 7, 8 and 14.
- **RFC said:** §3.4 step 5 sets `disabled_filesystems='LocalFileSystem,HTTPFileSystem'`. D-027
  adds an allowlist of the prefix with external access off. D-055 leaves two options open.
- **Found:** D-055's first option, narrowed. `allowed_directories` names the prefix and the
  catalog's base URI as a directory, `allowed_paths` names the token endpoint as one exact
  path, and external access goes off before `CREATE SECRET`. D-055 probed whole origins; this
  is the narrowest set that builds. It builds, attests and reads on both builds. Under it, on
  both builds, these are all `PermissionException` "Cannot access file … file system
  operations are disabled by configuration": local reads and writes (`/etc/passwd`,
  `/proc/self/environ`, `COPY TO`, a local `ATTACH`, a `glob`, `INSTALL`), any other URL, and
  B's prefix, before any request. With `HTTPFileSystem` also disabled, 2.0 refuses the catalog
  (D-055). With `LocalFileSystem` disabled, 2.0 cannot make an HTTPS request (D-063).
- **Because:** on 2.0 the allowlist is the one check that admits the extension's own requests
  and refuses a statement's. The disabled filesystems refuse both.
- **Class:** `discovery`.
- **Consequence:** one layer inside the engine, for local and HTTP alike, where 1.5 had two for
  local paths. The outer controls, the process filesystem and the egress policy, stay primary
  (§3.5). Battery 7's second leg still proves the process control. 1.5.6 runs the same profile,
  so the battery tests the production profile on both builds. Step 8 attests the refusals by
  effect, a local path and an unlisted URL, as D-055's row asked.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.4 step 5 is the allowlist above, set before
  `CREATE SECRET`, and `disabled_filesystems` is not set. §3.5's two "promise" rows name the
  allowlist. This overrides §3.4 step 5 and D-027's row, which stay as written.

## D-063 — On 2.0 every HTTPS request reads the CA bundle through the allowlist, so `LocalFileSystem` stays on and the bundle is configured

- **Touches:** D-062, §3.4's connect options and step 5, §3.1 (the deployment contract), and the
  stack, which serves plain HTTP only.
- **RFC said:** nothing about TLS.
- **Found:**
  - With external access off and `https://example.com/` allow-listed, 2.0.0 refuses the read:
    "Cannot read a CA certificate bundle: file system access is restricted by configuration.
    Add one of /etc/ssl/certs/ca-certificates.crt, … to allowed_paths, point ca_cert_file at an
    allowed file, or disable server certificate verification". With the bundle in
    `allowed_paths` it reads. With `LocalFileSystem` disabled as well, it is refused again. 1.5.6
    reads in all four cases.
  - Once `ca_cert_file` is set, 2.0 hands the file to curl for every request, plain HTTP too.
    An empty file fails the token request: "Failed to set curl option 40309".
  - A by-path read inside the prefix with no vended secret behind it heads for the public AWS
    endpoint (D-040). On 2.0 under the allowlist it now stops at the bundle, before any request.
  - DuckDB reports a symlink in `allowed_paths` as its target.
- **Because:** 2.0's `httpfs` reads the bundle through DuckDB's filesystem, which honours
  `enable_external_access` and the disabled filesystems.
- **Class:** `discovery`.
- **Consequence:** `RoutedDuckDbClient` gains `ca_cert_file`, resolved to its real path at
  construction. When it is set, the session sets `ca_cert_file` and allow-lists the path, and
  step 8 reads it back. Without it, a 2.0 session with an HTTPS endpoint fails setup with
  DuckDB's own message, so this fails closed. A statement can read the bundle, which holds
  public certificates only. `allowed_paths` also admits a write to it: classification refuses
  `COPY`, and the deployment's read-only filesystem is the outer control.
- **Proposed row (RFC 0078):** `ASSUMED` — the deployment contract (§3.1) names the CA bundle as
  the routed client's `ca_cert_file` whenever the catalog, the IdP or the store is HTTPS.

## D-064 — What the allowlist opens over HTTP: the catalog's tree and the token endpoint, with no token

- **Touches:** §3.5's "No arbitrary HTTP egress" row, battery 8, and D-055's consequence ("A
  statement can then open `http://` URLs on those two origins").
- **RFC said:** `HTTPFileSystem` disabled refuses every `http(s)://` read.
- **Found:** under the profile, on both builds, `read_text('<catalog uri>/v1/config')` goes out
  and Lakekeeper answers 401. A GET on the token endpoint gets 405. The catalog origin's
  `/health` and the IdP's `/certs` are refused by the allowlist. The requests carry no bearer
  token: the catalog secret is an `iceberg` secret, not an HTTP one.
- **Because:** a directory entry matches by prefix, a path entry exactly.
- **Class:** `discovery`.
- **Consequence:** a statement can send unauthenticated GETs to two endpoints the deployment
  already trusts, which is less than D-055 expected. The catalog's tree is shared by every
  tenant. Since D-072 a dynamic read cannot name a URL at all, so only analytics SQL, which is
  code, can do this. Sending data out by URL needs control of the catalog or the IdP. Battery 8
  pins both halves, with classification stubbed. `LakeTenantCatalog` now refuses a `uri`
  or `oauth2_server_uri` that is not an http(s) URL, since each widens the allowlist.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.5's HTTP row reads "egress policy; inside the
  engine, the allowlist bounds HTTP to the catalog's tree and the token endpoint".

## D-065 — Step 8 reads each setting with `current_setting()`, one query each

- **Touches:** §3.4 step 8, D-035, and D-060's attestation item.
- **RFC said:** step 8 reads `duckdb_settings()`.
- **Found:** 2.0's `duckdb_settings()` leaves out the `s3_*` options and `extension_directory`
  (D-060). `current_setting()` reads them on both builds, as typed values. But on a fresh
  cursor, `current_setting()` of an extension option the session never set raises: "Setting
  with name "s3_access_key_id" is not in the catalog, but it exists in the httpfs extension".
  On the parent connection it returns `NULL`. Battery 14's fault that skips the `s3_*` clear
  showed it: the error escaped step 8 and reached the caller as the statement's
  `dynamic_read_statement_invalid`. Lists read back sorted.
- **Because:** an extension option is not in a new connection's catalog until it is set.
- **Class:** `discovery`.
- **Consequence:** step 8 reads one setting per query, and one it cannot read counts as a
  problem. It now runs inside the setup guard, so any other error there is
  `duckdb_session_setup_failed`, never a statement's code. That adds about twenty queries per
  instance build. Battery 14 pins every step's removal on both builds.
- **Proposed row (RFC 0078):** `ASSUMED` — step 8 reads each setting with `current_setting()` on a
  fresh cursor, and treats one it cannot read as unattested.

## D-066 — Classification refuses a table named through a catalog that is not attached, or nested past three parts

- **Touches:** D-058 and its row, §4.2, battery 4, and decision 12.
- **RFC said:** a name that does not resolve fails at the catalog. D-058 proposed asserting
  "never B's rows" and forbidding nested namespaces in the deployment contract.
- **Found:** D-058 re-confirmed on 2.0.0. `zzz.gold.orders`, `wh_tenant_b.gold.orders` and
  `lake.zzz.gold.orders` all return tenant A's rows. `json_serialize_sql` parses without
  binding and gives each table reference's catalog, schema and table on both builds. On 2.0 it
  also gives the full dotted path (`qualified_name.path`), the levels the extension drops. 1.5.6
  cannot parse a four-part name ("NameListToString NOT IMPLEMENTED"). `get_table_names` is no
  use: it binds table functions, and an `iceberg_scan` in it raised the allowlist's refusal, so
  it does I/O.
- **Because:** D-058 left the safer option open, and refusing is it.
- **Class:** `spec-gap`.
- **Consequence:** after the `SELECT` check, the client serializes the classified statement. It
  refuses any table whose catalog is not attached (compared case-insensitively) or whose path
  has more than three parts, with `dynamic_read_statement_invalid`. That is one parse-only
  query per dynamic read, with no I/O. Both builds give the same answer, so battery 4 keeps
  asserting a refusal. D-058's "never B's rows" becomes the stubbed leg's assertion on 2.0.
  Analytics reads are not checked, since their SQL is code. A view's body is resolved by the
  engine, not by this check. As built here the check walked table references only, and a table
  function taking a name went round it: D-072 closes that.
- **Proposed row (RFC 0078):** `ASSUMED` — this overrides D-058's row: classification refuses such
  names. The deployment rule against nested namespaces stays, as a second line.

## D-067 — D-060's deltas, carried; on 2.0 a CTAS reaches the catalog first, and a failed request logs no status

- **Touches:** §4.5, D-029, D-038, §4.2, batteries 5, 9 and 10, and D-060's row.
- **RFC said:** the 1.5.6 behaviour, as D-060 lists it.
- **Found:**
  - With `READ_ONLY` taken away and classification stubbed, a CTAS on 2.0 is refused by the
    catalog (403, `NamespaceActionForbidden`) before it writes anything. On 1.5.6 it stages a
    local file first, and the allowlist refuses that.
  - DuckDB 2's HTTP log records a failed GET with `'response': NULL`, where 1.5.6 records its
    status. Battery 11b's held-open leg reads the store request's status from that log. On 2.0
    it reads empty, while the error still names HTTP 400.
- **Because:** 2.0's iceberg build creates the table in the catalog first, and 2.0's logger
  writes no response for a request that failed.
- **Class:** `discovery`.
- **Consequence:** the rest of D-060 is carried as proposed, with one change.
  - The taxonomy maps `Unauthorized_401` and `Forbidden_403` inside an `HTTPException` to
    `dynamic_read_permission_denied`. Both CTAS refusals map there.
  - On 2.0, `PRAGMA` is refused as `PRAGMA` and `PIVOT` as `MULTI`. The tests pin each build.
  - Battery 9 matches the lock refusal with either quoting, and tries
    `SET allowed_directories=['/']` instead of `SET disabled_filesystems=''`, which no longer
    guards anything. Battery 5 turns logging on before the lock, through the sequence seam.
  - The change: P0's ambient-key pin checks the key on 1.5 only. On 2.0 it rests on the read
    succeeding against a store that refuses unsigned reads (battery 1). Reading the store's
    request log, as D-060 proposed, was not built.
  - Battery 11b's held-open leg asserts one store request on both builds, with its status
    `BadRequest_400` on 1.5 and empty on 2.0.
- **Proposed row (RFC 0078):** `ASSUMED` — D-060's row stands, except that P0's ambient-key pin on
  2.0 infers the signature from the read rather than from the store's log.

## D-068 — On adoption: the drop stays and finds nothing, and a hung request lasts `http_timeout` × (1 + `http_retries`) on 2.0

- **Touches:** D-056, D-057, D-028 (`OPEN`), D-042 (`OPEN`), and the docs' "about 120 s".
- **RFC said:** a blocking HTTP read is bounded by `http_timeout`.
- **Found:** P0's D-025 pins, re-pinned per build. On 2.0 no `__internal_ic_` secret exists after
  a statement, while one runs, or after a rollback. The routed client's drop runs and finds
  nothing, under the lock too. D-057 was not re-measured: Unit 7's 2 s probe stands.
  `http_retries` defaults to 3 on both builds, and the routed client does not set it.
- **Because:** 2.0 ends the secret with its statement and honours `http_timeout`.
- **Class:** `spec-gap`.
- **Consequence:** the drop stays as a belt, at one `duckdb_secrets()` query per read. D-042's
  early return stays, since an interrupt still does not cut a request short. The docs and
  docstrings state the hung-request bound per build.
- **Proposed row (RFC 0078):** `ASSUMED` — D-028 resolves to option (b) on 2.0, with the bound
  `http_timeout` × (1 + `http_retries`). On 1.5 it stays `OPEN`, worked under option (a).

## D-069 — The lock moves to 2.0.0 with a newer uv, and one unrelated wheel drops with it

- **Touches:** `uv.lock`.
- **RFC said:** nothing.
- **Found:** the local uv 0.10.10 rewrites the lock as revision 3, and so does uv 0.11.6. uv
  0.13.6 keeps revision 5. `uv lock --upgrade-package duckdb` under 0.13.6 moves `duckdb` from
  1.5.6 to 2.0.0 (abi3 wheels) and updates its specifier. It also drops one wheel line,
  zensical 0.0.71's armv7l. 0.11.6 drops the same line, so it comes from the index, not the
  tool. PyPI confirms it: `https://pypi.org/pypi/zensical/0.0.71/json` lists nine files and no
  armv7l wheel (a first query timed out; the second answered). uv 0.10.10 then accepts the
  lock: `uv lock --check` passes and `uv sync` leaves it alone.
- **Because:** revision 5 postdates uv 0.11, and the index no longer lists that wheel.
- **Class:** `discovery`.
- **Consequence:** the lock's diff is `duckdb`, its specifier and that one wheel line. CI's
  `setup-uv` installs a current uv. A relock with a uv older than 0.12 would downgrade the
  format.
- **Proposed row (RFC 0078):** `ASSUMED` — the lock pins the newest admitted DuckDB, 2.0.0, and
  1.5.6 runs as an overlay (D-070).

## D-070 — 1.5 stays tested: the duckdb shard runs the DuckDB suites again on 1.5.6

- **Touches:** CI and D-061.
- **RFC said:** nothing. The fact tags say every probe re-runs on a bump.
- **Built:** `just test-duckdb-1x`, which runs the unit and integration DuckDB suites under
  `uv run --with duckdb==1.5.6` with `just test`'s markers. It first asserts the overlay really
  gives a 1.5 build, so a resolver change cannot run the suites on the lock's 2.0 unnoticed.
  `ci.yml`'s duckdb shard runs it after `just test`. `lake_slow` ran once on 1.5.6 through the
  overlay: 6 passed in 1019.1 s. The scheduled `lake-expiry` workflow covers the lock's 2.0 only.
- **Because:** the range admits 1.5.6, and the lock no longer exercises it.
- **Class:** `spec-gap`.
- **Consequence:** the duckdb shard runs about twice as long, with no coverage upload from the
  second run. A 1.5.x release after 1.5.6 is admitted but untested until the overlay pin and
  `_PROBED` move together.
- **Proposed row (RFC 0078):** `ASSUMED` — 1.5 support is CI-tested at 1.5.6 only.

## D-071 — The image needs `avro` too: `iceberg` loads it, and fails without it

- **Touches:** §3.4's connect options and step 1 ("pre-installed; INSTALL never runs at
  runtime"), the docs' `extension_directory` line, and the stack's extension install.
- **RFC said:** the image holds `httpfs` and `iceberg`.
- **Found:** from an extension directory holding only `httpfs` and `iceberg`, with autoinstall
  off, `LOAD iceberg` fails on both builds: "The iceberg extension requires the avro extension".
  On 1.5.0, `INSTALL iceberg` does not fetch `avro`, so the stack's session setup failed there.
  Battery 14's extension-directory test copies the whole installed directory, `avro` included,
  so it never saw this.
- **Because:** the iceberg build loads `avro` at its own initialization.
- **Class:** `spec-gap`.
- **Consequence:** the stack installs `avro` with the other two, and the docs and the
  `extension_directory` docstring name all three. An image built from the old docs fails setup
  on the first tenant (`duckdb_session_setup_failed`), so it fails closed.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.4 step 1's pre-installed set is `httpfs`, `iceberg`
  and `avro`.

## D-072 — A table function or a path went round D-066's check; classification now allows three table functions and no path

- **Touches:** D-066, D-058, §4.2 ("Classification is a belt"), decision 9, and batteries 4, 5
  and 8.
- **RFC said:** §4.2 classifies by statement type, and notes that a `SELECT` can still reach a
  side-effecting table function. D-066 added a check over table references.
- **Found:** the check walked `BASE_TABLE` nodes only. On 2.0.0, through the shipped session,
  `SELECT … FROM query('FROM zzz.gold.orders')`, `query_table('zzz.gold.orders')` and
  `query_table('wh_tenant_b.gold.orders')` all return tenant A's rows. That is D-058 again,
  through a table function. 1.5.6 refuses them at bind. `json_serialize_sql` shows every table
  function as a `TABLE_FUNCTION` node with its name, on both builds. It shows a quoted path in
  `FROM` (`FROM 's3://…'`, which DuckDB reads as a file) as a `BASE_TABLE` with no catalog.
  `read_parquet`, `iceberg_scan`, `read_text`, `glob` and `duckdb_secrets()` passed the check
  too, leaving only the allowlist and classification by type in their way.
- **Because:** D-066 checked what a statement names as a table, not what else can open one.
- **Class:** `spec-gap`.
- **Consequence:** classification refuses, with `dynamic_read_statement_invalid`, any table
  function but `range`, `generate_series` and `unnest`, and any table name that looks like a
  path or a URL (it holds `/`, `:` or `.`). That covers nested positions too: subqueries, CTEs,
  joins and `LATERAL`. A dynamic read can then open nothing but tables of an attached catalog,
  by name. Batteries 5 and 8 assert the refusal, then stub classification to keep proving the
  allowlist underneath. Widening the list is a code change, and a reviewed one.
- **Proposed row (RFC 0078):** `ASSUMED` — §4.2's classification also refuses every table
  function outside `{range, generate_series, unnest}` and every path-like table name. This
  extends D-066's row.

## D-073 — The engine's allowlist resolves no dot-segments

- **Touches:** D-062, §3.5's path and HTTP rows, battery 5, and the attestation (D-075).
- **RFC said:** nothing about path normalization.
- **Found:** probed on both builds through the shipped session, with logging on:
  - `<catalog>/../management/v1/info`, `%2e%2e` and `%2E%2E` pass the allowlist as inside the
    catalog's tree. The request goes out, and Lakekeeper answers 401. `<catalog>//../management`
    goes out too (404). `<origin>//catalog/…` is refused.
  - `s3://lake/tenant-a/../tenant-b/<file>` passes as inside A's prefix, with `read_parquet`
    and `iceberg_scan` alike. With no secret matching it, it goes unsigned to the public AWS
    endpoint, which refuses it (403) or times out. `%2e%2e` is sent double-encoded, as a
    literal key.
  - `s3://lake/tenant-a/<A's table>/../../tenant-b/<file>` matches A's vended secret on 1.5.6
    (in a raw session that keeps it) and is signed with it. The store refuses it (403). Used
    directly, A's vended credential gets 403 on that key and on B's own.
- **Because:** the allowlist compares spellings, and neither DuckDB nor its HTTP clients
  resolve `..` before the check.
- **Class:** `discovery`.
- **Consequence:** inside the engine, the allowlist is not a bound against a crafted path.
  Nothing crosses tenants: the store refuses, because the vended credential is scoped to the
  table. For dynamic reads, D-072 means no statement can pass a path at all. Analytics SQL is
  code. Step 8 cannot probe a `..` path, because it would go out. The P0 pin
  `test_the_allowlist_resolves_no_dot_segments` shows a bump that starts resolving them.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.5 states that the in-engine allowlist matches
  spellings, and that confinement by path rests on the store and the vended credential's scope.

## D-074 — A redirect from an allow-listed origin is followed without being checked again

- **Touches:** D-062, D-064, and §3.5's HTTP row.
- **RFC said:** nothing about redirects.
- **Found:** with a stub on an allow-listed path answering 302, both builds follow it: to an
  off-list host, and to a path outside the allowed directory on the same host. Each target got
  `HEAD` and `GET`, and the read returned its rows. No setting governs redirects: nothing in
  `duckdb_settings()` matches `%redirect%` or `%follow%`, on either build.
- **Because:** `httpfs` follows redirects in its HTTP client, below the allowlist check.
- **Class:** `discovery`.
- **Consequence:** there is no session setting to turn redirects off, so none is attested. A
  dynamic read cannot name a URL (D-072). The engine's own requests go to the catalog, the IdP
  and the store, and follow their redirects: those servers and the egress policy are the
  controls. The P0 pin `test_a_redirect_is_followed_past_the_allowlist` shows a bump that
  starts re-checking them.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.5's HTTP row adds that the engine follows a
  redirect from an allow-listed origin unchecked, and that the egress policy bounds it.

## D-075 — Step 8 checks more refusals by effect, the class decides, and the bundle must be PEM

- **Touches:** §3.4 step 8, D-062, D-063, and battery 14.
- **RFC said:** step 8 reads the settings and checks the filesystems by effect.
- **Found:** on both builds, through the shipped session:
  - a path entry matches exactly: the token endpoint with `/x`, `?q` or `#f` added is refused;
  - a directory entry refuses its siblings (`tenant-ab`, `catalogx`). Written without its
    slash, it reads back with one;
  - only the CA bundle's exact path is readable, not a file beside it;
  - `READ_ONLY` refuses `CREATE SCHEMA lake.…` with no request.

  The message check on a refusal matched one English phrase, and 2.0 had already reworded
  other messages (D-060).
- **Because:** these are the edges of an allowlist and of a read-only attach, and none was
  attested.
- **Class:** `spec-gap`.
- **Consequence:**
  - Step 8 now also checks that these are refused: the token endpoint with a path or a query
    added, a sibling of the prefix and of the catalog's tree, a file beside the CA bundle, and
    `CREATE SCHEMA` on `lake`.
  - The exception class decides each probe. A message without the expected phrase is logged.
  - The path probes run only once external access reads back off, since on they would go out.
    The write probe runs only once `lake` reads back read-only, so it cannot reach the catalog.
  - A comment beside the allowlist records the exfiltration boundary: secrets are unreadable
    (redacted `duckdb_secrets()`, cleared `s3_*`, none persistent, `lock_configuration`), and
    each of those is attested.
  - `ca_cert_file` must hold a PEM certificate at construction, and its docs say every
    statement on the instance can read it.
  - Battery 14 adds a widened allowlist (the catalog's whole origin), which fails by effect.
- **Proposed row (RFC 0078):** `ASSUMED` — step 8 attests the allowlist's edges and the
  read-only attach by effect, by exception class.

## D-076 — `PRAGMA` and `PIVOT` get one answer on every build

- **Touches:** D-060, D-067, §4.2, and the classification tests.
- **RFC said:** `PRAGMA version` classifies as `SELECT` and passes (§4.2, on 1.5.6).
- **Found:** 1.5.6 rewrites `PRAGMA version`, typing it `SELECT` with the text
  `SELECT * FROM pragma_version();`. 2.0 keeps it as `PRAGMA`. A `PIVOT` is two statements on
  1.5.6 and one `MULTI` statement on 2.0.
- **Because:** the two builds' parsers differ.
- **Class:** `discovery`.
- **Consequence:** a `pragma_*` table function is refused as `PRAGMA` (`dynamic_read_write_refused`
  with `statement_type: PRAGMA`), so `PRAGMA version` gets that answer on both. A `MULTI`
  statement is refused as `dynamic_read_multi_statement`, so `PIVOT` gets that answer on both.
- **Proposed row (RFC 0078):** `ASSUMED` — §4.2's `PRAGMA version` is refused, on every build.
  This overrides that line of §4.2, which stays as written.

## Review findings — 2026-10-28

PR #700, after it was published. Four findings from CodeAnt, and one CodeQL alert. Two are
fixed, one is refuted, and one is kept by design. None changes a proposed row.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Medium | `ca_cert_file` passed when it held only the PEM begin marker, so a truncated bundle built the client and then failed every request (CodeAnt, twice) | Fixed — OpenSSL loads the file at construction (`ssl.create_default_context(cafile=…)`), and a file it loads no certificate from is refused |
| R-2 | — | The P0 probe's local TLS server allowed TLS 1.0 and 1.1 (CodeQL `py/insecure-protocol`) | Fixed — its context sets TLS 1.2 as the minimum |
| R-3 | — | Battery 9's lock messages use `"+`, read as a literal by mistake (CodeAnt) | Refuted — the `+` quantifies the quote, which DuckDB 2 doubles (D-060); the battery passes on 1.5.6 and 2.0.0 |
| R-4 | Low | A quoted table name holding a dot, legal in Iceberg, is refused as a path (CodeAnt) | Kept — parsing binds nothing, so `"orders.v2"` cannot be told from a replacement scan of `"orders.csv"`. Refusing every `/`, `:` and `.` is D-072's fail-closed choice; the docs now say such a table cannot be read dynamically |

---
