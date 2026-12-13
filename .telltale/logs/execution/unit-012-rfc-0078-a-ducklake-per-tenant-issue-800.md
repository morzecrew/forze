# Unit 12 · RFC 0078 — a DuckLake per tenant (issue #800)

Branch `feat/duckdb-ducklake-catalog`. Issue #800 asks for a DuckLake variant of the tenant
catalog: a Postgres metadata schema read with the tenant's own role, and a local or `s3://`
data path, built by a fixed sequence and attested like the Iceberg one, on DuckDB 1.5. The
issue's own probe (DuckDB 1.5.6, `ducklake` ac7595b0, `postgres_scanner` 318dabb) is the
design this unit is measured against, beside RFC 0078 §3.4 and §3.5. Every probe below ran on
both builds, `duckdb==2.0.0` and `duckdb==1.5.6`, against Postgres 18 and RustFS, except
where a function exists on one build only, as D-101 says.

**Drift count: 0.** Seven entries, D-098 to D-104, all `discovery`. Product code changes in
`routed_client.py`, which gains `DuckLakeTenantCatalog`, `DuckLakeCatalogCredentials`, the
DuckLake sequence and its attestation, and picks a tenant's secret shape from its catalog;
the two package `__init__` files export the new types.
The Iceberg sequence is unchanged.

**Where each item lives.** The sequence and its checks: `_ducklake_session_statements`,
`_ducklake_expected_settings`, `_ducklake_outside` and `_ducklake_problems`. The battery:
`tests/integration/test_forze_duckdb/test_ducklake_routed_reads.py`, over
`tests/support/ducklake.py`. Its `TestEngineFacts` pins D-098 and D-101 to D-103.

**Review before publishing.** A fresh-eyes review of the branch raised eleven findings; the
table at the end of the unit records each. Two reported holes were probed and refuted, and
D-104 is the one fact that probing them found.

## D-098 — Persistent secrets stay off only because the password is already in memory

- **Touches:** §3.4 (`allow_persistent_secrets: false` at connect) and the issue's sequence,
  which does not set it.
- **RFC said:** persistent secrets are off at connect, so none loads from `secret_directory`.
- **Found:** with them off, an attach whose password is in the connection string fails on both
  builds: `Unknown secret storage found: 'local_file'`. The `postgres` extension finds no
  secret in memory and asks the persistent storage, which is not there. With an unnamed
  `postgres` secret created first, the same attach succeeds, and keeps working through forced
  pool reconnects and later snapshots.
- **Because:** the extension's secret lookup falls through to `local_file` only when memory
  holds no match.
- **Class:** `discovery`.
- **Consequence:** the sequence creates the unnamed secret before `ATTACH` (D-099), and
  persistent secrets stay off and attested, as in the Iceberg profile. A test removes the
  secret and puts the password back in the string; the build fails with this message.
- **Proposed row (RFC 0078):** `ASSUMED` — a DuckLake session keeps persistent secrets off;
  the unnamed `postgres` secret, created before `ATTACH`, is what makes that possible.

## D-099 — The password goes in the unnamed `postgres` secret, and the attach string is bare

- **Touches:** the issue's first open question ("the metadata password is visible to
  statements").
- **Issue said:** with the password in the attach string, `duckdb_databases()` returns it,
  and no secret-based attach worked (`METADATA_PARAMETERS` with `SECRET`, `TYPE ducklake`).
- **Found:** `CREATE SECRET (TYPE postgres, HOST, PORT, DATABASE, USER, PASSWORD)` with no
  name, then `ATTACH 'ducklake:postgres:' …`, attaches on both builds. `duckdb_databases()`
  reads the path back as `postgres:`, and `duckdb_secrets()` shows `password=redacted`.
- **Because:** the extension uses its default secret for an attach that names none.
- **Class:** `discovery`.
- **Consequence:** the sequence attaches this way. The attestation checks that the lake's path
  is exactly `postgres:`, so a password, a host or anything else in the string fails it. A
  build error is redacted of the password and of the store key.
- **Proposed row (RFC 0078):** `ASSUMED` — the metadata password lives only in the unnamed
  `postgres` secret, and the attestation reads the attach string back as bare `postgres:`.

## D-100 — `ATTACH` appends four working-directory paths to `allowed_paths`

- **Touches:** §3.4's allowlist, which names everything a statement may open.
- **Found:** after the DuckLake `ATTACH`, `allowed_paths` also holds `<cwd>/postgres:` and the
  same with `.wal`, `.wal.checkpoint` and `.wal.recovery`, on both builds. A later
  `SET GLOBAL allowed_paths=…` leaves them in place. `COPY … TO 'postgres:'` then writes a
  file in the working directory. With the password in the string, each entry carried it.
- **Because:** the engine allow-lists an attached database's files, and reads the metadata path
  as a file relative to the working directory.
- **Class:** `discovery`.
- **Consequence:** the attestation expects exactly those four entries beside the CA bundle, so
  any other path fails it. The docs ask for a read-only working directory.
- **Proposed row (RFC 0078):** `ASSUMED` — the DuckLake allowlist attests the four paths
  `ATTACH` adds; a read-only working directory is the deployment's control over them.

## D-101 — On DuckDB 1.5, `postgres_scan` and `postgres_attach` connect past external access

- **Touches:** §3.5 "No arbitrary HTTP egress" and "No ambient credentials", and the issue's
  probe table, which lists neither function.
- **Found:** on 1.5.6, with `enable_external_access=false` and the configuration locked,
  `postgres_scan('<connection string>', schema, table)` and `CALL postgres_attach(…)` open
  connections. One read another tenant's metadata with that tenant's password, and one
  tried `127.0.0.1:1`. libpq also reads `PGPASSWORD`, `PGPASSFILE` and `~/.pgpass`. No
  setting turns the functions off. DuckDB 2's extension has neither function. The session's
  unnamed secret does not ride along: a connection string without a password fails with
  `fe_sendauth: no password supplied`, and an empty one goes to the default socket.
- **Because:** the 1.5 extension checks external access in `ATTACH` only.
- **Class:** `discovery`.
- **Consequence:** a dynamic read already refuses both, as table functions outside its list
  (D-072) and as a `CALL`. Analytics SQL is the application's. The docs say to run the worker
  with no `PGPASSWORD`, `PGPASSFILE` or `PGSERVICEFILE` set and no readable `~/.pgpass`, and
  to let egress reach only the metadata database and the store. A test pins each build's answer for both functions, and that the secret stays out.
- **Proposed row (RFC 0078):** `ASSUMED` — on DuckDB 1.5 the engine does not bound Postgres
  egress from a DuckLake session; the dynamic-read classification and the deployment's
  egress policy do.

## D-102 — A statement can query the metadata database as the tenant's role

- **Touches:** the issue's second open question (the role's grants as the bound) and §3.5.
- **Found:** on both builds, `postgres_query('__ducklake_metadata_lake', …)` runs any read-only
  SQL as the role, and `__ducklake_metadata_lake.<schema>.<table>` reads the metadata tables,
  though `duckdb_databases()` does not list that catalog. Both run in a read-only
  transaction: `postgres_execute` of a `CREATE` is refused. Another tenant's schema is
  refused by Postgres.
- **Because:** DuckLake attaches its metadata database as a catalog of its own.
- **Class:** `discovery`.
- **Consequence:** the attestation asks Postgres, through that function, whether the role can
  write any table, view, materialized view, foreign table or sequence in its schema, create in
  the schema, read any other schema that holds DuckLake metadata, read any other relation
  outside its schema that `PUBLIC` cannot, or is a superuser, or when its schema holds a view
  that reads outside it, directly, through another view or through a function, and refuses
  the session if so. Column grants count.
  What `PUBLIC` reads is left out: every login reads it, so it is the deployment's choice,
  and refusing it would refuse a database with `pg_stat_statements` installed. Another lake's metadata can hold its inlined rows, so reading
  it is reading that tenant's data. The battery's tenant `c` holds a stray `INSERT` grant on
  a table, and tenant `d` one on a view plus `SELECT` on tenant `a`'s metadata; both are
  refused. Tenant `d` can also read a table in an unrelated schema, and is refused for it,
  while a table granted to `PUBLIC` refuses no one.
- **Proposed row (RFC 0078):** `ASSUMED` — the metadata role's grants bound the metadata
  database, and the attestation reads them back.

## D-103 — The allowlist admits writes under the data path

- **Touches:** §3.5 "Read-only lake" and "No local-disk read/write".
- **Found:** on both builds, `COPY … TO '<data path>/x.parquet'` succeeds although `lake` is
  attached `READ_ONLY`. On 2.0, `ducklake_delete_orphaned_files('lake', cleanup_all => true)`
  deleted a file there; on 1.5 it was refused. The same holds for an `s3://` path whose key
  can write.
- **Because:** `allowed_directories` admits reads and writes alike, and removing an orphan
  writes no metadata, so the read-only attach never sees it.
- **Class:** `discovery`.
- **Consequence:** a dynamic read refuses `COPY` and the `ducklake_*` functions already. The
  docs name the outer control: a read-only store key, or a read-only mount, which a builder
  writing the same directory from the same process cannot have. A test pins the write.
- **Proposed row (RFC 0078):** `ASSUMED` — on a DuckLake, read-only rests on the store key or
  the mount; the `READ_ONLY` attach and the classification are belts.

## D-104 — A dot-segment escapes an `s3://` allowlist, not a local one

- **Touches:** §3.5 "No cross-tenant read by object path", and D-073's note that the engine
  resolves no dot-segments.
- **Found:** on both builds, with `allowed_directories` holding a local data path,
  `read_parquet('<data path>../<other tenant>/…')` and `read_text('<data path>../../…')` are
  refused before any I/O. With it holding `s3://lake/t1/`, `s3://lake/t1/../t2/…` passes the
  allowlist and goes to the store, which refused it with a 403 in the probe.
- **Because:** the local check sees the path the filesystem would open; the `s3://` check
  sees a key, which only the store interprets.
- **Class:** `discovery`.
- **Consequence:** the attestation probes `<data path>../forze-attest/x` on a local lake. On
  `s3://` the docs say the tenant's key must be scoped to its own prefix, as the Iceberg docs
  say of vended credentials. A dynamic read refuses every path anyway. A test pins that the
  engine sends the `s3://` form to the store; the store's answer is the store's, so the
  battery, whose key reaches the whole bucket, does not pin it.
- **Proposed row (RFC 0078):** `ASSUMED` — a local DuckLake attests the engine's refusal of a
  dot-segment; on `s3://` the store key's scope confines reads to the prefix.

## Review findings — 2026-11-01

Fresh-eyes review of the branch before it was published.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | High | On DuckDB 1.5 the session can open Postgres connections past external access, and attests clean; the changelog said it attests "like the Iceberg one" | Kept on 1.5, which the issue requires (SQLMesh pins `duckdb<2`). Dynamic reads refuse the functions (D-101); the changelog and docs now say the engine does not bound Postgres egress on 1.5 |
| R-2 | High | A local allowlist matches by spelling, so `<data path>../<other>/` might read another tenant | Refuted by probe: the engine refuses it on both builds. The attestation now probes it; the `s3://` case is D-104 |
| R-3 | Question | The unnamed `postgres` secret might be merged into a statement's own connection string, sending the password elsewhere | Refuted by probe (D-101): `fe_sendauth: no password supplied`. Pinned |
| R-4 | Medium | The grants check saw tables only, not views or sequences | Fixed: views, materialized views, foreign tables and sequences |
| R-5 | Medium | Nothing checked that the role cannot read another tenant's metadata | Fixed: the attestation refuses a role that can read another schema holding DuckLake metadata |
| R-6 | Medium | The CA bundle sits in a writable `allowed_paths` on a local lake, where nothing needs it | Fixed: a DuckLake sets and allow-lists it only for an `s3://` data path |
| R-7 | Medium | An empty role or password lets libpq fall back to the OS user or `PGPASSWORD` | Fixed: refused before any instance (`duckdb_lake_role_credentials_empty`) |
| R-8 | Low | The fingerprint and the build each call `catalog_for_tenant`, so a change between them leaves a stale fingerprint | Not changed: the Iceberg path has the same shape, and the next change heals it |
| R-9 | Low | `_ducklake_problems` and `_ducklake_outside` had no unit coverage | Fixed: unit tests over a fake engine, the nested quoting included |
| R-10 | Low | D-101 said both builds' answers are pinned, but only `postgres_scan` was | Fixed: `postgres_attach` is pinned too |
| R-11 | Question | The libpq environment fallbacks are not pinned | Not pinned: libpq's documented behaviour, not the engine's |

## Review findings — 2026-11-01 (PR #801)

| # | Severity | Finding | Status |
|---|---|---|---|
| R-12 | High | The grants check refused only other schemas holding DuckLake metadata, so a role granted `SELECT` on application tables could read them through `postgres_query` (cubic) | Fixed: any relation outside the schema that the role reads and `PUBLIC` does not is refused (D-102) |
| R-13 | Medium | D-104's `s3://` dot-segment path had no regression test (cubic) | Fixed: a test pins that the engine sends it to the store; the store's own answer is not pinned (D-104) |
| R-14 | Medium | D-101's mitigation did not name the libpq credential sources to remove (cubic) | Fixed: the docs and D-101 name `PGPASSWORD`, `PGPASSFILE`, `PGSERVICEFILE` and `~/.pgpass` |
| R-15 | — | A test held a literal wrong password, which GitGuardian scans in every commit of the PR (GitGuardian) | Fixed in code: generated with `token_hex`. An earlier commit of the PR still holds the literal, a dummy that was never a credential; clearing the check needs the incident resolved or the history rewritten, which is the maintainer's call |
| R-16 | High | The grants check read table-level privileges only, so a column-level `UPDATE` on metadata, or a column-level `SELECT` elsewhere, passed (cubic) | Fixed: `has_any_column_privilege` for inserts, updates and reads. Tenant `d` holds one of each |
| R-17 | High | A local data path that is a symlink passes the lexical allowlist, and the filesystem follows it to another tenant's data (cubic) | Fixed in part: the build refuses a local data path that is not its own real path. A symlink deeper under it is not walked; the docs say to keep none there |
| R-18 | Low | An Iceberg principal and a DuckLake one with the same id and secret could share a fingerprint (cubic) | Fixed: the DuckLake fingerprint and access parts carry a kind marker |
| R-19 | Low | The unit's header claimed every probe ran on both builds, and product code in one file (cubic) | Fixed in place |
| R-20 | Low | The docs wrote the optional CA entry as a nested list (CodeAnt) | Fixed |
| R-21 | High | A view in the role's own schema runs with its owner's rights, so it can expose another lake's metadata past every grant check (CodeAnt) | Fixed: the attestation refuses a view or materialized view in the schema that reads outside it and that the role can read. Tenant `d` holds one over tenant `b`'s metadata. `SECURITY DEFINER` functions are left to the deployment, and the docs say so |
| R-22 | High | R-21's view check counted only views the role can read with a direct outside dependency, so a readable view over an inner view, or over a function, passed (cubic) | Fixed: any view or materialized view in the schema that depends on a relation outside it or on a function outside `pg_catalog` is refused, readable or not. A chain leaving the schema must cross such a view. Tenant `d` holds a view over a view over tenant `b`'s metadata, and a view calling a function |

## Decision-row outcomes — 2026-11-04 (RFC 0078)

The maintainer accepted D-098 to D-104 as proposed, now RFC 0078 §10 rows 21 to 27, each
`assumed` in that table's State column.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0078 | 21 | Accepted | `ASSUMED` | A DuckLake session keeps persistent secrets off; the unnamed `postgres` secret, created before `ATTACH`, makes that possible | D-098 |
| 0078 | 22 | Accepted | `ASSUMED` | The metadata password lives only in the unnamed `postgres` secret; the attestation reads the attach string back as bare `postgres:` | D-099 |
| 0078 | 23 | Accepted | `ASSUMED` | The allowlist attests the four paths `ATTACH` adds; a read-only working directory is the deployment's control | D-100 |
| 0078 | 24 | Accepted | `ASSUMED` | On DuckDB 1.5 the engine does not bound Postgres egress; the dynamic-read classification and the egress policy do | D-101 |
| 0078 | 25 | Accepted | `ASSUMED` | The metadata role's grants bound the metadata database, and the attestation reads them back | D-102 |
| 0078 | 26 | Accepted | `ASSUMED` | On a DuckLake, read-only rests on the store key or the mount; the `READ_ONLY` attach and the classification are belts | D-103 |
| 0078 | 27 | Accepted | `ASSUMED` | A local DuckLake attests the engine's refusal of a dot-segment; on `s3://` the store key's scope confines reads | D-104 |

---
