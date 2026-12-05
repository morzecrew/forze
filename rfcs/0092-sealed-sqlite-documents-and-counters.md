# RFC 0092 — Sealed SQLite documents and counters for a single-process app

- **Status:** 🚧 In progress — P1 shipped (#1067). P2 is demand-gated (§12).
- **Scope:** Document and counter stores in `forze_sqlite`, beside the series store, for an app
  that runs as one process with no database server.
  - **What it serves:** the existing `document` and `counter` contracts, so the identity plane's
    specs (sessions, challenges with the MFA tickets and passkey ceremonies they hold, TOTP
    credentials, recovery codes, passkeys, and the lockout counter route) run on it unchanged.
    Any other tenant-unaware document spec runs on it too.
  - **What it promises:** every row sealed whole by the existing keyring, under associated data
    naming its store, spec and id; refusal with `core.crypto.locked` while the keys are locked;
    no committed write lost to a `kill -9`; a file format that later forze releases migrate.
  - **How:** a sealed blob per row in a SQLite file, created `0600`, held by one process. Reads
    open the rows of a spec and filter them in process with the evaluator the mock already
    uses; only the primary key goes to SQL. A transaction manager makes the file's writes
    atomic across specs. Counters live in a second file, because a counter must never join the
    caller's transaction.

  No contract changes: the shared `DocumentAdapter` serves the document port over two new
  gateways. Not covered: search, aggregates, query parameters, history, storage guarantees,
  tenant-scoped rows, more than one process, and SQL over sealed fields. Keyed lookup tokens
  for the specs' declared indexes, `reencrypt`, and a quarantine for damaged rows are P2 and
  demand-gated (§12). A purge of expired sessions ships in `forze_identity`, for every backend,
  as its own change before or with P1 (row 28).
- **Related:**
  - [`src/forze_sqlite/`](../src/forze_sqlite/__init__.py): the client
    ([`kernel/client.py`](../src/forze_sqlite/kernel/client.py)), the series file
    ([`adapters/series.py`](../src/forze_sqlite/adapters/series.py)) and the deps module
    ([`execution/module.py`](../src/forze_sqlite/execution/module.py)) this extends;
  - [`integrations/series/codec.py`](../src/forze/application/integrations/series/codec.py) and
    [`engine.py`](../src/forze/application/integrations/series/engine.py): the AAD, the
    canary probe and the `on_lock` re-arm copied here;
  - [`src/forze_identity/authn/application/specs.py`](../src/forze_identity/authn/application/specs.py)
    (the identity specs and their `required_indexes`) and
    [`integrations/authn/lockout.py`](../src/forze/application/integrations/authn/lockout.py)
    (the counter calls the lockout makes);
  - [`integrations/document/adapter.py`](../src/forze/application/integrations/document/adapter.py)
    (`DocumentAdapter` `:49`) over
    [`contracts/document/gateways.py`](../src/forze/application/contracts/document/gateways.py);
  - [`querying/internal/matching.py`](../src/forze/application/contracts/querying/internal/matching.py)
    (`evaluate_filter` `:626`, `compile_filter` `:639`) and
    [`forze_mock/query/`](../src/forze_mock/query/__init__.py) (the sort and keyset helpers that
    move beside them);
  - [`contracts/counter/ports.py`](../src/forze/application/contracts/counter/ports.py) and
    [`expiry.py`](../src/forze/application/contracts/counter/expiry.py);
  - [`forze_mock/persistence.py`](../src/forze_mock/persistence.py) (the snapshot this does not
    extend);
  - [`pages/docs/reference/contracts/stores.md`](../pages/docs/reference/contracts/stores.md)
    (the counter rules, `:91-95`);
  - [RFC 0087](0087-sealed-series-store.md) (the series store and its sealing) and
    [RFC 0080](0080-shipped-schema-migrations-for-forze-owned-tables.md) (schema snapshots for
    forze-owned tables).
- **Discussion:** [#1040](https://github.com/morzecrew/forze/issues/1040).
- **Origin:** A single-process local app keeps all of its state sealed under a passphrase-unlocked
  `LockableKeyManagement`, and its own storage for second factors. It wants forze's identity
  stack instead, and has no database server to put it on.

---

## 1. Summary

An app wires the identity specs to a SQLite store:

```python
client = SqliteClient(directory=data_dir / "state")

SqliteDepsModule(
    client=client,
    store="identity",                      # identity.db and identity.counters.db
    documents=identity_document_routes,    # the identity specs' names
    counters=["authn_lockout"],
    tx=["default"],                        # the route the authn kit opens transactions on
)
```

**Rows.** Each document is one row: a keyed token of its id, and one envelope sealed by the
keyring holding the whole stored document. No field of a document is in clear, and SQL never
reads one.

**Reads.** A query opens every row of its spec and filters them in process with core's
`compile_filter`, the evaluator the mock and the DST oracle already share. A read by id goes
to the primary key. Opening and filtering cost about 7 µs a row (§5.4).

**Writes.** Every write is revision-checked against the sealed row, and a unique
`required_indexes` entry is checked inside the write's transaction. A transaction manager runs
the file's transactions one at a time, so a passkey and the ticket it spends commit together.

**Keys.** The store probes once per unlock by opening a sealed key row. While the keys are
locked, every call refuses with the keyring's `core.crypto.locked`. A store that does not
open under the current keys is refused and left as it is.

**Durability.** Each commit is fsynced. One process holds the file. The file carries its
format version, and a later forze migrates it when it opens it.

**What ships.** P1 is the two gateways, the transaction manager, the counter, the deps module,
the conformance legs, docs and an example.

## 2. Motivation

The identity plane stores its rows through the document and counter ports. Today an app can
put them in Postgres, Mongo or Firestore, or in the in-memory mock. A single-process app with
no server has the mock, and the mock's persistence says what it is not:

- **No crash durability.** "`kill -9`, an OOM kill or a power cut discards everything since the
  last flush" (`persistence.py:16-17`). The flush runs at shutdown, and on an interval only if
  `flush_every` is set (`:268`). A passkey enrolled a minute before a crash is gone.
- **A disposable format.** It is a pickle of `MockState`'s fields, refused when the persisted
  field set changes (the fingerprint, `:236-241`; the refusal, `:672`). Every enrolled factor
  goes with it, and the operator enrols again.
- **Not sealed.** Passkey public keys and user handles, refresh-token digests and challenge
  digests sit in the file as written. TOTP secrets are sealed by the TOTP adapter itself, and
  recovery codes are keyed digests.
- **By design.** Its docstring states that this is "the whole reason this is affordable where a
  SQLite backend is not" (`:11-12`), and that "the upgrade path is Postgres" (`:23`).

**What changed since that call.** `forze_sqlite` now exists, with the 0600 file handling, the
per-row sealing, the canary probe and the lock re-arm already built and tested for series
(RFC 0087, #1029). The identity plane has grown second factors and passkeys whose loss costs
an operator re-enrolment. And a local app cannot reach the "upgrade path" without running a
server it does not otherwise need.

**Why the identity specs are not "few rows".** A session row is never deleted. Each refresh
rotates the session and creates a new row (`token_lifecycle.py:418`; a factor check's
reissue does too, `:508`), and only
challenges have a purge (`authn_challenge_purge_lifecycle_step`, `lifecycle.py:154`). At the
default 15-minute access token (`access_token.py:86`), a client that keeps refreshing adds 96
rows a day: about 10,000 in 15 weeks and 35,000 in a year. Every design below is costed
against that.

## 3. Current state

Verified against `main` at `50021e0f7`; the cited lines still hold at `68a4045a6`.

- **`forze_sqlite` ships the series store only.**
  - Its `__init__` says so (`__init__.py:1-5`) and exports the client, the series file and the
    deps module (`:8-29`).
  - `SqliteClient` keeps one connection per file, every statement on one worker thread
    (`client.py:55-88`), and a registry of stores by safe file stem (`:92-123`), refusing a
    name outside `[A-Za-z0-9_.-]` (`:22-37`).
  - The series file creates its file `0600` with `O_NOFOLLOW`, narrows a wider mode, refuses a
    directory another user can write (`series.py:45-59`, `:103-156`), opens it with
    `isolation_level=None` (`:125`), and sets a file that does not open aside with its journal
    (`:213-256`).
  - `SqliteDepsModule` registers series routes only (`module.py:231-274`). Its docstring: "A
    store is the app's own: one process writes it" (`:236`). Nothing enforces that.
- **Sealing, as series does it.** The AAD names the series, tier and second
  (`codec.py:24-27`). The engine probes a sealed canary once per unlock and registers on
  `on_lock` to probe again (`engine.py:181-260`). `unopenable` separates a row that does not
  authenticate from locked keys and unreachable backends (`codec.py:39-53`). While locked, the
  local KMS raises `unavailable` with `core.crypto.locked` (`key_management.py:314`).
- **The document port has a shared adapter.** `DocumentAdapter` (`adapter.py:49`) implements the
  whole query and command port, pagination, cursors and streams included, over a read gateway
  and a write gateway (`gateways.py`). Postgres, Mongo and Firestore each supply the two
  gateways. Firestore refuses aggregates in its read gateway (`read.py:601-631`), which is the
  precedent for a backend that serves part of the query surface.
- **The filter evaluator is already in core.** `evaluate_filter` and `compile_filter`
  (`matching.py:626-660`) are what the mock and the DST predicate oracle use. The sort, keyset
  cursor and aggregate helpers are still local to `forze_mock` (`forze_mock/query/matching.py`,
  `cursors.py`). `forze_sqlite` may not import `forze_mock`: only `forze_cli` may
  (`pyproject.toml:1099-1132`).
- **Who serves these ports today.** Documents: Postgres, Mongo, Firestore and the mock.
  Counters: those four and Redis (`forze_redis/execution/deps/module.py:425`).
- **What the identity kits ask of a document store.** Collected from every document call in
  `forze_identity/authn`:

  | Need | Where |
  | --- | --- |
  | `find` by a digest or key: `refresh_digest`, `token_digest`, `credential_id`, `key_hash` | `token_lifecycle.py:274`, `challenge_store.py:100`, `webauthn_credentials.py:58`, `_utils.py:99` |
  | `find` by `principal_id` (TOTP, recovery codes, password account) | `totp.py:180`, `recovery_codes.py:71`, `_utils.py:72` |
  | `find` by `id`, with `for_update` when the transaction holds the store | `token_lifecycle.py:322`, `:564`; `_utils.py:78` |
  | equality on `None` and `bool`: live sessions, active passkeys | `_utils.py:248-254`, `webauthn.py:406-409` |
  | `$or` of two equalities: login by username or email | `_utils.py:33-41` |
  | `$gt` on `id`, sorted by `id`, a page at a time | `_utils.py:145-150`, `webauthn.py:336-340` |
  | offset pages sorted by `id` | `credential_deactivation.py:251-255` |
  | `$lte` on `expires_at`, sorted by it, then `kill_many` | `challenge_store.py:173-181` |
  | `create`, `kill`; `update(pk, rev, dto, merge=False)`; `update_many` | `totp.py:325`, `:377`, `:403`; `webauthn.py:861`; `_utils.py:274` |
  | a stale revision raised by the store itself, so `detected_stale` reads it as stale | `_utils.py:188-210` |
  | `conflict` from a unique index on insert | `totp.py:339`, `webauthn.py:683` |
  | no cache and no history on these specs | `forze_identity/_secure_spec.py:18-37` |

  The unique indexes the specs declare are `credential_id`, `token_digest`, `principal_id` on
  TOTP and recovery codes, `username`, and `(issuer, subject)` (`specs.py:89`, `:164`,
  `:181`, `:197`, `:209`, `:227`). They are `required_indexes`, which a store that can keep
  keeps and one that cannot ignores (`value_objects.py:135-147`). The mock ignores them:
  nothing in `forze_mock` reads `required_indexes`.
- **What the lockout asks of a counter.** `incr(0, suffix=)` on every check, which must not
  create the counter (`lockout.py:251`, `:293`); `incr(1, suffix=, ttl=)` on a failure
  (`:355-360`); `reset(v, suffix=, ttl=)` (`:301`, `:376-381`); and
  `counter_capabilities(...).expiry` (`:209`). The suffix is
  `authn_lockout:{login_digest}:{bucket}` (`:226`), and `login_digest` is an unpeppered SHA-256
  of the login (`events.py:113-130`): a reader holding the file could confirm a known login
  from a suffix stored in clear. The portability export also enumerates counters through the
  admin port (`forze_kits/integrations/portability/export.py:573`).
- **Counters never join a transaction.** "On every backend … the statement runs on its own
  connection, so a rolled-back transaction does not hand the number back"
  (`stores.md:91-95`). The authn kit keeps lockout writes outside its transactions on purpose:
  the password check runs before the transaction opens
  (`forze_kits/aggregates/authn/handlers/handlers.py:88-90`), and a refused passkey
  registration "rolls them back and is counted after" (`mfa.py:481-482`).
- **Transactions are part of the need.** The authn kit opens its transactions on
  `tx_route="default"` (`factories.py:135`). The passkey registration at login commits the
  ceremony's consumption, the ticket's spend and the passkey together (`mfa.py:481-492`).
- **Conformance planes a new document backend owes** (`pyproject.toml`): `isolation` claims
  the document ports and `transaction_manager` (`:530`); `owned_reads` (`:596-602`) and
  `field_encryption` (`:724-737`) derive from the document ports; `tx_lock` (`:549`) and
  `tx_rollback_only` (`:574`) derive from `transaction_manager`; a counter backend joins the
  `counter` plane's engines (`:470-473`). Each is a leg or a written waiver, checked by
  `.github/scripts/conformance_manifest.py`. The identity scenarios already exist as shared
  batteries, run today against the mock, Postgres and Mongo
  (`tests/support/second_factor_conformance.py`, `webauthn_conformance.py`).
- **Package gates already met.** `forze_sqlite` is in every `pyproject.toml` list and has its
  `sqlite = []` extra (`:153`). No new dep key is added, so `pages/docs/reference/contracts.md`
  needs no row.

**The issue, checked claim by claim.**

1. *The specs need a document store and a counter store, found only in Postgres, Mongo,
   Firestore and the mock.* True of documents. Redis serves counters too.
2. *The list of specs.* Right, with one correction: there is no MFA ticket spec. A ticket is a
   `challenge_spec` row of kind `mfa_ticket` (`mfa.py:141`, `:295`), as are passkey ceremonies
   and pending TOTP enrolments. Password accounts and identity mappings join the list when the
   app uses password or OIDC login, and the default `eligibility="policy_principal"`
   (`authn/execution/deps/module.py:255`) reads the authz plane's principal documents.
3. *The snapshot is written at shutdown.* By default. `flush_every` adds a periodic flush,
   which narrows the loss to one interval without closing it.
4. *A forze upgrade refuses the file.* Only an upgrade that changes the persisted field set,
   or bumps the snapshot version. Any upgrade may, and a renamed pickled class also fails the
   load, so the conclusion stands.
5. *Lookups by id and by the kits' own keys are enough.* Not quite. The kits also use a range
   with a sort (the challenge purge), keyset and offset pages, and an `$or` (the table above).
   An equality-only lookup would not serve them.
6. *A store alone lets the app use `AuthnDepsModule(webauthn=…, totp=…, recovery_codes=…,
   mfa=…)`.* Those parameters exist (`authn/execution/deps/module.py:187-215`). The store also has to provide the
   transaction manager the kit opens on `default`, or the ticket spend and the passkey stop
   committing together.

## 4. Goals / Non-goals

**Goals**

- The identity plane's rows survive a restart, a forze upgrade and a `kill -9`, on one machine,
  with no server.
- Every row sealed at rest by the keyring the app already unlocks, with nothing of a document in
  clear.
- The same document and counter semantics the other backends give, proved by the batteries they
  already run.
- A file a later forze opens and migrates, and an older one refuses.

**Non-goals**

- **Not a general embedded database.** It is sized for an app's own state, held by one process.
  A query is a scan of its spec, which is right for thousands of rows and wrong for millions.
- **Not searchable encryption.** No SQL predicate ever reads a sealed field. Keyed equality
  tokens for declared indexes are P2, and they narrow a scan, never answer one (§5.4).
- **Not shared.** One process holds the file. A fleet uses Postgres.
- **Not history.** History-enabled specs, search and aggregates are refused, not emulated.

## 5. Design

### 5.1 Where it lives

| Piece | Location |
| --- | --- |
| Sort and keyset helpers, moved from `forze_mock` | `forze/application/contracts/querying/internal/` |
| Documents file, read and write gateways, adapter | `forze_sqlite/adapters/documents.py` (new) |
| Transaction manager | `forze_sqlite/adapters/txmanager.py` (new) |
| Counters file and counter port | `forze_sqlite/adapters/counters.py` (new) |
| Sealed key, format check and migrations, shared by both files | `forze_sqlite/kernel/sealed.py` (new) |
| Deps module | `forze_sqlite/execution/module.py` (extended) |

The mock re-imports the moved helpers, as it already re-imports the filter matcher from core
(`forze_mock/query/matching.py:1-9`). One evaluator then answers every in-process read, the
mock's and this store's, and the two cannot drift.

### 5.2 Files and schema

A store is two files under the client's directory, both created `0600` the way the series file
is:

- **`<store>.db`** holds the documents of every spec the module routes to it. One file, so one
  transaction can write a challenge and a passkey together.
- **`<store>.counters.db`** holds the counters. A counter call runs on this file's connection,
  in a transaction of its own, so it never joins the caller's transaction on the documents file
  (§3).

```sql
-- both files
CREATE TABLE forze_store (
    key   TEXT PRIMARY KEY,   -- 'token_key'
    value BLOB NOT NULL       -- sealed (§5.3)
) WITHOUT ROWID;

-- <store>.db
CREATE TABLE documents (
    spec TEXT NOT NULL,       -- the spec's name, in clear
    ref  BLOB NOT NULL,       -- keyed token of the id (§5.3), 32 bytes
    blob BLOB NOT NULL,       -- the sealed stored document, rev included
    PRIMARY KEY (spec, ref)
) WITHOUT ROWID;

-- <store>.counters.db
CREATE TABLE counters (
    spec       TEXT    NOT NULL,
    ref        BLOB    NOT NULL,  -- keyed token of the suffix
    expires_at INTEGER,           -- Unix milliseconds; NULL never expires
    blob       BLOB    NOT NULL,  -- sealed {"suffix": ..., "value": ...}
    PRIMARY KEY (spec, ref)
) WITHOUT ROWID;
CREATE INDEX counters_expiry ON counters (expires_at) WHERE expires_at IS NOT NULL;
```

The format version is `PRAGMA user_version`, the integer SQLite keeps in the file header for
this purpose (§5.10).

### 5.3 Sealing, the AAD and the token key

**Payload.** A document's payload is the codec's persistence mapping, the same `JsonDict` the
mock stores, as compact JSON. It is not compressed: rows are a few hundred bytes. A counter's
payload is its suffix and value.

**AAD.** With `{file}` the file's stem:

- a document: `forze/sqlite/v1/{file}/doc/{spec}/{id}`;
- a counter: `forze/sqlite/v1/{file}/counter/{spec}/{ref hex}`;
- the token key: `forze/sqlite/v1/{file}/token_key`.

A blob moved to another id, spec, counter or file fails authentication. `v1` versions the
layout. A `v2` adds a tenant segment if tenant-scoped rows come (§8).

**Sealing.** Every row goes through `KeyringPort.encrypt` with `tenant=None` and opens through
`decrypt`. There is no unsealed mode. A port built with no `KeyringDepKey` registered is
refused with `configuration`, code `core.crypto.payload_cipher_missing`, as the series and
outbox refuse it.

**The token key.** Each file holds 32 random bytes made when the file is created, sealed under
its own AAD. A row's `ref` is HMAC-SHA256 under that key over a length-prefixed encoding:

- of the spec and the id, for a document;
- of the spec and the suffix, for a counter, with `None` encoded apart from `""`, since the
  admin port treats them as two counters.

That keeps two things out of the file. Document ids are uuid7, so a plain id would give every
row's creation time: every session row would date a refresh. And a lockout suffix carries the
unpeppered login digest. The key never changes for the life of the file, so `reencrypt` (P2)
re-seals it and every `ref` stays valid. Opening it is also the store's canary (§5.8).

**What stays in clear:** spec names, the number of rows per spec, row and file sizes, counter
expiry times, and the file's modification time. The docs say so.

### 5.4 Reads

The read gateway answers each query the same way:

1. **Fetch.** `get` and `get_many` read their rows by `ref`. A filter whose top level is a
   conjunction holding an `id` equality reads that one row by `ref` too. Every other query
   reads every row of the spec.
2. **Open.** Each row is opened and decoded into the stored mapping.
3. **Filter.** The query's filter, compiled once by `compile_filter`, runs over every opened
   row. The whole filter always runs, the `id` equality included, so a fetch can only narrow
   what the filter decides, never decide it.
4. **Sort and page.** The moved helpers sort with the same null and tie-break rules as the mock,
   then apply the offset or keyset window, and count when a page asks for a total.

`for_update` needs nothing: a transaction on this file excludes every other (§5.6), so a row
read inside one cannot change before it commits.

**Measured cost** (sealed session-shaped rows of 674 bytes, the keyring over the local KMS,
Python 3.14, the file on tmpfs, so no disk reads):

| Rows in the spec | Read the blobs | Open, decode and filter | Total |
| --- | --- | --- | --- |
| 1,000 | 0.5–1 ms | 7 ms | about 8 ms |
| 10,000 | 13 ms | 71 ms | about 85 ms |
| 35,000 | 27–48 ms | 244 ms | about 280 ms |

Filtering rows already decoded costs 1.2 µs a row. Opening them is the cost.

So the refresh path, which finds a session by `refresh_digest`, takes about 85 ms after 15 weeks
of a client refreshing nonstop and 280 ms after a year (§2). The access-token path finds its
session by `id` (`token_lifecycle.py:564`), which is one row. Every other identity spec stays
small: one TOTP credential and one recovery set per principal, a handful of passkeys, and
challenges, which the purge removes.

Those figures are for a store with no session purge. The purge of expired sessions (row 28)
bounds the sessions to those still within the refresh lifetime, plus whatever retention the
purge keeps past expiry: about 670 rows per client refreshing nonstop at the default 7 days,
a few milliseconds a scan. The tokens below stay P2.

**P2, demand-gated: keyed lookup tokens.** If a store's sessions grow past what the scan
serves, a `lookups(spec, idx, token, ref)` table holds, per `required_indexes` entry, an HMAC of
the indexed values under the token key. A query whose top-level conjunction holds equalities
on all fields of one entry then reads only the rows behind that token, and the full filter
still decides. Only `str` and `UUID` fields take a token: only for those can a token reproduce the
evaluator's equality exactly. A unique entry becomes a `UNIQUE` constraint on the table. The table is
derived from the sealed rows, so the store builds or rebuilds it when it opens a file whose
recorded index set differs from its specs'. Adding it later needs no migration of the rows.

### 5.5 Writes, revisions and unique indexes

**Writes.** The write gateway seals what the codec produces and writes it by `ref`.

- **Outside a transaction,** each call runs in one `BEGIN IMMEDIATE … COMMIT` of its own.
  `create_many`, `update_many`, `touch_many` and `kill_many` are each one transaction, so a
  batch either all lands or none of it does. `revoke_sessions_matching` relies on that
  (`_utils.py:236-241`).
- **Inside one,** each call joins it.

**Revisions.** `rev` is inside the sealed payload. `update(pk, rev, …)` and `touch(pk, rev=…)`
open the stored row and compare. A stale revision raises `precondition` with code
`revision_mismatch`, as the mock does (`forze_mock/adapters/document.py:741`), as a `CoreException` with no SQLite error in its cause chain, so
`detected_stale` (`_utils.py:188-210`) reads it as stale rather than as an aborted
transaction. A missing row raises `not_found`. With no history, every update is strict, as the
port documents for a store without it (`document/ports.py:637`).

**Unique indexes.** For each unique `required_indexes` entry, a write that creates a row, or
changes a field of the entry, opens the spec's other rows inside its transaction and refuses a
second row holding the same tuple with `conflict`. A null counts as a value unless the entry
sets `skip_null`. The transaction excludes every other writer, so the check and the insert
cannot be split by a concurrent one. This is the race the specs' comments name ("only the
index stops two concurrent confirmations", `specs.py:195-197`). It costs a scan of the spec on
those writes. P2's tokens turn it into a constraint.

**Not kept.** Storage guarantees (`unique_together`, `non_overlapping`, `serialized_by`) are
not declared, so a spec that declares one is refused when its port is built. Identity declares
none. They can be added once the mock's write-path checks move to core.

### 5.6 Transactions

`SqliteTxManager` serves the documents file:

- **One at a time.** The file has one asyncio lock. A transaction holds it from `BEGIN
  IMMEDIATE` to `COMMIT` or `ROLLBACK`. A call outside any transaction takes it for its own
  statement or transaction. A call inside a transaction runs without waiting.
- **Ownership.** The open transaction is carried in a context variable and checked against the
  file's current transaction. A task spawned inside a transaction that outlives it then waits
  like any other, instead of writing into a transaction that has ended.
- **Nesting.** A nested scope is a `SAVEPOINT`, released or rolled back to on its own.
  `RollbackSignal` rolls back like any other exception.
- **Capabilities.** Every `IsolationLevel`, since the transactions run serially, and
  `savepoints=True`.
- **Read only.** A read-only root runs under `PRAGMA query_only`, so a write in a `QUERY`
  operation is refused by SQLite, as Postgres refuses it under `BEGIN … READ ONLY`.
- **Enlistment.** The document ports and the manager implement `TransactionallyEnlistable`.
  So `enlisted(qry)` (`_transaction.py:9-18`) is true inside a transaction, and the identity
  plane's locking reads take their lock.
- **No transaction-scoped lock.** The manager is not `TxLockCapable`, and a lock asked of its
  route is refused (`tx_lock_unsupported`), as on Mongo. Every transaction already excludes
  every other, and nothing in the identity plane asks for one.

Reads wait behind an open transaction, and the transactions themselves run one at a time. One
operator's requests do not notice. That is the ceiling (§9).

### 5.7 Counters

`SqliteCounter` implements `CounterPort`, `CounterExpiryAware` and `CounterAdminPort` over the
counters file. Each call runs in one transaction under that file's own lock: find the row by
`ref`, open it, compute, seal and write it.

- `incr(0)` returns the value, or 0 for an absent or lapsed counter, and writes nothing.
- An increment that creates the counter, a lapsed one included, starts its `ttl`. Later
  increments keep the lifetime. `reset` replaces value and lifetime, as `ports.py:19-31` pins.
- Values stay in the signed 64-bit range. A result outside it is refused with
  `counter_value_out_of_range` before anything is written.
- `capabilities()` reports `expiry=True`. Time is `utcnow()`, the application's clock, as on
  Mongo, Firestore and the mock, so a frozen time source drives the conformance battery.
- **Reclaiming.** A lapsed row is deleted when it is next touched. Each write also deletes up to
  100 lapsed rows of its spec through `counters_expiry`. No lifecycle step is needed, and the
  stores docs' reclaim table gains a SQLite row.
- `list_counters` opens every live row of the spec, to return the suffixes.

### 5.8 Locked keys, and a store that does not open

**Probe.** Each file is probed before its first call, and again after each lock, as the series
engine does:

- the probe opens the sealed token key and keeps it in memory;
- the store registers on `on_lock` to drop the key and forget the probe;
- while the keys are locked, opening raises `core.crypto.locked` from the keyring, so every
  call refuses with that error, empty store or not.

**A store that does not open** is one whose token key fails authentication, or whose file
SQLite reports damaged (`PRAGMA quick_check`). That is refused with `unavailable`, code
`sqlite_store_unopenable`, naming the file, and nothing is moved. This departs from series,
which sets an unopenable file aside and starts empty. History is expendable, but identity is
not: setting the store aside would erase every enrolled factor, and a fresh empty store could
let whoever reaches the app first enrol as if it were a first run. The operator restores the
right key file, or moves the file away on purpose.

**A row that does not open** fails the read with `internal`, code `sqlite_row_unreadable`,
naming the spec. It is never skipped. A skipped session reads as "no such session" and a
skipped passkey as "no such credential", both wrong answers that look right. A quarantine an
operator can drive is P2.

### 5.9 Durability, one process, file mode

- **Durability.** The files use SQLite's default rollback journal, as the series files do,
  with `PRAGMA synchronous=FULL` set explicitly. A commit is on disk when it returns. A
  `kill -9` mid-transaction leaves a hot journal that the next open rolls back.
- **One process.** Each connection runs `PRAGMA locking_mode=EXCLUSIVE` and takes the lock with
  an empty `BEGIN EXCLUSIVE; COMMIT` when it opens. A second process then fails to open the file
  and is refused with `unavailable`, code `sqlite_store_busy`, naming the file. The lock goes
  with the process, `kill -9` included.
- **Files.** Created `0600` under a directory only this user can write, through the series
  file's opening path, which moves into `kernel/` so all three files share it.

### 5.10 Format versions and upgrades

When a file opens, before anything is decrypted:

- **`user_version` 0 (new file):** the store creates the tables, makes and seals the token
  key, and sets `user_version = 1`, all in one transaction.
- **Equal to the build's format:** it opens.
- **Lower:** each numbered migration runs in order, and `user_version` is set in the same
  transaction. A `kill -9` midway leaves the file as it was.
- **Higher:** written by a newer forze. It is refused with `configuration`, code
  `sqlite_store_newer`, and nothing is touched. Downgrades are not supported.

**What a payload migration covers.** The payload is a framework spec's stored mapping, so a
release that changes an identity model changes what the rows hold:

- a field added with a default decodes from an old row as it is;
- a field added without one, renamed or retyped needs a migration that opens the spec's rows,
  rewrites them and seals them again.

That is the same release discipline Postgres already gets from `forze schema diff` (RFC 0080).
A test keeps it honest: it pins the stored field set of every framework spec
(`tests/support/framework_documents.py`) against the current format, so a model change
without a migration or an explicit "decodes as is" fails it. An app's own specs are the app's
to keep compatible, as their Postgres tables are.

A committed fixture file per format, written by that release, is opened by every later build
in the tests, as the schema snapshots are (`tests/support/schema_snapshots/`).

### 5.11 Wiring

`SqliteDepsModule` gains four fields beside `series`:

```python
@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SqliteDepsModule(DepsModule):
    client: SqliteClient
    series: frozenset[str] = ...          # unchanged
    store: str = "state"                  # <store>.db and <store>.counters.db; a safe file stem
    documents: frozenset[str] = ...       # document routes served by <store>.db
    counters: frozenset[str] = ...        # counter routes served by <store>.counters.db
    tx: frozenset[str] = ...              # transaction routes whose manager is <store>.db's
```

It binds `DocumentQueryDepKey`, `DocumentCommandDepKey`, `CounterDepKey`, `CounterAdminDepKey`
and `TransactionManagerDepKey` with `routed_constant`, as it binds the series keys and as
Firestore binds its `tx` routes. A single string is one name, as for `series`. The two files
register in the client's store registry, so a series spec named like either file is refused
as a kind clash. `sqlite_lifecycle_step` closes them with the rest.

There is no `required_encryption` field: every row is sealed whole, which is the `envelope`
tier, the strongest there is, so no floor can fail.

### 5.12 What the store refuses

Each at port build, with `configuration`, unless noted:

- a spec with history enabled: there is no history gateway;
- a spec declaring storage guarantees (§5.5);
- a spec with field encryption: the row is already sealed whole, and sealing a field again
  inside it adds nothing at rest;
- aggregates, at call time, with `precondition`, code `query_feature_unsupported`, which the
  query capability model reserves for this (`querying/capabilities.py:47`). Firestore refuses
  them too;
- query parameters, through `DocumentAdapter.with_parameters`'s default refusal;
- tenant-aware routes do not exist here: every route is deployment-wide, and the identity
  specs are tenant-unaware by design (`constants.py:24-37`).

### 5.13 Alternatives considered

- **A sealed snapshot of `MockState`, written on every commit** (the issue's fallback):
  - **For it:** no new adapter. The mock's semantics serve every port as they do in tests.
  - **Against it:**
    - every commit rewrites, seals and fsyncs the whole state, so a refresh writes every
      session ever kept: about 23 MB a commit at 35,000 sessions;
    - a format that later releases can read is the same work as §5.10, with a rewrite of the
      whole file on every commit on top;
    - the mock's own rule makes it a test double, and its persistence names Postgres as the
      way out.
- **The mock's adapters over a SQLite-backed `MockState`:**
  - **For it:** every document semantic of the mock, unchanged.
  - **Against it:**
    - `forze_sqlite` cannot import `forze_mock`;
    - every spec's plaintext would sit in memory for the life of the process, to be purged on
      lock and reloaded on unlock;
    - SQLite would become a log behind the in-memory state, with a recovery path of its own to
      write and test.
- **Keyed lookup tokens from P1:**
  - **For it:** the refresh path and the unique checks become one indexed read.
  - **Against it:** at the sizes in §5.4, the scan is fast enough for one operator, and the
    tokens add a derived table, its rebuild rule and a value encoding that has to match the
    evaluator exactly. They are designed in §5.4 and wait for a store that needs them. Adding
    them later is additive.
- **An in-memory mirror of opened rows:**
  - **For it:** filtering is 6 times faster (1.2 µs a row against 7).
  - **Against it:** every identity row would stay in memory in clear, and a rollback would
    have to undo the mirror. The scan does not need it yet.
- **Columns per field with forze's field encryption** (`FieldEncryption`, deterministic for
  equality):
  - ids, revisions, timestamps, flags and every unsealed field would stay in clear;
  - the identity specs declare no field encryption, and an app cannot change forze's specs;
  - it needs a SQLite dialect of the filter renderer, which is Postgres-sized work.
- **Whole-file encryption** (SQLCipher): a native dependency, one key with no per-row AAD,
  and a whole-file rewrite to retire the key. 0087 §5.10 already turned it down for series.
- **WAL journal:**
  - **For it:** faster commits.
  - **Against it:** the `-wal` file holds committed pages that every backup and copy must carry
    with the database, and one connection gains nothing from concurrent readers.
- **One file per spec, as series does:** a transaction over the challenge and passkey specs
  would need attached databases, whose commits are atomic across files only in rollback-journal
  mode, through a super-journal. One file needs none of that.

## 6. Tests

- **Conformance legs, against `<store>.db` and `<store>.counters.db` on a temporary
  directory, over a keyring on `LockableKeyManagement`:**
  - the `counter` plane: `run_counter_allocation` and `tests/support/counter_conformance.py`,
    with `wait` advancing a frozen clock. The two-tenant check skips visibly, since every
    route is deployment-wide;
  - `owned_reads` (`tests/support/owned_reads_conformance.py`);
  - `tx_rollback_only` (`tests/support/tx_rollback_only_conformance.py`);
  - the identity scenarios: `tests/support/second_factor_conformance.py` and
    `webauthn_conformance.py`, the batteries the mock, Postgres and Mongo run;
  - the document parity suites: `query_dsl_corpus.py`, `cursor_parity.py`,
    `unbounded_scan_parity.py`, `document_merge_update.py`, `upsert_modes.py`.
- **Waivers, written into `pyproject.toml`:**
  - `isolation`: the battery's conductor parks one session inside an open transaction while
    another begins. On a store whose transactions exclude each other, the second blocks at
    `BEGIN` and the one-at-a-time conductor wedges. Every anomaly is prevented by serial
    execution, and a direct test pins that: a second task's transaction starts only after the
    first commits.
  - `field_encryption`: refused at port build (§5.12).
  - `tx_lock`: not `TxLockCapable` (§5.6).
- **Durability:**
  - A subprocess commits a passkey and is killed with `SIGKILL`. A new process reads it.
  - A subprocess killed inside a transaction leaves nothing of it.
  - A restart reads every row back, the token key included.
- **Sealing:**
  - No refresh digest, public key, user handle, credential id, login digest or uuid of a
    stored row appears in the files' bytes.
  - A blob copied to another `ref`, spec or file fails to open.
  - A port built with no keyring is refused.
- **Keys:**
  - Before unlock and after a lock, every call refuses with `core.crypto.locked`, on an empty
    store too.
  - A store sealed under a recreated key file is refused with `sqlite_store_unopenable`, and
    its bytes are unchanged.
- **Files and processes:**
  - Both files are `0600`.
  - A second process is refused with `sqlite_store_busy`.
  - A file with a higher `user_version` is refused and untouched.
  - The format-1 fixture opens under the current build.
- **Revisions and indexes:**
  - A stale `update` raises `revision_mismatch` with no driver error behind it.
  - Two concurrent TOTP confirmations leave one credential and one `conflict`.
  - A batch with one stale row writes nothing.
- **Unit:** the fetch plan (which filters read by `ref`) as a pure function, the `ref`
  encoding (`None` against `""`), and the moved helpers through the mock's existing tests.

## 7. Docs

- **`pages/docs/integrations/sqlite.md` gains "Documents and counters":**
  - wiring, with the identity routes;
  - what is in clear (§5.3);
  - that a store that does not open is refused, not set aside, unlike series;
  - one process;
  - what an upgrade does, and that a downgrade is refused.
- **A how-to: keep identity on one machine.** The identity stack over a SQLite store and a
  `LockableKeyManagement`, with a runnable example under `examples/` backed by a test.
- **`pages/docs/reference/contracts/stores.md`:** SQLite joins the counter backends (`:97`) and
  the reclaim table (`:133`).
- **Honest sentences, worded carefully:**
  - A query reads every row of its spec. The store suits an app's own state, not a large
    table.
  - Sealing does not stop a rollback: an older copy of the files restores spent recovery codes
    and revoked sessions as valid rows.
  - Wire the expired-session purge (row 28). Without it, every refresh adds a session row
    that nothing deletes, on any backend.
- **A `CHANGELOG.md` Added entry.**

## 8. Out of scope

- **More than one process.** The exclusive lock refuses a second process. Sharing would need
  cross-process transactions and invalidation, and Postgres already does that.
- **Tenant-scoped rows.** P1 seals under `tenant=None`. Tenant scoping needs a tenant in the
  AAD (`v2`), in each `ref`, and the tenant passed to the keyring. Nothing local asks for it.
- **Search, aggregates, history, query parameters.** Refused (§5.12). Aggregates could follow
  the sort helpers into core and run in process. Search belongs to a search backend.
- **Storage guarantees.** Refused until the mock's write-path checks are shared from core
  (§5.5).
- **The design of the expired-session purge.** The growth in §2 is the identity plane's on
  every backend, so the purge is a change of its own in `forze_identity`, shaped like the
  challenge purge, shipping before or with P1 (row 28). This RFC depends on it shipping, not on
  how it is built. Its own design settles the constraint row 28 names.
- **Rollback protection.** Detecting an older copy of the files needs a monotonic counter kept
  outside them. The docs state the limit (§7).
- **Sorting or filtering in SQL.** No sealed field reaches SQL. P2's tokens only narrow a scan.

## 9. Risks

- **The scan grows with sessions.** Measured in §5.4: about 85 ms a refresh at 10,000 rows,
  280 ms at 35,000, with no session purge. *Mitigation:* the expired-session purge ships
  before or with P1 (row 28). P2's tokens follow if a store still shows the cost. Opening rows
  also runs on the event loop, about 7 µs a row, so a large scan stalls other requests for as
  long (§10).
- **One request at a time against the documents file.** A transaction holds the file's lock
  across its awaits. The kit hashes a password before it opens one (`handlers.py:88-90`), but
  any slow step inside a transaction delays every other read. Accepted for one operator. A read
  connection would lift it, if a single-process app ever has the concurrency to need it.
- **A wrong key file locks the operator out.** The store refuses rather than starting empty,
  so a mistaken key file stops login until it is fixed. That is the intent (§5.8), and the
  error names the file.
- **A damaged row stops reads of its spec.** One unreadable session makes every refresh fail.
  SQLite pages carry no checksum, so silent disk damage is possible. *Mitigation:* the error
  names the spec, and P2 adds an operator quarantine. Backups are the operator's.
- **Payload migrations depend on discipline.** A forze release that changes an identity model
  without a migration would leave rows that do not decode. The pinned field-set test (§5.10)
  fails that release's CI.
- **Read as encrypted storage.** It hides values and binds rows to their place. It does not
  hide row counts, sizes, counter expiry times or file times, and it does not stop a rollback.
  The docs list both.
- **Divergence from the mock on unique indexes.** This store refuses a duplicate on a unique
  `required_indexes` entry and the mock does not. A test that passes on the mock can then fail
  here. That is the store being right. The mock catches up in a separate change (row 25).
  **Closed by #1086.**

## 10. Unresolved questions

**Settled by the maintainer, 2026-12-03:**

- **A store that does not open** is refused and left untouched, never set aside (row 16).
- **Session growth** is met by a purge of expired sessions in `forze_identity`, for every
  backend, as its own change that ships before or with P1 (row 28). Lookup tokens stay P2
  (row 8).
- **The mock's sort and keyset helpers** may move into core in P1 (row 6).
- **Unique `required_indexes` in the mock** are a separate change, not part of this RFC's P1
  (row 25).

**Still open.** None blocks P1. Each is delegated with a lean recorded:

- **Where opening runs (row 24).** *Lean:* on the event loop in P1. Then move the open, decode
  and filter onto the client's worker thread through the keyring's `ensure_unwrapped` and
  `decrypt_sync` if a measured stall shows. The data keys would then be read from that thread
  while a lock purges them from the loop.
- **The shape of the payload gate (row 18).** *Lean:* a manifest of stored field names and
  types per framework spec and format, compared in a unit test, with an explicit list of
  changes that decode without a migration.
- **The sweep's batch (row 19).** *Lean:* 100 lapsed counters a write. Lockout keys live 16
  minutes at the defaults, so any batch keeps up.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | **The store serves the existing `document` and `counter` contracts from `forze_sqlite`, with no contract change.** The identity specs and kits run on it unchanged. Changing a contract for it would touch every backend. |
| 2 | `LOCKED` | **A row is one keyring envelope of the whole stored document**, under the AAD `forze/sqlite/v1/{file}/doc/{spec}/{id}` (counters: `…/counter/{spec}/{ref}`). No document field is a column, and no SQL reads one. Every stored file depends on this layout, and a change needs AAD `v2` with a read path for `v1`. |
| 3 | `LOCKED` | **Two files per store: `<store>.db` for documents and `<store>.counters.db` for counters.** Documents of every spec share one file, so one transaction spans them (the ticket spend and the passkey). Counters run on their own connection and never join the caller's transaction (`stores.md:91-95`). The transaction manager and the file layout depend on it. |
| 4 | `LOCKED` | **The format version is `PRAGMA user_version`.** Migrations run at open, in one transaction with the bump. A newer file is refused (`sqlite_store_newer`) and never touched. Every later release's upgrade path reads this number. |
| 5 | `ASSUMED` | **No unsealed mode.** A port built with no keyring is refused (`core.crypto.payload_cipher_missing`). One on-disk form, half the test matrix. Every row sealed is the store's reason to exist. |
| 6 | `ASSUMED` | **Queries run in process:** open every row of the spec, filter with core's `compile_filter`, sort and page with helpers moved from `forze_mock` to core. Only the primary key reaches SQL (`get`, `get_many`, a top-level `id` equality). It costs about 7 µs a row (§5.4). Moving the helpers in P1 confirmed by the maintainer, 2026-12-03. |
| 7 | `ASSUMED` | **Row keys are HMAC-SHA256 tokens under a per-file key**, made at creation and sealed in the file. Plain uuid7 ids would date every row, and lockout suffixes carry an unpeppered login digest. The key never changes, so re-sealing keeps every `ref`. |
| 8 | `ASSUMED` | **Keyed lookup tokens for `required_indexes` are P2, demand-gated.** They narrow a scan and never decide a match, take only `str` and `UUID` fields, are rebuilt from the sealed rows when the index set changes, and turn unique entries into constraints. The trigger is a store whose scan still shows with the session purge in place (§9). Kept at P2 by the maintainer, 2026-12-03. |
| 9 | `ASSUMED` | **Unique `required_indexes` entries are enforced in P1** by a check over the spec's opened rows inside the write's transaction. A duplicate raises `conflict`, and `skip_null` is honoured. |
| 10 | `ASSUMED` | **Revisions live in the sealed payload.** A stale `update` or `touch` raises `revision_mismatch` with no driver error in its cause chain, so `detected_stale` reads it. Batch writes are one transaction each. |
| 11 | `ASSUMED` | **Transactions run one at a time** on one asyncio lock per documents file. The root is `BEGIN IMMEDIATE`, a nested scope a `SAVEPOINT`. The manager reports every isolation level and savepoints, and a read-only root runs under `query_only`. Ownership is the open transaction, checked against the file's current one. |
| 12 | `ASSUMED` | **The manager is not `TxLockCapable`;** the `tx_lock` plane takes a waiver. Every transaction already excludes every other, and the identity plane asks for no lock. |
| 13 | `ASSUMED` | **Durability: the default rollback journal with `synchronous=FULL`,** one transaction per write outside a caller's. WAL was not chosen: its `-wal` file holds committed pages every copy must carry, and one connection gains nothing from it. |
| 14 | `ASSUMED` | **One process: `locking_mode=EXCLUSIVE`, taken at open.** A second process is refused with `sqlite_store_busy`. |
| 15 | `ASSUMED` | **Locked keys refuse through the keyring's own `core.crypto.locked`**, from a probe that opens the sealed token key once per unlock. `on_lock` drops the key and re-arms the probe, as series does. |
| 16 | `LOCKED` | **A store that does not open is refused (`sqlite_store_unopenable`) and left untouched, never set aside**, unlike series. Setting identity aside would erase every enrolled factor, and could reopen first-run enrolment. Settled by the maintainer, 2026-12-03. |
| 17 | `ASSUMED` | **A row that does not open fails the read (`sqlite_row_unreadable`) and is never skipped.** An operator quarantine is P2. |
| 18 | `OPEN` | **The gate that keeps payload migrations honest.** It pins the stored fields of every framework spec per format, so a model change without a migration fails CI. The lean is a field-name and type manifest with an explicit decodes-as-is list (§10). |
| 19 | `ASSUMED` | **Counters: a sealed `{suffix, value}`, with `expires_at` in clear** so lapsed rows are deleted without opening them. The clock is `utcnow()`, `capabilities().expiry` is true, and int64 bounds are refused before a write. A lapsed row is deleted when touched, plus a bounded sweep inside writes, whose batch is open with a lean of 100 (§10). |
| 20 | `ASSUMED` | **Every route is deployment-wide (`tenant=None`).** Tenant-scoped rows need AAD `v2` and a tenant in each `ref` (§8). |
| 21 | `ASSUMED` | **Refused at port build:** history, storage guarantees and field encryption. Aggregates are refused at call time (`query_feature_unsupported`), and query parameters by the adapter's default. |
| 22 | `ASSUMED` | **Conformance:** legs for `counter`, `owned_reads`, `tx_rollback_only`, the second-factor and passkey scenarios, and the document parity suites. Waivers for `isolation` (serial transactions wedge the conductor, so a direct test pins serial execution), `field_encryption` and `tx_lock`. |
| 23 | `ASSUMED` | **`SqliteDepsModule` gains `store`, `documents`, `counters` and `tx`** beside `series`, bound with `routed_constant`. There is no encryption floor field: the store is always at the `envelope` tier. |
| 24 | `OPEN` | **Where a scan opens its rows:** on the event loop (the lean for P1), or on the client's worker thread through `decrypt_sync`. Settle it by measuring the loop stall on the identity scenarios (§10). |
| 25 | `ASSUMED` | **The mock enforcing unique `required_indexes` is a separate change, not part of this RFC's P1.** Until it lands, a test that inserts a duplicate passes on the mock and fails here (§9). Settled by the maintainer, 2026-12-03. |
| 26 | `ASSUMED` | **`reencrypt` is P2, demand-gated.** Until it ships, the docs say never to remove a master key the store was sealed under. A passphrase change and a backend rotation need nothing, as for series. |
| 27 | `ASSUMED` | **A SQLite store, not a sealed `MockState` snapshot per commit.** A snapshot's cost per commit grows with the whole state, and a format stable across releases is the same work without SQLite's atomic commit (§5.13). |
| 28 | `LOCKED` | **A purge of expired sessions ships in `forze_identity`, for every backend, as its own change before or with P1.** It bounds the scan this store pays (§5.4), which is why lookup tokens can stay P2 (row 8); without it they would move into P1. Its design must settle one constraint: a replayed rotated refresh token is caught as reuse, and revokes its family, even after it expired, because the reuse check runs before the expiry check (`token_lifecycle.py:361-391`). Deleting an expired rotated row turns that replay into an unknown token. So the purge keeps rows past expiry for a retention it states, or carries the family another way, and documents its detection horizon. Settled by the maintainer, 2026-12-03. |

## 12. Phasing

- **P1, one PR:**
  - the sort and keyset helpers moved into core, with the mock re-importing them;
  - the sealed-file kernel (format check, token key, probe), the documents file and its two
    gateways, the transaction manager, the counters file and counter port;
  - the deps module fields;
  - the conformance legs and waivers, the durability, sealing and lock tests, the format-1
    fixture and the payload gate;
  - the docs and the example.
- **P2, demand-gated, each on its own:**
  - keyed lookup tokens for `required_indexes` (§5.4), when a store's scan shows;
  - `reencrypt` for every row and the token key, when an app retires a master key;
  - an operator quarantine for rows that do not open, when one is reported.
- **Before or with P1, its own change:** a purge of expired sessions in `forze_identity`, for
  every backend (row 28).
- **A separate change, not this RFC:** the mock enforcing unique `required_indexes` (row 25).
