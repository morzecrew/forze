# Unit 34 · RFC 0080 P2a review — partitions, held drops and NULL defaults

Branch `feat/postgres-owned-store-tables` (#951): fixes from the PR's review.
- D-342 and D-343 narrow D-333's partitioned log.
- D-344 extends row 17.
- D-345 narrows D-337's rule.

The rest change no decision:
- Routes that cannot share their table now exit `78`, a configuration error, from both
  commands, not `1` with a traceback (`src/forze_cli/schema.py:122`,
  `tests/unit/test_forze_cli/test_schema_command.py:249`).
- `--check` is described as printing no SQL, since warnings still go to stderr.
- The outbox claim indexes name their release, `0.5.0`.
- The recovery scan's comment says it filters on `name` only for a worker that claims some
  functions.
- The page counts the tagged table's claim twin.

**Drift count: 0.** Four entries, D-342 to D-345, all `spec-gap`.

## D-342 — The default partition's name fits one identifier and differs from its table's

- **Touches:** D-333 (proposed).
- **Found:** in review on #951. `<name>_default` for a 63-byte table name came back from
  Postgres truncated to the table's own name, so the second `CREATE TABLE` failed.
- **Built:** the name is cut on a character boundary to leave room for `_default` within 63
  bytes. A name the cut would turn back into the table's own takes `_default1` instead
  (`src/forze_postgres/kernel/catalog/owned/render.py:106`, `:114`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:487`, red before
  the change, over a 63-byte name, a name ending in the suffix, and a multibyte one.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** D-333's row, plus: the `DEFAULT` partition's name fits 63
  bytes and is never its table's.
- **Action:** decided.

## D-343 — A partitioned log with no partition is never read as in sync

- **Touches:** D-333 (proposed), which compared a partitioned table's columns and indexes
  only.
- **Found:** in review on #951. A log with its index and no partition read as in sync, and
  every insert into it then fails.
- **Built:**
  - The catalog read counts a partitioned table's partitions and whether one is its
    `DEFAULT` (`src/forze_postgres/kernel/catalog/introspect/introspector.py:875`,
    `src/forze_postgres/kernel/catalog/owned/diff.py:95`).
  - No partition at all is a warning, with the `DEFAULT` partition's `CREATE TABLE`
    commented (`diff.py:320`).
  - Partitions that are all the application's, none `DEFAULT`, get a note with the same
    statement commented, since an application may run without the net (`:337`).
  - The diff never creates a partition, since doing so locks the table.
- **Evidence:**
  - `tests/unit/test_forze_postgres/test_owned_store_schema.py:497`, `:510`, red before the
    change.
  - `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:216` on Postgres 18.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** D-333's row, plus: a partitioned table with no partition is a
  warning, and one with no `DEFAULT` a note.
- **Action:** decided.

## D-344 — A retired index stays while a declared one is still being built

- **Touches:** row 17 (`ASSUMED`, accepted).
- **Found:** in review on #951. While a declared index was invalid under a running build, the
  diff warned and printed nothing for it, yet still dropped a valid retired index. The old
  claim index could then go before its replacement was usable.
- **Built:** while any declared index on the table is held back by a running build, every
  retired drop is a warning with its statement commented
  (`src/forze_postgres/kernel/catalog/owned/diff.py:308`, `:614`, `:638`). When a build
  failed earlier, the replacement is still recreated before the drop.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:655`, red before
  the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 17, plus: while a declared index on the table may still be
  building, no retired index on it is dropped.
- **Action:** departed.

## D-345 — A `NOT NULL` column may not default to `NULL`

- **Touches:** D-337 (proposed), row 6 (`ASSUMED`).
- **Found:** in review on #951. `default="NULL"` is a literal, so a later `NOT NULL` column
  with it passed the rule. The diff would then print `ADD COLUMN … NOT NULL DEFAULT NULL`,
  which fails on a table with rows.
- **Built:**
  - A column fills existing rows only when it is nullable or has a literal default other
    than `NULL` (`src/forze_postgres/kernel/catalog/owned/shapes.py:45`).
  - A `NOT NULL` column defaulting to `NULL` is refused when its shape is built, whatever
    its release (`:263`).
  - The rule and the diff's `ADD COLUMN` both apply the same test (`:328`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:238`, red before
  the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** D-337's row, plus: a `NOT NULL` column's default is never
  `NULL`.
- **Action:** decided.

**Drift count: 0.** Unit 34 holds four entries, D-342 to D-345, all `spec-gap`.

## D-346 — A shortened partition name keeps a hash of its table's full name

- **Touches:** D-342 (proposed).
- **Found:** in review on #951. D-342 cut a long name to the room `_default` leaves. Two logs
  in one schema whose names share their first 55 bytes then got one partition name, so the
  second `CREATE TABLE` failed.
- **Built:** a name that fits keeps `<name>_default`. A longer one is cut on a character
  boundary and keeps eight hex digits of the full name's SHA-256 before `_default`
  (`src/forze_postgres/kernel/catalog/owned/render.py:107`). It replaces D-342's
  `_default1` fallback, since a hashed name cannot come back as its parent's.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:502`; D-342's
  cut gives both names `aaa…a_default`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** D-342's row, narrowed: a shortened name keeps a hash of the
  full one.
- **Action:** decided.

**Drift count: 0.** Unit 34 now holds five entries, D-342 to D-346, all `spec-gap`.

## D-347 — The diff's file is applied by a tool that stops at its first error

- **Touches:** D-344 (proposed); §5.3 and row 4 (`ASSUMED`, accepted), whose retired drops
  come after every create in one file.
- **Found:** in review on #951. When a replacement's `CREATE INDEX CONCURRENTLY` fails and
  the runner carries on, as `psql` does unless `ON_ERROR_STOP` is set, the retired drop below
  it still runs. The table then keeps an invalid replacement and loses the index that served
  the scan.
- **Built:**
  - The retired drop stays in the same file, after the creates, as §5.3 decided.
  - The diff's preamble gains a third line: stop at the first error, with
    `psql -v ON_ERROR_STOP=1` named (`src/forze_postgres/kernel/catalog/owned/diff.py:46`).
  - The how-to's apply step requires such a tool. Flyway stops by default
    (`pages/docs/running-in-prod/upgrading-forze-tables.md:122`).
  - The next diff reads the failed create's invalid index and prints its drop and recreate.
- **Why:** deferring every retired drop to a second run would make each index swap two
  migrations, against §5.3's one file. Stopping at the first error is what every migration
  tool the survey found already does (§2).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:966`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. The diff's file is applied by a tool that stops at
  its first error, which its preamble and the how-to state.
- **Action:** decided.

## D-348 — The default partition never takes another bound table's name

- **Touches:** D-346 (proposed).
- **Found:** in review on #951. An outbox named `events_default` beside its delivery log
  `events` gave the log's `DEFAULT` partition the outbox's name, so the install failed.
- **Built:**
  - Binding keeps `<name>_default` where no bound table holds it. Otherwise it gives the
    relation D-346's hashed form (`src/forze_postgres/execution/deps/owned.py:124`).
  - `BoundOwnedRelation.default_partition` carries the chosen name
    (`src/forze_postgres/kernel/catalog/owned/shapes.py:390`).
  - Bound tables holding both forms are refused as `postgres_owned_partition_name_taken`.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:502`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** D-346's row, plus: the name is never one another bound table
  holds.
- **Action:** decided.

**Drift count: 0.** Unit 34 now holds seven entries, D-342 to D-348, all `spec-gap`.

## D-349 — Binding reserves each partition name it hands out

- **Touches:** D-348 (proposed).
- **Found:** in review on #951. D-348 checked a partition name against the bound tables only.
  - The log `events`, beside an outbox `events_default`, took the hashed
    `events_<hash>_default`.
  - The log `events_<hash>` then took the same name as its plain one, so the second
    `CREATE TABLE` failed.
- **Built:**
  - Binding hands out names in bound order, against one set holding the bound tables and
    each partition name already taken. Each chosen name joins the set
    (`src/forze_postgres/execution/deps/owned.py:120`, `:126`).
  - A plain name is still kept where it is free.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:523`, red before
  the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** D-348's row, plus: no two partitions bound together take one
  name.
- **Action:** decided.

**Drift count: 0.** Unit 34 now holds eight entries, D-342 to D-349, all `spec-gap`.
