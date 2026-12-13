# Unit 32 · RFC 0080 P1 review — what the catalog distinguishes, and what the exit codes say

Branch `feat/postgres-owned-schema` (#949): fixes from the PR's review. Two of them revise Unit
31's proposals: D-319 tightens D-307's and D-315's matching, and D-321 revises D-308's exit codes.
D-320 fills a §5.3 case the table leaves out. D-322 records what the tenant switch stands for and
keeps D-311. The rest change no decision:

- The CLI's docstring, the reference page and the how-to now say the exit codes describe what
  the diff found, whether or not `--check` printed it.
- The durable skill passes `--deps` to every `forze schema diff` it names.
- `owned_relations` binds each config through a typed helper, not an `Any` tuple.

**Drift count: 0.** Four entries, D-319 to D-322: three `spec-gap` and one `discovery`.

## D-319 — A cast on a column, a collation and a deferrable arbiter tell an index apart

- **Touches:** row 4 (`ASSUMED`, departed from by D-315), row 10 (`OPEN`, decided by D-307), and
  D-317's primary-key comparison.
- **Found:** in review on #949. Three index states read as forze's own:
  - normalizing dropped every cast, so `((status::varchar(1)), created_at)`, which truncates,
    matched the retired `(status, created_at)` and was dropped;
  - `pg_get_indexdef` leaves a key's collation out when asked for one column, so
    `(status COLLATE "C", created_at)` matched it too;
  - a `DEFERRABLE` unique constraint or primary key passed, though Postgres refuses it as an
    `ON CONFLICT` arbiter ("ON CONFLICT does not support deferrable unique constraints/exclusion
    constraints as arbiters"), `INITIALLY IMMEDIATE` included.
- **Built:**
  - A cast is dropped only when it follows a literal, where Postgres adds it to a stored
    constant (`src/forze_postgres/kernel/catalog/owned/matching.py:52`).
  - The index listing reads each column key's collation against its column's, and
    `indimmediate` (`src/forze_postgres/kernel/catalog/introspect/introspector.py:765`).
  - A declared index matches only with default collations, and a unique one only when
    immediate (`matching.py:284`). A retired match needs default collations (`:306`).
  - A deferrable primary key is refused (`src/forze_postgres/kernel/catalog/owned/diff.py:341`).
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:211`, `:229`,
  `:245`, `:279`, all red before the change; `tests/unit/test_forze_postgres/test_owned_schema.py:310`,
  `:564`, `:580`, `:602`, `:683`.
- **Class:** `spec-gap`. Each catalog column was readable before code.
- **Proposed row (RFC 0080):** `ASSUMED`. D-315's row, plus: a match also needs default
  collations, a declared unique index matches only when immediate, and a deferrable primary key
  is refused. D-307's row, plus: only casts on literals are dropped.
- **Action:** departed.

## D-320 — A column forze declares nullable and finds `NOT NULL` is refused

- **Touches:** §5.3 (its table checks nullability one way only); unlisted.
- **Found:** in review on #949. A run table with `input jsonb NOT NULL` read as in sync, though
  `enqueue(input_json=None)` inserts `NULL` there. Every nullable durable column takes `NULL` on
  some ordinary write.
- **Built:** a refusal with the `DROP NOT NULL` commented
  (`src/forze_postgres/kernel/catalog/owned/diff.py:195`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:495`, red before the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. A declared nullable column found `NOT NULL` is refused,
  since the adapter writes `NULL` to it.
- **Action:** decided.

## D-321 — The exit code follows what failed, and a skipped relation is never in sync

- **Touches:** row 12 (decided by D-308), row 11 ("P1 skips such relations with a warning").
- **Found:** in review on #949.
  - A login the server refused exited `75`, retryable, though retrying cannot fix it.
  - A missing grant on the catalog exited `1`: the client maps SQLSTATE 42501 to `internal`.
  - A deps module refusing its configuration while it imports exited `1` with a traceback.
  - A relation skipped as tenant-scoped let `--check` exit `0` though it was never compared.
  - On Windows, `asyncio.run` gives a proactor loop, which psycopg refuses.
- **Built:**
  - A refused login exits `78`. psycopg gives a failed connection no SQLSTATE, so it is told
    from an unreachable server by the server's message (`src/forze_cli/schema.py:184`). A
    localized server's refusals stay `75`, and the reference says so.
  - A missing grant and a configuration error at import exit `78` (`:243`, `:94`).
  - A skipped relation makes `diff` exit `11` (`:303`).
  - The diff runs on a selector loop on Windows (`:226`).
- **Evidence:** `tests/unit/test_forze_cli/test_schema_command.py:160`, `:199`, `:215`, `:232`,
  `:242`, eight of them red before the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. D-308's row, plus: a refused login, a missing grant
  and a configuration error at import exit `78`, and a skipped relation makes `diff` exit `11`.
- **Action:** decided.

## D-322 — The tenant switch stands for "scans here run bound"

- **Touches:** D-311 (proposed), §5.1.
- **Found:** in review on #949. The stores filter a bound scan by tenant whatever `tenant_aware`
  says (`src/forze_postgres/adapters/durable/run_store.py:401`), so a deployment that binds
  tenants without the flag also reads the `tenant_id` variants.
- **Built:** no change to the shapes. Declaring the variants on every static table would make
  `--check` fail for each single-tenant deployment until it built indexes nothing reads. The
  declaration and the durable page now say what the switch stands for, and that such a
  deployment creates the variants itself, which the diff leaves alone
  (`src/forze_postgres/adapters/durable/schema.py:12`).
- **Class:** `discovery`.
- **Proposed row (RFC 0080):** D-311's row stands.
- **Action:** decided.

## D-323 — Within a type family, a narrower column is refused

- **Touches:** D-314 (proposed), §5.3 ("Column type family differs").
- **Found:** in review on #949. `smallint` passed as the declared `integer` for `attempts`,
  and a `varchar(36)` `run_id` as `text`, though a value forze writes may not fit either: a
  scoped key is `{tenant_id}:{key}`. `PostgresType.base` drops `varchar`'s length, so the diff
  could not see it.
- **Built:** `PostgresType` carries the catalog's `format_type()` text, modifier included
  (`src/forze_postgres/kernel/catalog/introspect/types.py:26`). A column of the declared family
  but narrower is refused: a smaller integer, or a text type with a length limit
  (`src/forze_postgres/kernel/catalog/owned/matching.py:367`,
  `src/forze_postgres/kernel/catalog/owned/diff.py:191`). A wider one passes.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:508`, red before the change;
  `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:558` on Postgres 18.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. D-314's row, plus: a column narrower than declared
  within its family is refused.
- **Action:** decided.

**Drift count: 0.** Unit 32 now holds five entries, D-319 to D-323: four `spec-gap` and one
`discovery`.

## D-324 — A deferrable constraint on the conflict keys is refused, not worked around

- **Touches:** D-319 (proposed), which said the printed `NOT DEFERRABLE` index is what
  `ON CONFLICT` then infers.
- **Found:** in review on #949. That was wrong. Postgres infers every unique index over the
  conflict target's columns and refuses the statement when any of them is deferrable, so an
  immediate index beside a deferrable constraint fixes nothing: the insert still fails, and
  the diff would have read the table as in sync.
- **Built:** a deferrable, non-partial unique index on a declared unique index's key set, in
  any order, is refused, with its `DROP CONSTRAINT` commented
  (`src/forze_postgres/kernel/catalog/owned/matching.py:306`,
  `src/forze_postgres/kernel/catalog/owned/diff.py:376`). The `NOT DEFERRABLE` index is still
  printed when it is missing, so the file builds it before the constraint goes.
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:245`, red
  before the change: on Postgres 18 the insert fails after the printed index is applied and
  succeeds once the constraint is dropped, and the diff then reads in sync.
  `tests/unit/test_forze_postgres/test_owned_schema.py:594` covers the constraint with and
  without an immediate index beside it.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. D-319's row, with: a deferrable constraint on a
  declared unique index's keys is refused, whatever else indexes those keys.
- **Action:** departed.

**Drift count: 0.** Unit 32 now holds six entries, D-319 to D-324: five `spec-gap` and one
`discovery`.

## D-325 — Every conflict target is checked for a unique index that breaks it

- **Touches:** D-324 (proposed), which checked only full declared unique indexes for a
  deferrable constraint.
- **Found:** in review on #949, three more ways one unique index breaks the adapter's writes:
  - `ON CONFLICT (coalesce_key) WHERE …` also infers a full unique index on `coalesce_key`,
    so a deferrable one there breaks coalescing;
  - a deferrable unique constraint on the primary key's columns, separate from the key,
    breaks the schedule's and the step journal's `ON CONFLICT`;
  - a `NULLS NOT DISTINCT` unique index on `idempotency_key` makes a second run without a key
    collide, though forze's own index is printed beside it.
- **Built:** one check over every conflict target, each declared unique index and the
  primary key: a unique index on the target's columns, in any order, whose predicate the
  target implies, is refused when it is deferrable, or `NULLS NOT DISTINCT` on a nullable
  key. Its `DROP CONSTRAINT` or `DROP INDEX` is commented
  (`src/forze_postgres/kernel/catalog/owned/matching.py:358`,
  `src/forze_postgres/kernel/catalog/owned/diff.py:257`).
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:634`
  runs the partial and the primary-key target's insert on Postgres 18, which fails as
  reported, and `:655`; `tests/unit/test_forze_postgres/test_owned_schema.py:648`, `:659`, red
  before the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. D-324's row, widened: every conflict target the
  adapter writes to, partial ones and the primary key's columns included, is checked, and a
  `NULLS NOT DISTINCT` unique index on a nullable key is refused too.
- **Action:** departed.

## D-326 — A predicate on a `varchar` column compares through `text`

- **Touches:** D-319 (proposed), which kept every cast on a column.
- **Found:** in review on #949, and confirmed on Postgres 18: on a `varchar` column the
  declared `status = 'pending'` is stored as `((status)::text = 'pending'::text)`. The kept
  cast made the coalesce index never match, so `--check` would exit 10 forever.
- **Built:** in a predicate only, a cast to plain `text` (no length, no array) is dropped, and
  a lone column in parentheses is unwrapped. Neither changes a value. A cast that can, such as
  `::varchar(1)`, is still kept, and keys are compared as before
  (`src/forze_postgres/kernel/catalog/owned/matching.py:52`, `:67`).
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:596` alters
  `status` to `varchar` on Postgres 18 and reads in sync;
  `tests/unit/test_forze_postgres/test_owned_schema.py:681`, red before the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. D-319's row, with: in a predicate, a cast to plain
  `text` and the parentheses around a lone column are dropped.
- **Action:** departed.

## D-327 — `name` is a narrower text type, and a retired index still building is not dropped

- **Touches:** D-323 and row 17 (`ASSUMED`).
- **Found:** in review on #949. `name` passed as `text`, though it holds 63 bytes and
  truncates the rest. And a retired match that was invalid while an index build might be
  running was still dropped, though that may be another session's build.
- **Built:** `name` counts as length-limited (`src/forze_postgres/kernel/catalog/owned/matching.py:466`).
  An invalid retired match under a possible build gets a warning and no drop, as a declared
  index does (`src/forze_postgres/kernel/catalog/owned/diff.py:324`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:510`, `:695`, red before
  the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** D-323's row covers `name`; row 17 extends to retired indexes.
- **Action:** decided.

**Drift count: 0.** Unit 32 now holds nine entries, D-319 to D-327: eight `spec-gap` and one
`discovery`.

## D-328 — A cast to `text` is dropped only on a `text` or `varchar` column

- **Touches:** D-326 (proposed), which dropped every predicate cast to plain `text`.
- **Found:** in review on #949. On a `citext` column the cast changes how values compare:
  `status::text = 'pending'` no longer ignores case. Confirmed on Postgres 18: altering
  `status` to `citext` rewrites forze's own coalesce predicate as
  `((status)::text = 'pending'::text)`, and the adapter's `ON CONFLICT (coalesce_key) WHERE
  status = 'pending' AND attempts = 0` then fails with "there is no unique or exclusion
  constraint matching the ON CONFLICT specification". D-326 read that index as present.
- **Built:** the cast is dropped only when it applies to a column whose type compares as
  `text` does, `text` or `varchar`, read from the catalog
  (`src/forze_postgres/kernel/catalog/owned/matching.py:96`, `:308`,
  `src/forze_postgres/kernel/catalog/owned/diff.py:221`). On `citext`, `char` or anything else
  it is kept, so such an index does not match and forze's is printed.
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:673` on
  Postgres 18 asserts that the diff reads in sync exactly when the adapter's coalescing insert
  works, before and after the diff is applied;
  `tests/unit/test_forze_postgres/test_owned_schema.py:692`, red before the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. D-326's row, narrowed: the cast is dropped only on a
  `text` or `varchar` column.
- **Action:** departed.

**Drift count: 0.** Unit 32 now holds ten entries, D-319 to D-328: nine `spec-gap` and one
`discovery`.

## D-329 — A NULL collision is checked apart from inference, and a foreign key blocks the drop

- **Touches:** D-325 (proposed).
- **Found:** in review on #949.
  - D-325 checked a `NULLS NOT DISTINCT` index only when the conflict target would infer it.
    A partial one such as `… NULLS NOT DISTINCT WHERE idempotency_key IS NULL` is not inferred,
    yet the second keyless run violates it: on Postgres 18 `ON CONFLICT … DO NOTHING` raises
    a unique violation there.
  - `backs_constraint` is also true for an index a foreign key references. The refusal then
    suggested `DROP CONSTRAINT <index>` on a table that has no such constraint.
- **Built:**
  - The NULL check runs on any `NULLS NOT DISTINCT` unique index over a nullable target's
    columns, unless its predicate keeps NULL keys out with a top-level `<key> IS NOT NULL`
    (`src/forze_postgres/kernel/catalog/owned/matching.py:433`, `:445`). The deferrable check
    still follows inference.
  - The index listing reads whether a constraint on the index's own table owns it, and
    whether a foreign key references it
    (`src/forze_postgres/kernel/catalog/introspect/introspector.py:761`). A refusal suggests
    `DROP CONSTRAINT` only for an owning constraint, and when a foreign key depends on the
    index it suggests no drop and says to drop that key first
    (`src/forze_postgres/kernel/catalog/owned/diff.py:292`).
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:720`, `:756`
  on Postgres 18; `tests/unit/test_forze_postgres/test_owned_schema.py:694`, `:709`, red before
  the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. D-325's row, with: a `NULLS NOT DISTINCT` index is
  refused whether or not it is inferred, unless it keeps NULL keys out, and no drop is
  suggested for an index a foreign key depends on.
- **Action:** departed.

**Drift count: 0.** Unit 32 now holds eleven entries, D-319 to D-329: ten `spec-gap` and one
`discovery`.

## D-330 — A primary key in another order is a note, not a refusal

- **Touches:** D-317 (proposed), which compares the primary key as a set of columns.
- **Found:** in review on #949. A step journal keyed `(step_id, run_id)` reads as in sync,
  but the purge deletes a run's steps by `run_id`, and that order cannot serve it.
- **Built:** the set comparison stands, since `ON CONFLICT` infers either order and writes
  work, so a refusal would fail `--check` for a table that does its job. When the order
  differs and no valid b-tree index leads with the declared key's first column, the diff adds
  a note with `CREATE INDEX CONCURRENTLY … (<first column>)` commented, which changes no exit
  code (`src/forze_postgres/kernel/catalog/owned/diff.py:261`, `:273`, `:467`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:438`, red before the
  change, which also checks that an index leading with `run_id` silences the note.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. D-317's row, plus: a primary key in another order is
  a note suggesting an index on the declared leading column, unless one exists.
- **Action:** decided.

**Drift count: 0.** Unit 32 now holds twelve entries, D-319 to D-330: eleven `spec-gap` and one
`discovery`.

## D-331 — Only a full index silences the purge note, and every nullable key must be excluded

- **Touches:** D-329 and D-330 (proposed).
- **Found:** in review on #949.
  - D-330's note was silenced by any index leading with `run_id`, a partial one included,
    though the purge filters on `run_id` alone and cannot use a partial index.
  - D-329 exempted a `NULLS NOT DISTINCT` index whose predicate excluded NULL from any one
    key. For two nullable keys, `(1, NULL)` still collides with `(1, NULL)`.
- **Built:** the note is silenced only by a valid, full b-tree index
  (`src/forze_postgres/kernel/catalog/owned/diff.py:270`). The exemption needs an
  `IS NOT NULL` conjunct for every nullable key of the target, passed as `nullable_keys`
  (`src/forze_postgres/kernel/catalog/owned/matching.py:415`, `:445`). Single-key targets read
  as before.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:442`, `:1037`, red before
  the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** D-329's and D-330's rows, as narrowed here.
- **Action:** decided.

**Drift count: 0.** Unit 32 now holds thirteen entries, D-319 to D-331: twelve `spec-gap` and
one `discovery`.
