---
title: Schema CLI
icon: lucide/terminal
summary: The forze schema commands, what the diff prints for each catalog state, and its exit codes
---

The how-to is [Upgrading forze's tables](../running-in-prod/upgrading-forze-tables.md); this
page is the contract CI relies on. Forze prints SQL and never runs it.

## Commands

```text
forze schema sql   --deps MODULE:ATTR [--specs MODULE:ATTR] [--tenant UUID ...]
forze schema diff  --deps MODULE:ATTR [--specs MODULE:ATTR] [--tenant UUID ...] [--check] [--keep-retired]
```

`--deps` names a `PostgresDepsModule`, or a sequence holding exactly one, or a callable taking
no arguments that returns either; `--specs` may name such a callable too. Both commands
cover the store tables it configures: `durable_run`, `durable_step` and `durable_schedule`;
each route of `outboxes`, with its `delivery_log`; `hlc_checkpoint`; each route of
`inboxes`, `idempotencies` and `counters`; `principal_epochs`; and `rotating_credentials`.
Routes that name one table are one table, with every column and index any of their configs
declares; routes of two different stores on one table are refused as a configuration error.
A relation given as a tenant-scoped resolver is skipped, with a warning on stderr, and
`diff` then exits `11`: a relation it never compared cannot be reported in sync.

`--specs` names the application's `SpecRegistry` or `FrozenSpecRegistry`. It adds a table
for each `rw_documents` route whose spec the registry catalogues as the framework's: the
identity specs (`forze_identity.spec_contributions()`), audit
(`audit_spec_contributions`), progress jobs (`progress_spec_contributions`), the realtime
mailbox and cursors (`realtime_document_contributions`), stored files
(`StoredFileKitSpec.document_contributions()`) and the security floor
(`security_floor_contributions()`). Forze ships those specs' models, so the
table is derived from the spec and the route's config, the copy startup validation reads.
A spec a kit derived from yours is catalogued `KIT`, and its table stays yours. A read-only
route is the writer's table and is not printed. Without `--specs`, only the store tables
are covered. A registry that does not load is a configuration error (`78`), and so is a
framework spec whose table cannot be printed (`postgres_document_render_refused`).

A document table has `id`, `rev`, `created_at` and `last_update_at`, keyed on `id`, then
`tenant_id` on a tenant-aware route, then each field the validator requires, in model
order. Each field type renders as one column type: an `int` is `integer`, and one
annotated `Int64` is `bigint`; a list of scalars is an array, and a nested model, a `dict`
or any other list is `jsonb`; a sealed field is `text`. A field that is not `T | None` is
`NOT NULL`, and a literal default or an empty collection renders as `DEFAULT`. A
`UniqueTogether` guarantee and a unique entry of a spec's `required_indexes` render as
required indexes, led by `tenant_id` on a tenant-aware route, with `NULLS NOT DISTINCT`
where a nullable key counts `NULL` as one value; a plain entry, which only speeds reads,
renders as a recommended one. A route with `bookkeeping_strategy="database"` gets a note
pointing at its triggers, below. No history table is printed.

### Bookkeeping triggers

Both commands also cover every `rw_documents` route with `bookkeeping_strategy="database"`,
framework or not, `--specs` or not: the write gateway leaves `rev`, and on a set-based update
`last_update_at`, to the database, and writes no history row. `sql` prints, after the tables:

| Printed | Once per | What it does |
|---|---|---|
| `forze_bump_revision()` | schema of a write table | Sets `rev` to the old one plus one, and `last_update_at` to `statement_timestamp()` when the update left it as it was |
| `forze_write_history()` | schema of a write table whose route names `history=` | Inserts `(source, id, rev, created_at, data)` into the history table for every row a statement wrote: its `last_update_at` as `created_at`, the whole row as `data`, and its `tenant_id` on a tenant-aware route |
| `forze_bump_revision` trigger | write table | `BEFORE UPDATE … FOR EACH ROW`: only a row trigger can change the row written. `sql` reads no database, so it prints each in a `DO` block that runs on partitioned tables first and creates it only where no trigger of that name is yet, so a partition bound beside its partitioned table takes the clone |
| `forze_history_insert`, `forze_history_update` triggers | write table with a history table | `AFTER INSERT` and `AFTER UPDATE … REFERENCING NEW TABLE … FOR EACH STATEMENT`: one `INSERT … SELECT` per statement. A transition table takes one event, so there are two |

The functions live in the write table's schema, shared by every table in it. The table and
the history table are yours unless forze prints them: create them first. Routes that name
one write table are one, and two of them naming different history tables are refused as a
configuration error, and so are two that differ on `tenant_aware`. A tenant-scoped write or
history relation is skipped as above; a tenant-scoped read relation is not. A route over a
partition takes its parent's revision trigger, which Postgres clones onto each partition, so a
partition bound beside its bound partitioned table gets no trigger of its own.

| Found in the catalog | Printed |
|---|---|
| Write table missing | A refusal: its triggers cannot be created before it |
| A function missing, or with another body than this version's | `CREATE OR REPLACE FUNCTION` |
| A forze trigger missing | `CREATE TRIGGER` |
| The revision trigger missing, the table or a partition below it, at any level, bumping with a `BEFORE UPDATE … FOR EACH ROW` trigger of its own, `UPDATE OF` included | A note, and no second trigger: a parent's would be cloned onto each partition, and two bumps bump twice |
| A history trigger missing, the table writing that event's history with its own: an `AFTER INSERT` trigger for creations, an `AFTER UPDATE` one for updates, or a row trigger on `UPDATE` and `DELETE`, which writes each superseded row, for both | A note for that event; forze adds the other event's |
| The table's own history on `UPDATE` with none on `INSERT` | A warning, and no history trigger: it may write the superseded row, which a created row forze wrote would collide with |
| The table's own history on `UPDATE OF` some columns only | A warning, and no `UPDATE` history trigger: an update of another column writes none, and forze's beside it would write the others twice |
| Forze's revision trigger beside one of the table's own | A warning: each update bumps `rev` more than once |
| A revision trigger of the table's own restricted by `UPDATE OF` | A warning, and no forze trigger beside it: startup refuses the table |
| A forze trigger disabled, restricted by `UPDATE OF` or `WHEN`, or on another event, function or argument | A warning with its `DROP TRIGGER` and `CREATE TRIGGER` commented; for a clone a partition inherits, a warning to change it on the parent |
| A leaf partition with no enabled revision trigger | A warning naming it |
| Forze's revision trigger on a partitioned table whose partitions also bump on their own | A warning: each update bumps `rev` more than once |
| A function of a forze name that returns no `trigger` | A refusal with its `DROP FUNCTION` commented: `CREATE OR REPLACE` cannot change a return type |

Startup validation still refuses a write table with no enabled `BEFORE UPDATE … FOR EACH ROW`
trigger free of an `UPDATE OF` column list, forze's or the table's own, and warns about
history as
[Postgres](../integrations/postgres.md) describes.

`--tenant`, repeated, binds each such relation once per tenant id: the resolver is called
for the tenant, and awaited when it returns an awaitable, as the adapters resolve it. The
route of each table it names carries the tenant, `outboxes.orders[<tenant>]`, and tenants
whose resolver names one table bind it once. An id that is not a UUID is a usage error
(`2`), and a resolver that refuses a tenant with a configuration error exits `78`.

`sql` reads no database. It prints each table, then its required indexes, then its
recommended ones, under a header naming the forze version, the table and its adapter. A
tenant-aware table also gets the `tenant_id`-leading variant of each scan index. A
partitioned table, the delivery log, also gets its `DEFAULT` partition; the other
partitions are yours, or the [retention step](outbox-schema.md#delivery-log)'s.

`diff` reads its DSN from `FORZE_SCHEMA_DSN` and refuses `--dsn`. It reads every relation
in one `READ ONLY`, `REPEATABLE READ` transaction, so its output describes one moment. The
role the DSN names must have `USAGE` on the schemas and no write privilege: that role, not
the transaction, keeps the diff from writing.

`--check` prints no SQL and only sets the exit code; warnings still go to stderr.
`--keep-retired` leaves out every index with a retired shape's keys: no drop, no refusal and
no warning for it. A retired column's note still prints.

## What the diff prints

| Found in the catalog | Printed |
|---|---|
| Table missing | `CREATE TABLE`, then every declared index, without `CONCURRENTLY` |
| A view, a partitioned table forze declares plain, or another non-plain table under the name | A refusal; a partitioned table takes no `CREATE INDEX CONCURRENTLY` |
| A partitioned table where forze declares one (the delivery log), or a plain table | The comparison below. On a partitioned table, a declared index that is missing or invalid is a warning with its `CREATE INDEX` commented, since building it locks every partition |
| Primary key on other columns than declared | A refusal naming both key lists |
| A primary key on a table forze declares none on | Nothing: it is the application's |
| Primary key on the declared columns in another order | A note with an index on the declared leading column commented, unless a full index already leads with it: writes work, a scan on that column does not use the key |
| Column missing, nullable or with a literal default | `ALTER TABLE … ADD COLUMN` |
| Column missing, `NOT NULL` with no literal default | A refusal, the `ADD COLUMN` commented |
| Column type of another family | A refusal naming both types; never `ALTER … TYPE` |
| Declared `NOT NULL`, found nullable | A refusal, the `SET NOT NULL` commented |
| Declared nullable, found `NOT NULL` | A refusal, the `DROP NOT NULL` commented: the adapter writes `NULL` there |
| Declared index absent | `CREATE [UNIQUE] INDEX CONCURRENTLY ON …`, with its comment |
| Declared index invalid, no build running | `DROP INDEX CONCURRENTLY <found name>`, then the create |
| Declared index invalid while a build may be running | A warning, and nothing for that index |
| A retired index that is a retired match | `DROP INDEX CONCURRENTLY <found name>`, after every create |
| A retired match that is invalid while a build may be running | A warning, and no drop |
| A retired match while a declared index on the table is still being built | A warning with the drop commented: the retired index may still serve the scan |
| A partitioned table forze declares, with no partition at all | A warning with its `DEFAULT` partition's `CREATE TABLE` commented: every insert fails |
| A partitioned table whose partitions are all yours, none `DEFAULT` | A note with the same statement commented |
| An index with a retired shape's keys that is not a retired match | A refusal naming the index and the condition it failed |
| A retired column present | A note with the `DROP COLUMN` commented |
| A unique index over part of a declared unique key or the primary key | A refusal naming both key lists, the `DROP INDEX` or `DROP CONSTRAINT` commented |
| Any other column or index neither declared nor retired | Nothing |

Type families: `text`, `varchar`, `char` and `citext` are one; `smallint`, `integer` and
`bigint` are one; every other type is its own. Within a family, a narrower column than
declared is refused, since a value the adapter writes may not fit or may change: a smaller
integer, a text type with a length limit (`varchar(36)`, `char(8)`, and `name`, which holds 63
bytes), a time type with fewer fractional digits (`timestamptz(0)` rounds every write to the
second), or a `numeric` with a smaller scale or fewer integer digits than declared, or with a
modifier where forze declares none. A wider one is the application's call. The startup check
refuses the ones that change a value without an error (`name`, `char(n)`, a time type with
fewer digits, a smaller `numeric` scale) and warns about the ones that raise one.

An index **matches** a declared one when it is a b-tree over the same keys in the same order
and direction, with the same uniqueness and predicate, and default operator classes and
collations. `INCLUDE` columns do not count against a match. A unique constraint's index
matches a declared unique index, unless the constraint is `DEFERRABLE`.

`ON CONFLICT` infers every unique index on its target's columns, a full one for a partial
target included, and refuses a deferrable one even beside a `NOT DEFERRABLE` index. So the
diff refuses a deferrable unique index on the columns of any target the adapter writes to:
each declared unique index's and the primary key's. It also refuses a `NULLS NOT DISTINCT`
unique index on a nullable key, on which two rows without a key collide, partial or not,
unless its predicate keeps those rows out with `<key> IS NOT NULL` for every nullable key. Each refusal carries the
`DROP CONSTRAINT` or `DROP INDEX` commented, unless a foreign key depends on the index, when
it says to drop that key first. The diff still prints forze's own index when it is missing.

A unique index over only some of a declared unique key's columns, or the primary key's, refuses
rows that differ only in the others, which forze writes. It is most likely what an earlier,
narrower key left behind, so the diff refuses it on every table, a framework document table
included, and leaves it in place, as it may be yours. Its columns are compared as a set, so
`(role_id, principal_id)` is part of `(principal_id, role_id, scope_tenant_id)`, and how either
index compares nulls makes no difference. It is not reported when its predicate names a
column it leaves out, since the predicate may hold that column to one value, nor when another
declared key's columns are all in it and that key refuses whatever it refuses. A partial key
does not, and neither does a key that lets two rows holding a null through, beside an index
that is `NULLS NOT DISTINCT`.
An expression key is not a declared column, so an index with one is never reported.

Keys and predicates are compared after normalizing: casts on literals and whitespace dropped,
keywords and bare names case-insensitive, `AND` and `OR` compared as a tree. A cast on a
column is kept, since it can change the value, and so is a cast on a literal whose type
carries a modifier: Postgres stores `'pendingX'::character(7)` unfolded, and it truncates.
Forze writes its own literals bare. In a predicate, a cast to plain `text` on a
`text` or `varchar` column is dropped, with the parentheses around the column: there
Postgres stores `status = 'pending'` as `((status)::text = 'pending'::text)`. On any other
column the cast is kept, since it changes how values compare. A `citext` column compared
through `::text` stops ignoring case, and `ON CONFLICT` cannot infer such an index, so the
diff prints forze's.

A **retired match** has a retired shape's keys and is not unique, backs no constraint, has
exactly the retired predicate, and has no `INCLUDE` columns, non-default operator classes or
non-default collations. Anything else with those keys is refused, because it may be the
application's own.

"A build may be running" means `pg_stat_progress_create_index` shows a build on the table, or
one on a table the role cannot see. A role without `pg_read_all_stats` sees no table for
another role's build.

## Output rules

- Every identifier printed is quoted as Postgres's `quote_ident()` quotes it: bare when it is
  lower-case letters, digits and underscores and not a reserved word, double-quoted otherwise.
- Every comment is one line. Line breaks and control characters in a catalog name become
  spaces.
- Indexes are created unnamed, as the reference pages print them.
- A non-empty diff opens with three lines: the output covers shape only, `CONCURRENTLY`
  cannot run in a transaction, and the file must be applied by a tool that stops at its first
  error. Retired drops come after the creates that replace them, so a runner that carried on
  past a failed create would drop the index the create was to replace.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Nothing to apply; a note may still print |
| `10` | Statements to apply |
| `11` | A refusal, a warning or a skipped relation needs a person; wins over `10` |
| `1` | Internal error |
| `2` | Usage error, such as `--dsn` passed |
| `75` | The database could not be reached or read; safe to retry |
| `78` | Configuration: `--deps` does not load or name one `PostgresDepsModule`, `--specs` does not load or name a spec registry, a framework spec's table cannot be printed, `FORZE_SCHEMA_DSN` is unset or does not parse, the server refuses the login, the role lacks access, or the `postgres` extra is missing |

A DSN that does not parse is reported without its text, which may hold a password. A `--deps`
or `--specs` target that fails to import or build, or exits while it does, is reported by its
error's type alone, for the same reason: a validation message, an exit status or a syntax error's
source line can echo it.

The codes say what the diff found, whether or not `--check` printed it. A note, such as a
retired column still present, changes no exit code. A refused login is told from an
unreachable server by the server's message, so a server that localizes its messages
exits `75` for both.
