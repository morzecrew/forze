---
title: Keep identity on one machine
icon: lucide/hard-drive
summary: Accounts, sessions and lockout counters in a sealed SQLite store, unlocked by an operator — no database server
---

A local-first tool or an operator console still needs real accounts: passwords, sessions that
refresh, a lockout after failed logins. This recipe keeps that identity in two SQLite files on
the machine the app runs on, every row sealed under a master key the operator unlocks. Nothing
runs beside the app. The store itself is described on the [SQLite](../integrations/sqlite.md#documents-and-counters)
page; authn's wiring options are on the [authn](../integrations/authn.md) page.

The runnable version lives at `examples/recipes/identity_on_one_machine/` and writes to a
temporary directory.

## Wire the store under the identity stack

Route the identity documents to the store's documents file and the lockout counter to its
counters file, and give the store a transaction route for the identity writes:

```python
--8<-- "recipes/identity_on_one_machine/app.py:wiring"
```

- The documents are the ones the methods you enable read and write: password accounts and
  sessions for `password` and `token`, and `authz_policy_principals`, which the default
  [principal eligibility](../integrations/authn.md#principal-eligibility) gate reads. Enabling
  TOTP, recovery codes or passkeys adds their specs to `documents`.
- `LOCKOUT_COUNTER_ROUTE` is the route the lockout counts failures on. The counters file never
  joins a transaction, so a failure counted inside a rolled-back one still counts.
- `sqlite_counter_purge_lifecycle_step` deletes the lockout's lapsed counters on an interval;
  see [lapsed counters](../integrations/sqlite.md#lapsed-counters).
- `authn_session_purge_lifecycle_step` deletes a session a retention (30 days) after it
  expires; see [purge expired sessions](../integrations/authn.md#purge-expired-sessions). Both
  purges skip their ticks quietly while the keys are locked.
- The keys live in a `LockableKeyManagement`. In an app, unlock it from a
  `PassphraseKeyFile` when the operator enters the passphrase.

## Sign up, log in, refresh

The flows are the ordinary authn ports. The writes run in a scope on the store's transaction
route, so a sign-up writes the principal and the account together or not at all:

```python
--8<-- "recipes/identity_on_one_machine/app.py:flows"
```

Until the keys are unlocked, every call refuses with `core.crypto.locked`. After a restart over
the same directory, a session issued before it refreshes, and a login still locked out stays
locked out.

## Notes

- **One process.** The process that opens the store holds it until it closes; a second one is
  refused with `sqlite_store_busy`. Run one instance of the app per directory.
- **A store that does not open is refused, never set aside.** A key file recreated after a lost
  passphrase leaves the store refused with `sqlite_store_unopenable` and untouched; restoring
  the right key file opens it. Never remove a master key the store was sealed under.
- **Keep old copies out.** Sealing does not stop a rollback: putting back an older copy of the
  files restores spent recovery codes and revoked sessions as valid rows.
- **Sessions accumulate until purged.** A query on this store reads every row of its spec, so
  each refresh adds a row every later refresh reads, until the session purge in the wiring
  deletes it.
- **The same specs run on a server.** [Provisioning on Postgres](provision-identity-postgres.md)
  covers the tables they need there.
