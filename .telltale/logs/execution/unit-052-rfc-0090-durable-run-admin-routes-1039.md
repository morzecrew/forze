# Unit 52 · RFC 0090 — durable run admin routes (#1039)

Branch `feat/durable-admin-routes`, PR #1039. The RFC in full, in one PR: `get_run` on the
Postgres, Mongo and mock stores, the kit registry and the FastAPI routes.

**Drift count: 0.** One entry, D-447: one `spec-gap`.

## D-447 — An unknown run, or another tenant's, is `not_found`

- **Touches:** nothing in the table covers this. §5 gives `get_run` a `None` result and leaves
  the route's answer unsaid.
- **Built:** the `get_run` route answers a run that does not exist, or that belongs to another
  tenant, with `not_found`, code `durable_run_not_found`. The port is scoped to the bound tenant
  and returns `None` for both, so they answer alike and a caller cannot learn that another
  tenant's run exists. Cancel and requeue report what they did (`requested`, `requeued`) and
  refuse nothing for an unknown run.
- **Evidence:** `test_a_run_is_inspected_by_id_and_an_unknown_one_is_not_found` in
  `tests/unit/test_forze_kits/test_durable_admin.py`.
- **Class:** `spec-gap`: the route's answer to a missing run could have been settled in the RFC.
- **Proposed row:** `ASSUMED` — **Inspecting an unknown run, or another tenant's, is
  `not_found`** (`durable_run_not_found`), alike, so the answer does not disclose another
  tenant's run.
  Awaiting the maintainer.

---
