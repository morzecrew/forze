# Unit 91 · RFC 0109 row 14 — two authn modules share one source limit (#1150)

Branch `fix/authn-source-limit-per-module`, from `main` at `301ecd273`. Settles D-1451: two
`AuthnDepsModule`s could not both set `source_limit`.

- `AuthnDepsModule(source_limit=...)` takes a `ConfigurableSourceLimit` as well as a
  `SourceLimitConfig`; modules given the same one share its budget;
- merging deps keeps one object registered twice under one plain key, in one tier, as one
  registration.

## D-1600 — Two authn modules share a source limit by sharing one limiter

- **Touches:** D-1450's proposed row for RFC 0109 row 14 (`OPEN`): "Only one of the modules
  may set `source_limit` (D-1451)". D-1451's "Belongs": a limit "registered once by the
  application for every route". The deps store's rule that two registrations of one plain key
  with the same provenance conflict (`store.py::_has_tier_conflict`), which no RFC row states.
- **Found:** D-1451. A source limit promises one budget per source across every route and the
  application's own checks. A budget per module, with a flag naming the module that registers
  `SourceLimitDepKey`, was the smaller change and was not chosen: in-process it gives a source
  one budget per audience.
- **Built:**
  - `AuthnDepsModule.source_limit` takes a `ConfigurableSourceLimit` too. The module hands it to
    its routes and registers it under `SourceLimitDepKey`, as it does one it builds from a
    `SourceLimitConfig`. `source_limit_counter_route` beside one is refused (`configuration`,
    `source_limit_route_with_limiter`): the limiter names its own counter route.
  - Merging provider stores skips a plain registration of the object a store already
    registered under that key, in the same tier, so two modules registering one limiter do not
    conflict. Two different objects still do, equal or not. Routed registrations are
    unchanged, so RFC 0081's "a later registration on the same key and route conflicts" holds.
- **Evidence:** `test_one_app_two_suites.py::test_two_modules_share_one_source_limit` fails with
  "Conflicting plain dependencies: authn_source_limit" without the store change;
  `test_provider_store_fallback.py`: one object registered by two stores merges, two equal
  objects conflict; `test_source_limit_wiring.py`: a limiter with a counter route is refused.
- **Class:** `discovery` (D-1451's: only two modules side by side showed it).
- **Action:** decided (row 14 is `OPEN`, and D-1450's row is not yet accepted).
- **Proposed row:** amend D-1450's proposed row's last sentence: "Two modules share one source
  limit when given the same `ConfigurableSourceLimit`; each building its own from a
  `SourceLimitConfig` conflicts when the registry is built."

## Close-out: drift total

**Drift count: 0.** One entry, D-1600, `discovery`.

## D-1601 — The shared object keeps its origin for the plain/routed check

- **Touches:** D-1600's store change; `ProviderStore.merge`'s docstring: "merging the same stores
  in any order yields the same result, and the same errors".
- **Found:** in review of #1150. D-1600 skipped the entry of an object a store had already
  registered under the key, which dropped that entry's origin. A store holding one object both
  plain and routed, merged with a store holding it plain, merged in one order and was refused
  in the other.
- **Built:** every registration keeps its entry. Only the plain same-tier check counts one per
  object (`_one_per_object`); the plain/routed check sees every origin, so both orders refuse.
  A plain winner records a shadowed fallback only when a fallback entry was there.
- **Evidence:** `test_provider_store_fallback.py::TestPlainOverPlain::
  test_one_object_beside_a_route_of_it_conflicts_in_either_order` fails on D-1600's code.
- **Class:** `drift`: the docstring states order independence, and D-1600 was built against it.
- **Action:** decided (corrects D-1600's build; D-1600's proposed row stands).

**Drift count: 1.** Two entries, D-1600 (`discovery`) and D-1601 (`drift`).

## D-1602 — Displacement weighs every store holding the shared plain object

- **Touches:** D-1600's store change; `ProviderStore.merge`'s order-independence docstring.
- **Found:** in review of #1150. With one object registered real and plain by two stores,
  `_reject_cross_conflicts` judged fallback-route displacement against the first store's
  origin only. A store pairing the object with its own fallback route kept that route in one
  merge order and lost it in the other. Before D-1600 both orders refused.
- **Built:** a fallback route is displaced only when no store holding the real plain object
  is its own; by then the plain check has refused two distinct real objects.
- **Evidence:** `test_provider_store_fallback.py::TestPlainOverPlain::
  test_a_shared_object_keeps_the_fallback_route_its_own_store_pairs_it_with` fails on
  f86235a0b.
- **Class:** `drift`, as D-1601.
- **Action:** decided (corrects D-1600's build; D-1600's proposed row stands).

**Drift count: 2.** Three entries, D-1600 (`discovery`), D-1601 and D-1602 (`drift`).

## Close-out: accepted rows

The maintainer accepted D-1600's proposed row on 2026-12-10. It is the last sentence of RFC 0109
row 23, in place of the last sentence of D-1450's (Unit 88). D-1601 and D-1602 proposed no row.

---
