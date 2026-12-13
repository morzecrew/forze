# Unit 87 · RFC 0108 P1 — a declared security floor, checked when the crypto module is built (#1142)

Branch `feature/rfc0108-p1`, PR #1142, from `main` at `902889855`. This is §12's P1, one PR:

- `CryptoDepsModule(security_floor=N)`, an `int` defaulting to `0`;
- the check: building the module raises `configuration` `core.crypto.policy_below_floor` when the
  `epoch` of `required_crypto` is below a floor above `0` (D-1400, D-1401);
- the unit tests for it, in `test_crypto_module.py`;
- the first section of `pages/docs/running-in-prod/security-floor.md`, the code's row in
  `errors.md`, the docs nav and a CHANGELOG `Added` line (D-1403).

The names are the ones RFC 0100 P1 shipped: `CryptoPolicy.epoch` (Unit 67), `CryptoDepsModule`
and `required_crypto` (Unit 73). `CryptoDepsModule` exists under that name
(`src/forze/application/execution/crypto/module.py`), and the floor is a field on it, as §5.2
writes it.

Nothing from P2 or P3 is built: no `security_floor_spec()`, startup step, `startup_expectations`,
`forze crypto epoch` command, grant, withdrawal, refresh, `keyset:` or `migration:` record, floor
evidence (§5.6) or rollback drill. Row 14 (`OPEN`, whether a strict preset requires a floor) is
RFC 0100's and is not touched; nothing here names a preset. Row 15 (`OPEN`, the grant ceiling) is
P2's.

The check runs once per module instance, when it is constructed, and does no I/O: one type check
and one integer comparison. No hot path is touched, so nothing was benchmarked.

Eight deliberate breaks were each applied and reverted, and `test_crypto_module.py` run against
each: `<` made `<=`; the floor compared at `0` too; a missing policy read as the floor; the `bool`
guard removed; the negative guard removed; the refusal raised under `policy_declaration`; the
comparison removed; the message echoing the key directory. Each failed at least one test.

**Drift count: 0.** There are four entries, D-1400 to D-1403, all `spec-gap`. No `LOCKED` row is
departed from.

## D-1400 — The floor refuses by raising when the module is constructed, never as a finding

- **Touches:** row 1 (`LOCKED`): "refuses to start in every environment, and no `Exempt` waives
  it"; §5.1 step 1: "a direct refusal, not a posture finding"; §5.2 W1: "compared at wiring with
  no I/O"; §5.6: "Two checks never mix"; RFC 0100 row 27 (`WiringFinding.exemptable`).
- **Built:** `CryptoDepsModule.__attrs_post_init__` raises `configuration`
  (`core.crypto.policy_below_floor`), with the summary "Crypto policy epoch E is below the security
  floor F": both epochs, no key, no policy name, no details.
  - It is not a `WiringFinding`, with `exemptable=False` or otherwise. A finding is refused only
    under a production posture and logged as a warning without one (`LifecycleContributor` and
    `ProductionPosture` in `posture.py`), and row 1 refuses in every environment. Whether the
    refusal is exemptable does not arise: no posture ever sees it.
  - §5.2 says "at wiring" and no moment. The check runs at construction, the earliest point both
    values exist, before any freeze, posture or `check_wiring`; `attrs.evolve` re-runs it. The
    other place was `__call__`, where the module's budget conflict is refused when the registry
    freezes (`test_a_budget_and_an_alias_together_are_refused_when_the_deps_are_built`).
    Construction refuses even a composition that is imported and never frozen.
- **Evidence:** `test_crypto_module.py::test_a_policy_below_the_floor_is_refused_when_the_module_is_built`
  (no posture, no runtime: the constructor raises), `::test_a_policy_at_or_above_the_floor_builds`.
- **Class:** `spec-gap`: the RFC settles raise-not-finding, not the moment.
- **Proposed row:** "The declared floor (W1) is compared when `CryptoDepsModule` is constructed. A
  policy epoch below it raises `configuration` `core.crypto.policy_below_floor`, naming both
  epochs, and is never reported as a `WiringFinding`, so no posture or `Exempt` is consulted.
  Amends §5.2 W1's 'at wiring'."

## D-1401 — No policy counts as epoch 0, and a floor of 0 compares nothing

- **Touches:** §5.1's check (`policy.epoch < floor.epoch`), silent on a deployment with no policy;
  §5.2 ("0 when none"); the RFC header's "No existing contract changes"; RFC 0100 row 42
  (`CryptoPolicyDepKey` ships with `required_crypto`, its one registrant).
- **Built:**
  - `required_crypto=None` reads as epoch `0`, so a floor above `0` refuses a deployment that sets
    no policy. A release with no policy judges nothing, so it is not "at least as strict as" any
    tightened one. Refusing fails closed.
  - A floor of `0`, the default, compares nothing. `CryptoPolicy.epoch` has no validator (RFC
    0100's field), so a negative epoch builds today; comparing at `0` would refuse it, a change to
    a contract the RFC says it leaves alone.
  - The check reads `required_crypto`, not whatever the store holds under `CryptoPolicyDepKey`,
    because row 42 makes `required_crypto` that key's one registrant.
- **Evidence:** `test_crypto_module.py::test_a_policy_below_the_floor_is_refused_when_the_module_is_built[3-None]`
  and `[1-None]`; `::test_a_policy_at_or_above_the_floor_builds[0--1]`;
  `::test_the_floor_defaults_to_none_declared`.
- **Class:** `spec-gap`.
- **Proposed row:** "With no `required_crypto`, the floor check reads policy epoch 0, so a floor
  above 0 refuses a deployment with no policy. A floor of 0, the default, compares nothing. The
  check reads `required_crypto` only, `CryptoPolicyDepKey`'s one registrant (RFC 0100 row 42)."

## D-1402 — A malformed floor is `policy_declaration`

- **Touches:** §5.2 W1 (`security_floor=N`, "set from deployment settings"); §5.7, which lists no
  code for a malformed floor.
- **Built:** a `security_floor` that is a `bool`, not an `int` (a string read from an environment
  variable and never parsed, a `float`, `None`), or below `0` raises `configuration`
  (`core.crypto.policy_declaration`), RFC 0100's code for a malformed crypto declaration. The
  message does not echo the value. A `bool` is refused because `True` would compare as floor 1.
- **Evidence:** `test_crypto_module.py::test_a_malformed_floor_is_refused` (`True`, `"3"`, `-1`,
  `2.0`, `None`).
- **Class:** `spec-gap`.
- **Proposed row:** "`security_floor` is an `int` of at least 0. A `bool`, another type or a
  negative raises `configuration` `core.crypto.policy_declaration`, without echoing the value."

## D-1403 — The docs page's first section states one witness

- **Touches:** §7 (the new page "covers what the epoch is, and the two-witness rule for W1
  placement"; `errors.md` "gains the six codes"); §12 P1 ("the docs page's first section").
- **Built:** `pages/docs/running-in-prod/security-floor.md`, one section, "The epoch and the
  floor": what the epoch claims, `security_floor`, the check and its code, that no `Exempt` lifts
  it, the rule that the floor must come from configuration an image rollback does not revert, and
  that a rollback reverting that configuration leaves no protection. It also says a bug-fix
  rollback at the same epoch is not refused and an older release never reads the floor (§5.8, §9).
  The persisted witness is not described, because it is not built; the section names the W1 rule
  without promising W2. `errors.md` gains the one code P1 raises, and its `policy_declaration` row
  names the malformed floor (D-1402). The page joins the nav after the transport security page.
- **Evidence:** `just docs-check`, `just docs-snippets`, `just build-docs`, all clean.
- **Class:** `spec-gap`: §7's first item pairs the epoch with a two-witness rule P1 has one
  witness for.
- **Proposed row:** none. P2 adds the persisted witness to the section with the code that makes it.

## Close-out: `LOCKED` rows

- **Row 1, honored.** A policy epoch below the floor raises at construction in every environment,
  with no posture read and no finding reported, so no `Exempt` can reach it (D-1400). The epoch is
  `CryptoPolicy.epoch`, independent of the application version; the docs say a bug-fix rollback at
  the same epoch is not refused.
- **Row 2, honored.** Nothing writes a floor. `security_floor` is a declared, frozen field the
  module only reads.
- **Row 4, honored.** Nothing raises the floor. The module never derives a floor from its own
  policy's epoch; the floor is whatever the deployment declares, `0` by default.

**Rows followed as written:** row 3 (`ASSUMED`): with one witness built, the effective floor is the
declared value; row 16 (`ASSUMED`): one floor per module, deployment-wide, with no tenant input.

## Close-out: drift total

**Drift count: 0.** Four entries, D-1400 to D-1403, all `spec-gap`.

## Close-out: accepted rows

The maintainer accepted every row proposed by Unit 87 on 2026-12-10. They are RFC 0108 rows 18
to 20, for D-1400 to D-1402. D-1403 proposed no row.

---
