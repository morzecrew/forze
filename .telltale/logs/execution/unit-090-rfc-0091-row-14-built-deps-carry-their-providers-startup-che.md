# Unit 90 · RFC 0091 row 14 — built `Deps` carry their providers' startup checks (#1148)

Branch `feature/provider-lifecycle-contributors`, from `main` at `68883baf6`. A follow-up to Unit
85: wiring passed to `build_runtime(deps=...)` skipped the plaintext declaration's allowance
checks, because only a deps module could contribute startup checks.

- the deps registry collects, when it freezes, each registered provider that implements
  `LifecycleContributor`, beside the modules that do; an object that is both counts once;
- the crypto deps module's allowance checks move onto the declaration it registers, so the module
  and the `Deps` it builds report alike;
- Postgres and HTTP stay module-only: moving each is its own change.

## D-1550 — Built `Deps` carry the startup checks their providers contribute

- **Touches:** RFC 0091 row 14 (`ASSUMED`): "Contributors and expectations are collected when
  the deps registry freezes, as posture findings are, and carried on `FrozenDepsRegistry`; built
  `Deps` carry none." Also §5.1: "Wiring passed as built `Deps` carries no module, so it
  contributes no step and declares no expectation".
- **Found:** in review of Unit 85. The plaintext declaration's "names no encrypting source" and
  "names a reject-only source" findings are startup expectations, so `build_runtime(deps=...)`
  reported neither. A registered provider already reports posture findings and crypto evidence
  from built `Deps` (`_provider_findings`, `_crypto_evidence`); startup checks were the one
  channel left to modules.
- **Built:** `DepsRegistry.freeze` collects the modules that implement `LifecycleContributor`,
  then each registered provider that does, by the `_declares` test `_provider_findings` uses: an
  instance whose `startup_expectations` is bound to it, so a class registered as a factory
  contributes nothing. An object already collected is skipped, so a module that registers itself
  contributes once.
- **Evidence:** `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py`:
  `test_built_deps_carry_the_providers_that_contribute` and
  `test_production_refuses_what_a_provider_in_built_deps_expects` fail without the provider
  collection; `test_a_module_that_registers_itself_contributes_once` fails without the identity
  check.
- **Class:** `discovery`.
- **Action:** departed (row 14 is `ASSUMED`).
- **Proposed row:** amend RFC 0091 row 14: "Contributors and expectations are collected when the
  deps registry freezes, as posture findings are: the modules that implement
  `LifecycleContributor`, then each registered provider that does, an object counted once. Built
  `Deps` carry their providers' contributions and no module's."

## D-1551 — The registered plaintext declaration checks its own allowances

- **Touches:** RFC 0103 §5.1 "Validation": "At the wiring pass, the crypto module implements
  `LifecycleContributor`, whose `startup_expectations` receives the spec registry." Rows 5 and 17
  (`ASSUMED`) name the findings it reports. D-1309's last sentence, that the two source findings
  "stay the module's startup expectations, which built `Deps` do not carry", is superseded here.
- **Found:** with D-1550 a registered provider can contribute startup checks, so the module is no
  longer the only carrier. Left on the module, the checks still skip wiring passed as built
  `Deps`.
- **Built:** the declaration `CryptoDepsModule` registers under `PlaintextAcceptanceDepKey`
  keeps the allowances as declared, lapsed ones included, and implements `LifecycleContributor`
  with the module's former checks: "names a reject-only source", "names no encrypting source"
  and the lapse. `CryptoDepsModule` no longer implements it. Wiring built by the module and
  passed as a module or as built `Deps` reports the same findings, once each. The posture
  finding for a lapse stays, read when the registry freezes.
- **Evidence:** `test_plaintext_acceptance_wiring.py`: the source findings from built `Deps`
  fail with the checks left on the module.
- **Class:** `discovery`.
- **Action:** departed (rows 5 and 17 are `ASSUMED`; which object carries them is §5.1 prose).
- **Proposed row:** amend RFC 0103 row 5's carrier in §5.1: "At the wiring pass, the
  declaration the crypto module registers implements `LifecycleContributor`, so wiring passed as
  built `Deps` reports the same findings."

## Close-out: rows honored

- RFC 0103 row 5: a lapsed allowance is still refused at boot under a production posture and
  kept by a running process; the posture finding read at the freeze stays beside the startup one,
  and the two list once (`test_a_lapsed_allowance_is_refused_once_through_the_module`,
  `test_production_refuses_a_lapsed_allowance_passed_as_built_deps`);
- RFC 0103 row 17: an allowance naming series or SQLite is a finding, now through built `Deps`
  as well (`test_production_refuses_an_allowance_that_cannot_stand_however_wired`).

Postgres's framework-table check and HTTP's TLS-leg check and tenant client start and stop stay
module-only; each moves in its own change.

## Close-out: drift total

**Drift count: 0.** Two entries, D-1550 and D-1551, both `discovery`.

## Close-out: accepted rows

The maintainer accepted every row proposed by Unit 90 on 2026-12-10. D-1550 is RFC 0091 row 15,
which amends row 14. D-1551 is RFC 0103 row 20, which amends row 5's carrier in §5.1; D-1309's
last sentence is superseded by it and stays as written.

## D-1552 — A module passed twice was counted twice, from a review of the acceptance

- **Touches:** RFC 0091 row 15 (D-1550), which says an object is counted once. The row stands.
- **Found:** `_contributors` (`deps/registry.py`) skipped a provider it already held but kept
  every module, so `DepsRegistry.from_modules(m, m)` carried `m` twice in
  `lifecycle_contributors` and the runtime refused its steps as not unique. The function's own
  docstring says an object counts once. The module loop predates Unit 90 (v0.28.0); D-1550
  stated the rule without carrying it to modules.
- **Built:** no code here. #1159 skips a module already held, by identity, as the provider loop
  does.
- **Evidence:** `test_lifecycle_contributors.py::TestContributedSteps::
  test_a_module_passed_twice_contributes_once` fails on `main` at 8a4ba0b2c.
- **Class:** `drift`.
- **Action:** decided (corrects D-1550's build; row 15 stands).

**Drift count: 1.** Three entries, D-1550 and D-1551 (`discovery`) and D-1552 (`drift`).

---
